"""Light job checks, rate limit, lock wait, and execution for box-run --light."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
import fcntl
import json
import math
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import threading
import time
from types import FrameType
from typing import TYPE_CHECKING, TextIO

from boxq import cleanup, config, identity, liveness, remote, runner
from boxq.clock import Clock
from boxq.config import BoxConfig, QueueConfig
from boxq.duration import format_duration
from boxq.errors import (
    BoxError,
    EX_CANCELLED,
    EX_HARDLIMIT,
    EX_REFUSED,
    EX_USAGE,
)

if TYPE_CHECKING:
    from boxq.cli import RunArgs

_LIGHT_WAIT_S = 10.0
_LIGHT_RETRY_S = 0.5
_LIGHT_GUARD_DELAY_S = 10.0
_STOP_TERM_DELAY_S = 35.0
_STOP_KILL_DELAY_S = 10.0
_RUN_POLL_S = 0.05


@dataclass
class RunningSlot:
    """Busy slot number and parsed slot info keys for one box slot."""

    slot: int
    info: dict[str, str]


def exclusive_blocks_io(state_dir: Path, box: BoxConfig) -> RunningSlot | None:
    """Return a busy exclusive slot without allow_io=1 on box, or None."""
    bdir = cleanup.box_dir(Path(state_dir), box.name)
    for num in cleanup.slot_numbers(bdir, box.slots):
        if not liveness.slot_busy(bdir, num):
            continue
        info = liveness.read_slot_info(bdir, num)
        if info.get("kind", "").strip() != "exclusive":
            continue
        if info.get("allow_io", "").strip() != "1":
            return RunningSlot(slot=num, info=info)
    return None


def _read_rate_file(path: Path) -> dict[str, list[float]]:
    """Read light-rate.json as {agent: [times]}; return {} on bad data."""
    try:
        raw = path.read_text(encoding="utf-8")
        parsed = json.loads(raw)
    except (OSError, ValueError):
        return {}
    if not isinstance(parsed, dict):
        return {}

    result: dict[str, list[float]] = {}
    for key, val in parsed.items():
        if not isinstance(key, str) or not isinstance(val, list):
            continue
        times: list[float] = []
        for item in val:
            if (
                isinstance(item, (int, float))
                and not isinstance(item, bool)
                and math.isfinite(item)
            ):
                times.append(float(item))
        if times:
            result[key] = times
    return result


def _write_rate_file(path: Path, data: Mapping[str, list[float]]) -> None:
    """Write light-rate.json atomically with a temporary file and os.replace."""
    payload = json.dumps(data, sort_keys=True) + "\n"
    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=path.parent,
            prefix=".light-rate.",
            suffix=".tmp",
            delete=False,
        ) as tmp_file:
            tmp_path = Path(tmp_file.name)
            tmp_file.write(payload)
            tmp_file.flush()
            os.fsync(tmp_file.fileno())
        os.replace(tmp_path, path)
        tmp_path = None
    finally:
        if tmp_path is not None and tmp_path.exists():
            tmp_path.unlink()


def rate_check(
    state_dir: Path,
    agent: str,
    now: float,
    qconf: QueueConfig,
    box: BoxConfig | None = None,
) -> None:
    """Check and record one light job start for agent under light-rate.lock."""
    if box is not None:
        eff = box.effective_light_rate(qconf)
        if eff is None:
            return
        rate_count, window = eff
        rate_key = f"{agent}@{box.name}"
    else:
        rate_count = qconf.light_rate_count
        window = qconf.light_rate_window
        rate_key = agent

    state_path = Path(state_dir)
    state_path.mkdir(parents=True, exist_ok=True)
    lock_path = state_path / "light-rate.lock"
    rate_path = state_path / "light-rate.json"

    fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o664)
    os.set_inheritable(fd, False)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        raw_data = _read_rate_file(rate_path)
        keep_window = max(window, qconf.light_rate_window)

        pruned: dict[str, list[float]] = {}
        for key, times in raw_data.items():
            key_win = window if key == rate_key else keep_window
            kept = [ts for ts in times if now - ts <= key_win]
            if kept:
                pruned[key] = kept

        agent_times = pruned.get(rate_key, [])
        if len(agent_times) >= rate_count:
            win_text = format_duration(window)
            raise BoxError(
                EX_REFUSED,
                f"agent {agent} started {len(agent_times)} light jobs in the last {win_text} "
                f"(light_rate={rate_count}/{win_text}); wait, or use a queued job",
            )

        agent_times.append(float(now))
        pruned[rate_key] = agent_times
        _write_rate_file(rate_path, pruned)
    finally:
        liveness.release_lock(fd)


@contextmanager
def _signal_handlers(
    handler: Callable[[int, FrameType | None], None],
) -> Iterator[None]:
    """Install SIGINT and SIGTERM handlers in the main thread and restore them."""
    if threading.current_thread() is not threading.main_thread():
        yield
        return
    prev_int = signal.signal(signal.SIGINT, handler)
    prev_term = signal.signal(signal.SIGTERM, handler)
    try:
        yield
    finally:
        signal.signal(signal.SIGINT, prev_int)
        signal.signal(signal.SIGTERM, prev_term)


def _signal_rc(got_signal: list[int]) -> int:
    """Return 130 for SIGINT or EX_CANCELLED for SIGTERM."""
    if got_signal and got_signal[0] == signal.SIGINT:
        return 130
    return EX_CANCELLED


def _try_take_light_lock(bdir: Path, light_max: int) -> int | None:
    """Take one free light.lock.K file without a wait, or return None."""
    for idx in range(1, light_max + 1):
        fd = liveness.take_lock(bdir / f"light.lock.{idx}")
        if fd is not None:
            return fd
    return None


def _sleep_cancelable(seconds: float, cancel: threading.Event) -> bool:
    """Sleep up to seconds real seconds and return True when cancel sets."""
    if seconds <= 0:
        return cancel.is_set()
    end = time.monotonic() + seconds
    while True:
        if cancel.is_set():
            return True
        rem = end - time.monotonic()
        if rem <= 0:
            return cancel.is_set()
        time.sleep(min(_RUN_POLL_S, rem))


def _acquire_light_lock(
    bdir: Path,
    box: BoxConfig,
    clock: Clock,
    cancel: threading.Event,
) -> int | None:
    """Wait up to 10 queue seconds for a free light lock on box."""
    if box.light_max <= 0:
        raise BoxError(
            EX_REFUSED,
            f"all {box.light_max} light slots of {box.name} are busy; try again later",
        )

    deadline = clock.now() + _LIGHT_WAIT_S
    while True:
        if cancel.is_set():
            return None
        fd = _try_take_light_lock(bdir, box.light_max)
        if fd is not None:
            return fd

        now = clock.now()
        if now >= deadline:
            raise BoxError(
                EX_REFUSED,
                f"all {box.light_max} light slots of {box.name} are busy; try again later",
            )

        wait_real = min(_LIGHT_RETRY_S, max(0.0, clock.real(deadline - now)))
        if _sleep_cancelable(wait_real, cancel):
            return None


def _close_stdin(proc: subprocess.Popen[bytes]) -> None:
    """Close the stdin pipe of proc when it is open."""
    if proc.stdin is None:
        return
    try:
        proc.stdin.close()
    except OSError:
        pass
    proc.stdin = None


def _run_light_process(
    box: BoxConfig,
    cmd: str,
    qconf: QueueConfig,
    clock: Clock,
    cancel: threading.Event,
    got_signal: list[int],
    err: TextIO = sys.stderr,
    cwd: str | None = None,
) -> int:
    """Run cmd through the remote wrapper with the light limit and local guard."""
    if cancel.is_set():
        return _signal_rc(got_signal)

    limit_s = qconf.light_timeout
    hard_real_s = clock.real(limit_s)
    cpus, cpu_quota, threads = remote.slot_resources(box, None, light=True)
    env = remote.job_env(
        box.name,
        "light",
        limit_s,
        limit_s,
        slots="light" if (cpus or cpu_quota or box.cgroup_slice) else None,
        cpus=cpus,
        threads=threads,
    )
    argv = remote.remote_command(
        box,
        cmd,
        env,
        hard_real_s,
        cwd=cwd,
        cpus=cpus,
        cpu_quota=cpu_quota,
    )

    start_mono = time.monotonic()
    proc = subprocess.Popen(argv, stdin=subprocess.PIPE)

    guard_deadline = start_mono + hard_real_s + _LIGHT_GUARD_DELAY_S
    stop_kind: str | None = None
    stop_stage = 0
    next_escalate = 0.0

    try:
        while True:
            child_rc = proc.poll()
            if child_rc is not None:
                break

            now_mono = time.monotonic()
            if stop_stage == 0:
                if cancel.is_set():
                    stop_kind = "cancelled"
                    _close_stdin(proc)
                    stop_stage = 1
                    next_escalate = now_mono + _STOP_TERM_DELAY_S
                elif now_mono >= guard_deadline:
                    stop_kind = "guard"
                    _close_stdin(proc)
                    stop_stage = 1
                    next_escalate = now_mono + _STOP_TERM_DELAY_S
            elif stop_stage == 1:
                if cancel.is_set():
                    stop_kind = "cancelled"
                if now_mono >= next_escalate:
                    try:
                        proc.terminate()
                    except OSError:
                        pass
                    stop_stage = 2
                    next_escalate = now_mono + _STOP_KILL_DELAY_S
            elif stop_stage == 2:
                if cancel.is_set():
                    stop_kind = "cancelled"
                if now_mono >= next_escalate:
                    try:
                        proc.kill()
                    except OSError:
                        pass
                    stop_stage = 3
            elif cancel.is_set():
                stop_kind = "cancelled"

            next_event = guard_deadline
            if stop_stage in (1, 2):
                next_event = next_escalate
            elif stop_stage >= 3:
                next_event = now_mono + _RUN_POLL_S

            wait_s = min(_RUN_POLL_S, max(0.005, next_event - now_mono))
            try:
                child_rc = proc.wait(timeout=wait_s)
                break
            except subprocess.TimeoutExpired:
                continue
    finally:
        _close_stdin(proc)

    elapsed_real = time.monotonic() - start_mono

    if stop_kind == "cancelled" or cancel.is_set():
        return _signal_rc(got_signal)

    if stop_kind == "guard" or (
        child_rc == 124 and elapsed_real >= hard_real_s - 1.0
    ):
        limit_text = format_duration(limit_s)
        print(
            f"box: light job stopped at the {limit_text} limit; "
            "use a queued job for longer work",
            file=err,
            flush=True,
        )
        return EX_HARDLIMIT

    return 128 + (-child_rc) if child_rc < 0 else child_rc


def main_light(args: RunArgs, env: Mapping[str, str] | None = None) -> int:
    """Validate and run a box-run --light command and return its exit code."""
    env_map: Mapping[str, str] = os.environ if env is None else env
    try:
        if args.est_text is not None:
            raise BoxError(EX_USAGE, "cannot use --est with --light")
        if (
            args.any_list is not None
            or args.tags
            or not args.positional
            or args.positional.startswith("@")
        ):
            raise BoxError(EX_USAGE, "a light job names one box")

        cdir = config.conf_dir(env_map)
        sdir = config.state_dir(env_map)
        boxes = config.load_boxes(cdir)
        qconf = config.load_queue_config(cdir)
        try:
            clock = Clock.from_env(env_map)
        except ValueError as err:
            raise BoxError(EX_USAGE, str(err)) from err

        box_name = config.resolve_box(args.positional, boxes)
        box = boxes[box_name]

        runner.check_detached(args.cmd)

        if box.mode == "hold":
            raise BoxError(
                EX_REFUSED,
                f"{box.name} is held by the owner; light jobs are refused",
            )
        if box.mode == "off":
            raise BoxError(
                EX_REFUSED,
                f"{box.name} is off (owner pause); light jobs are refused",
            )

        if exclusive_blocks_io(sdir, box) is not None:
            raise BoxError(
                EX_REFUSED,
                f"an exclusive job runs on {box.name}; light commands wait until it ends",
            )

        agent = identity.resolve_agent(args.agent, env_map, os.getpid())
        rate_check(sdir, agent, clock.now(), qconf, box=box)

        run_cwd: str | None = args.cwd
        if run_cwd is None and box.preserve_cwd:
            run_cwd = os.getcwd()

        cancel = threading.Event()
        got_signal: list[int] = []

        def _on_signal(signum: int, _frame: FrameType | None) -> None:
            if not got_signal:
                got_signal.append(signum)
            cancel.set()

        bdir = cleanup.box_dir(sdir, box.name)
        with _signal_handlers(_on_signal):
            lock_fd = _acquire_light_lock(bdir, box, clock, cancel)
            if lock_fd is None:
                return _signal_rc(got_signal)
            try:
                return _run_light_process(
                    box=box,
                    cmd=args.cmd,
                    qconf=qconf,
                    clock=clock,
                    cancel=cancel,
                    got_signal=got_signal,
                    err=sys.stderr,
                    cwd=run_cwd,
                )
            finally:
                liveness.release_lock(lock_fd)
    except BoxError as err:
        print(f"box: {err.message}", file=sys.stderr, flush=True)
        return err.code
