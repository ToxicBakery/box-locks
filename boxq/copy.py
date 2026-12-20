"""Argument checks, lock control, and command execution for box-cp."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import threading
import time
from types import FrameType
from typing import TextIO

from boxq import cleanup, config, light, liveness, views
from boxq.clock import Clock, hhmm
from boxq.config import BoxConfig
from boxq.duration import format_duration
from boxq.errors import (
    BoxError,
    EX_CANCELLED,
    EX_HARDLIMIT,
    EX_REFUSED,
    EX_USAGE,
)

_RSYNC_VALUE_OPTS = frozenset(
    {
        "-e",
        "--rsh",
        "--exclude",
        "--include",
        "--filter",
        "-f",
        "--exclude-from",
        "--include-from",
        "--files-from",
        "--rsync-path",
        "--chmod",
        "--log-file",
        "-T",
        "--temp-dir",
        "--partial-dir",
        "--backup-dir",
        "--compare-dest",
        "--link-dest",
        "--copy-dest",
        "--port",
        "-B",
        "--block-size",
    }
)

_SCP_VALUE_OPTS = frozenset(
    {
        "-P",
        "-i",
        "-o",
        "-F",
        "-c",
        "-l",
        "-S",
        "-J",
        "-D",
        "-X",
    }
)

_REMOTE_PATH_RE = re.compile(r"^(?:[^@/:\s]+@)?([^/:\s]+):")
_STOP_KILL_DELAY_S = 10.0
_RUN_POLL_S = 0.05


def check_copy_args(
    box: BoxConfig,
    argv: list[str],
    boxes: dict[str, BoxConfig],
) -> list[int]:
    """Validate rsync or scp arguments and return the indexes of remote paths."""
    _ = boxes
    if not argv or argv[0] not in ("rsync", "scp"):
        raise BoxError(EX_USAGE, "box-cp runs only rsync or scp")

    value_opts = _RSYNC_VALUE_OPTS if argv[0] == "rsync" else _SCP_VALUE_OPTS
    allowed_hosts: set[str] = set(box.hosts)
    allowed_hosts.add(box.name)
    if box.ssh:
        allowed_hosts.add(box.ssh)

    remote_idx: list[int] = []
    end_of_opts = False
    i = 1
    while i < len(argv):
        word = argv[i]
        if not end_of_opts:
            if word == "--":
                end_of_opts = True
                i += 1
                continue
            if word in value_opts:
                i += 2
                continue
            if word.startswith("-"):
                i += 1
                continue

        match = _REMOTE_PATH_RE.match(word)
        if match is not None:
            host = match.group(1)
            if host not in allowed_hosts:
                raise BoxError(
                    EX_USAGE,
                    f"remote path '{word}' is not on {box.name}",
                )
            remote_idx.append(i)
        i += 1

    if not remote_idx:
        raise BoxError(
            EX_USAGE,
            f"no remote path names {box.name}; give <host>:<path>",
        )
    return remote_idx


def local_argv(argv: list[str], remote_idx: list[int]) -> list[str]:
    """Convert remote host:path arguments to local paths for transport=local."""
    out = list(argv)
    for idx in remote_idx:
        word = out[idx]
        match = _REMOTE_PATH_RE.match(word)
        if match is not None:
            out[idx] = word[match.end() :]
    return out


def split_spec(spec: str, option: str) -> tuple[str, str]:
    """Split a LOCAL:REMOTE or REMOTE:LOCAL spec on the first colon."""
    opt = option if option.startswith("--") else f"--{option}"
    form = "REMOTE:LOCAL" if opt == "--pull" else "LOCAL:REMOTE"
    if ":" not in spec:
        raise BoxError(EX_USAGE, f"{opt} needs {form}")
    first, second = spec.split(":", 1)
    if not first or not second:
        raise BoxError(EX_USAGE, f"{opt} needs {form}")
    return first, second


def transfer_argv(
    box: BoxConfig,
    src: str,
    dst: str,
    direction: str,
) -> list[str]:
    """Build the command argv for one push or pull transfer on box."""
    if direction not in ("push", "pull"):
        raise ValueError(f"unknown transfer direction: {direction!r}")

    if box.transport == "local":
        if shutil.which("rsync") is not None:
            return ["rsync", "-a", src, dst]
        return ["cp", "-a", src, dst]

    if box.transport != "ssh":
        raise ValueError(f"unknown transport: {box.transport!r}")

    if direction == "push":
        src_arg = src
        dst_arg = f"{box.ssh}:{dst}"
    else:
        src_arg = f"{box.ssh}:{src}"
        dst_arg = dst

    if box.copy_tool == "rsync":
        return ["rsync", "-a", src_arg, dst_arg]
    if box.copy_tool == "scp":
        return ["scp", "-r", "-q", src_arg, dst_arg]
    raise ValueError(f"unknown copy_tool: {box.copy_tool!r}")


def run_transfers(
    box: BoxConfig,
    specs: list[str],
    direction: str,
    err: TextIO = sys.stderr,
) -> int:
    """Run push or pull transfers in order and return the first non-zero exit code."""
    if direction not in ("push", "pull"):
        raise ValueError(f"unknown transfer direction: {direction!r}")

    option = "--push" if direction == "push" else "--pull"
    for spec in specs:
        src, dst = split_spec(spec, option)
        if direction == "push":
            print(f"box: push {src} -> {box.name}:{dst}", file=err, flush=True)
        else:
            print(f"box: pull {box.name}:{src} -> {dst}", file=err, flush=True)
        argv = transfer_argv(box, src, dst, direction)
        try:
            proc = subprocess.run(argv, stdin=subprocess.DEVNULL, check=False)
        except FileNotFoundError:
            print(f"box: {argv[0]}: command not found", file=err, flush=True)
            return 127
        except OSError as exc:
            print(f"box: cannot run '{argv[0]}': {exc}", file=err, flush=True)
            return 127
        rc = 128 + (-proc.returncode) if proc.returncode < 0 else proc.returncode
        if rc != 0:
            return rc
    return 0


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


def _near_exclusive_reservation(
    snap: views.Snapshot,
    box_name: str,
) -> tuple[str, float] | None:
    """Return (req_id, eta) for the first near exclusive reservation on box_name."""
    waiting_by_id = {req.id: req for req in snap.state.waiting()}
    limit_s = snap.qconf.copy_timeout
    chosen: tuple[float, str] | None = None
    for req_id in snap.plan.order:
        req = waiting_by_id.get(req_id)
        entry = snap.plan.entries.get(req_id)
        if req is None or entry is None:
            continue
        if req.kind != "exclusive" or req.allow_io:
            continue
        if entry.box != box_name or entry.eta is None:
            continue
        if entry.eta - snap.now <= limit_s:
            if chosen is None or entry.eta < chosen[0]:
                chosen = (entry.eta, req.id)
    if chosen is None:
        return None
    return chosen[1], chosen[0]


def _take_copy_lock(bdir: Path, copy_max: int, box_name: str) -> int:
    """Take one free copy.lock.K file at once, or raise BoxError(EX_REFUSED)."""
    for idx in range(1, copy_max + 1):
        fd = liveness.take_lock(bdir / f"copy.lock.{idx}")
        if fd is not None:
            return fd
    raise BoxError(
        EX_REFUSED,
        f"{copy_max} copies already run to {box_name}; try again later",
    )


def _signal_group(proc: subprocess.Popen[bytes], sig: int) -> None:
    """Send sig to the process group of proc, or to proc if no group exists."""
    try:
        if os.getpgid(proc.pid) == proc.pid:
            os.killpg(proc.pid, sig)
            return
    except OSError:
        pass
    try:
        proc.send_signal(sig)
    except OSError:
        pass


def _run_copy_process(
    run_argv: list[str],
    timeout_s: int,
    clock: Clock,
    cancel: threading.Event,
    got_signal: list[int],
    proc_env: Mapping[str, str] | None = None,
    err: TextIO = sys.stderr,
) -> int:
    """Run the copy process with a local timeout and SIGINT or SIGTERM stop."""
    if cancel.is_set():
        return _signal_rc(got_signal)

    timeout_real_s = clock.real(timeout_s)
    start_mono = time.monotonic()
    deadline = start_mono + timeout_real_s

    try:
        proc = subprocess.Popen(
            run_argv,
            env=None if proc_env is None else dict(proc_env),
            start_new_session=True,
        )
    except FileNotFoundError as exc:
        raise BoxError(127, f"{run_argv[0]}: command not found") from exc
    except OSError as exc:
        raise BoxError(127, f"cannot run '{run_argv[0]}': {exc}") from exc

    stop_kind: str | None = None
    stop_stage = 0
    kill_at = 0.0

    while True:
        child_rc = proc.poll()
        if child_rc is not None:
            break

        now_mono = time.monotonic()
        if stop_stage == 0:
            if cancel.is_set():
                stop_kind = "cancelled"
                _signal_group(proc, signal.SIGTERM)
                stop_stage = 1
                kill_at = now_mono + _STOP_KILL_DELAY_S
            elif now_mono >= deadline:
                stop_kind = "timeout"
                _signal_group(proc, signal.SIGTERM)
                stop_stage = 1
                kill_at = now_mono + _STOP_KILL_DELAY_S
        elif stop_stage == 1:
            if cancel.is_set():
                stop_kind = "cancelled"
            if now_mono >= kill_at:
                _signal_group(proc, signal.SIGKILL)
                stop_stage = 2
        elif cancel.is_set():
            stop_kind = "cancelled"

        if stop_stage == 0:
            next_event = deadline
        elif stop_stage == 1:
            next_event = kill_at
        else:
            next_event = now_mono + _RUN_POLL_S

        wait_s = min(_RUN_POLL_S, max(0.005, next_event - now_mono))
        try:
            child_rc = proc.wait(timeout=wait_s)
            break
        except subprocess.TimeoutExpired:
            continue

    if stop_kind == "cancelled" or cancel.is_set():
        return _signal_rc(got_signal)

    if stop_kind == "timeout":
        limit_text = format_duration(timeout_s)
        print(
            f"box: the copy stopped at the {limit_text} limit",
            file=err,
            flush=True,
        )
        return EX_HARDLIMIT

    return 128 + (-child_rc) if child_rc < 0 else child_rc


def main_cp(argv: list[str], env: Mapping[str, str] | None = None) -> int:
    """Validate and run a box-cp command and return its exit code."""
    env_map: Mapping[str, str] = os.environ if env is None else env
    try:
        if len(argv) < 3:
            raise BoxError(EX_USAGE, "usage: box-cp <box> -- rsync|scp <args>")
        if argv[1] != "--":
            raise BoxError(EX_USAGE, "put the copy command after --")

        box_spec = argv[0]
        copy_argv = argv[2:]

        cdir = config.conf_dir(env_map)
        sdir = config.state_dir(env_map)
        boxes = config.load_boxes(cdir)
        try:
            clock = Clock.from_env(env_map)
        except ValueError as err:
            raise BoxError(EX_USAGE, str(err)) from err

        box_name = config.resolve_box(box_spec, boxes)
        box = boxes[box_name]
        remote_idx = check_copy_args(box, copy_argv, boxes)

        if box.mode == "off":
            raise BoxError(EX_REFUSED, f"{box.name} is off (owner pause)")
        if box.mode == "hold":
            raise BoxError(EX_REFUSED, f"{box.name} is held by the owner")

        if light.exclusive_blocks_io(sdir, box) is not None:
            raise BoxError(
                EX_REFUSED,
                f"an exclusive job runs on {box.name}; copy after it ends",
            )

        snap = views.take_snapshot(cdir, sdir, clock)
        near = _near_exclusive_reservation(snap, box.name)
        if near is not None:
            req_id, eta = near
            limit_text = format_duration(snap.qconf.copy_timeout)
            raise BoxError(
                EX_REFUSED,
                f"an exclusive job ({req_id}) starts on {box.name} at about {hhmm(eta)}, "
                f"within the {limit_text} copy limit; put the copy into the job "
                "(--push/--pull) or copy after it",
            )

        cancel = threading.Event()
        got_signal: list[int] = []

        def _on_signal(signum: int, _frame: FrameType | None) -> None:
            if not got_signal:
                got_signal.append(signum)
            cancel.set()

        run_argv = (
            local_argv(copy_argv, remote_idx)
            if box.transport == "local"
            else list(copy_argv)
        )
        proc_env: dict[str, str] | None = None
        if env is not None:
            proc_env = dict(os.environ)
            proc_env.update(env)

        bdir = cleanup.box_dir(sdir, box.name)
        with _signal_handlers(_on_signal):
            if cancel.is_set():
                return _signal_rc(got_signal)
            lock_fd = _take_copy_lock(bdir, snap.qconf.copy_max, box.name)
            try:
                return _run_copy_process(
                    run_argv=run_argv,
                    timeout_s=snap.qconf.copy_timeout,
                    clock=clock,
                    cancel=cancel,
                    got_signal=got_signal,
                    proc_env=proc_env,
                    err=sys.stderr,
                )
            finally:
                liveness.release_lock(lock_fd)
    except BoxError as err:
        print(f"box: {err.message}", file=sys.stderr, flush=True)
        return err.code
