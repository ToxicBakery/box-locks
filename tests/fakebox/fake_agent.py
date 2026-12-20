#!/usr/bin/env python3
"""Run one fake agent box-run job and record its remote and waiter logs."""

from __future__ import annotations

import argparse
import fcntl
import os
from pathlib import Path
import re
import shlex
import signal
import subprocess
import sys
import tempfile
import threading
import time
from types import FrameType

_REPO_ROOT = Path(__file__).resolve().parents[2]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from boxq import liveness
from boxq.duration import parse_duration

_SLOT_INFO_RE = re.compile(r"^slot(\d+)\.info$")


def _with_repo_pythonpath(existing: str | None) -> str:
    """Return a PYTHONPATH value that includes the repository root."""
    root_text = str(_REPO_ROOT)
    if not existing:
        return root_text
    parts = [part for part in existing.split(os.pathsep) if part]
    if root_text in parts:
        return existing
    return os.pathsep.join([root_text, *parts])


def _append_log_line(log_path: Path, line: str) -> None:
    """Append one line to log_path under an exclusive flock."""
    log_path.parent.mkdir(parents=True, exist_ok=True)
    lock_path = Path(f"{log_path}.lock")
    with open(lock_path, "a", encoding="utf-8") as lock_file:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
        try:
            with open(log_path, "a", encoding="utf-8") as log_file:
                log_file.write(line + "\n")
                log_file.flush()
        finally:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)


def _write_pid_file(pid_path: Path, pid: int) -> None:
    """Write pid atomically to pid_path."""
    pid_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=pid_path.parent,
            prefix=".pid.",
            suffix=".tmp",
            delete=False,
        ) as tmp_file:
            tmp_path = Path(tmp_file.name)
            tmp_file.write(f"{pid}\n")
            tmp_file.flush()
            os.fsync(tmp_file.fileno())
        os.replace(tmp_path, pid_path)
        tmp_path = None
    finally:
        if tmp_path is not None and tmp_path.exists():
            tmp_path.unlink()


def _detect_slots(state_dir: Path | None, box_name: str, req_id: str) -> list[int]:
    """Read slot<N>.info files on box_name and return slot numbers for req_id."""
    if state_dir is None or not box_name or not req_id:
        return []
    bdir = state_dir / box_name
    if not bdir.is_dir():
        return []
    nums: list[int] = []
    try:
        entries = list(bdir.iterdir())
    except OSError:
        return []
    for entry in entries:
        match = _SLOT_INFO_RE.match(entry.name)
        if match is None or not entry.is_file():
            continue
        num = int(match.group(1))
        info = liveness.read_slot_info(bdir, num)
        if info.get("id", "").strip() == req_id:
            nums.append(num)
    return sorted(nums)


def _run_remote_job(args: argparse.Namespace) -> int:
    """Execute inside the fake box wrapper, log start and end, and sleep run_s."""
    log_path = Path(args.log)
    box_name = os.environ.get("BOX_NAME", "unknown")
    req_id = os.environ.get("BOX_REQUEST_ID", "unknown")
    raw_state = os.environ.get("BOX_STATE_DIR")
    state_dir = Path(raw_state) if raw_state else None

    pid_path = Path(f"{log_path}.{req_id}.pid")
    _write_pid_file(pid_path, os.getpid())

    slot_nums = _detect_slots(state_dir, box_name, req_id)
    slot_text = ",".join(str(num) for num in slot_nums) if slot_nums else "none"
    count = len(slot_nums)
    label_val = args.label if args.label else "-"
    slots_info = (
        f"kind={args.kind} slots={slot_text} count={count} "
        f"agent={args.agent} label={label_val}"
    )

    start_ts = time.time()
    _append_log_line(
        log_path,
        f"start {box_name} {req_id} {start_ts:.6f} {slots_info}",
    )

    run_s = float(args.run_s)
    if run_s > 0:
        time.sleep(run_s)

    end_ts = time.time()
    _append_log_line(log_path, f"end {box_name} {req_id} {end_ts:.6f}")
    return 0


def _open_agent_log(log_path: Path, index: int | None) -> tuple[Path, int]:
    """Create a unique <log>.agent-<n> file and return its path and fd."""
    log_path.parent.mkdir(parents=True, exist_ok=True)
    if index is not None:
        path = Path(f"{log_path}.agent-{index}")
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
        return path, fd

    n = 1
    while True:
        path = Path(f"{log_path}.agent-{n}")
        try:
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
            return path, fd
        except FileExistsError:
            n += 1


def _default_run_s(est_text: str) -> float:
    """Convert queue estimate text to real seconds with BOX_CLOCK_SCALE."""
    est_s = parse_duration(est_text, "m")
    assert est_s is not None
    raw_scale = os.environ.get("BOX_CLOCK_SCALE", "1")
    scale = float(raw_scale) if raw_scale else 1.0
    if scale <= 0:
        raise ValueError(f"bad BOX_CLOCK_SCALE: {raw_scale!r}")
    return float(est_s) / scale


def _build_remote_cmd(args: argparse.Namespace, run_s: float) -> str:
    """Build the remote shell command string for box-run."""
    parts = [
        "exec",
        sys.executable,
        str(Path(__file__).resolve()),
        "--remote-job",
        "--agent",
        args.agent,
        "--kind",
        args.kind,
        "--log",
        str(Path(args.log).resolve()),
        "--run-s",
        f"{run_s:.6f}",
    ]
    if args.label:
        parts.extend(["--label", args.label])
    return " ".join(shlex.quote(part) for part in parts)


def _run_agent(args: argparse.Namespace) -> int:
    """Launch one box-run child process and record its stderr and exit code."""
    log_path = Path(args.log).resolve()
    run_s = (
        float(args.run_s)
        if args.run_s is not None
        else _default_run_s(args.est)
    )
    remote_cmd = _build_remote_cmd(args, run_s)

    box_bin = os.environ.get("BOX_TEST_BIN")
    if box_bin:
        cmd: list[str] = [box_bin, "box-run"]
    else:
        cmd = [sys.executable, "-m", "boxq.cli", "box-run"]
    cmd.extend(
        [
            args.target,
            "--est",
            args.est,
            "--wait",
            args.wait,
        ]
    )
    if args.kind == "exclusive":
        cmd.append("--exclusive")
    if args.label:
        cmd.extend(["--label", args.label])
    if args.allow_io:
        cmd.append("--allow-io")
    cmd.extend(["--", remote_cmd])

    child_env = dict(os.environ)
    child_env["BOX_AGENT"] = args.agent
    child_env["PYTHONPATH"] = _with_repo_pythonpath(child_env.get("PYTHONPATH"))

    _agent_path, agent_fd = _open_agent_log(log_path, args.index)
    with os.fdopen(agent_fd, "w", encoding="utf-8") as agent_file:
        proc = subprocess.Popen(
            cmd,
            env=child_env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
        )

        def _forward_term(signum: int, _frame: FrameType | None) -> None:
            try:
                proc.send_signal(signum)
            except OSError:
                pass

        signal.signal(signal.SIGTERM, _forward_term)

        agent_file.write(f"agent={args.agent}\n")
        agent_file.write(f"target={args.target}\n")
        agent_file.write(f"kind={args.kind}\n")
        agent_file.write(f"est={args.est}\n")
        agent_file.write(f"label={args.label}\n")
        agent_file.write(f"run_s={run_s:.6f}\n")
        agent_file.write(f"box_run_pid={proc.pid}\n")
        agent_file.flush()

        def _drain_stdout() -> None:
            assert proc.stdout is not None
            try:
                for _line in proc.stdout:
                    pass
            finally:
                proc.stdout.close()

        drain_thread = threading.Thread(target=_drain_stdout, daemon=True)
        drain_thread.start()

        assert proc.stderr is not None
        try:
            for raw_line in proc.stderr:
                ts = time.time()
                line = raw_line.rstrip("\r\n")
                agent_file.write(f"stderr {ts:.6f} {line}\n")
                agent_file.flush()
        finally:
            proc.stderr.close()

        rc = proc.wait()
        drain_thread.join(timeout=5.0)
        exit_code = 128 + (-rc) if rc < 0 else rc
        agent_file.write(f"exit_code={exit_code}\n")
        agent_file.flush()
        return exit_code


def _build_parser() -> argparse.ArgumentParser:
    """Build the command-line parser for fake_agent.py."""
    parser = argparse.ArgumentParser(
        description="Run one fake box-run job for concurrency tests."
    )
    parser.add_argument("--remote-job", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--agent", required=True, help="Agent name for BOX_AGENT.")
    parser.add_argument("--target", default="", help="Target box or @class.")
    parser.add_argument("--est", default="", help="Queue estimate duration text.")
    parser.add_argument(
        "--kind",
        choices=("shared", "exclusive"),
        default="shared",
        help="Job kind (shared or exclusive).",
    )
    parser.add_argument("--log", required=True, help="Shared event log file path.")
    parser.add_argument(
        "--run-s",
        type=float,
        default=None,
        help="Real run duration of the fake remote job in seconds.",
    )
    parser.add_argument(
        "--wait",
        default="inf",
        help="Queue wait duration passed to box-run (default: inf).",
    )
    parser.add_argument("--label", default="", help="Optional job label.")
    parser.add_argument(
        "--allow-io",
        action="store_true",
        help="Pass --allow-io to box-run.",
    )
    parser.add_argument(
        "--index",
        type=int,
        default=None,
        help="Optional integer index for the <log>.agent-<n> file.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    """Parse arguments and run the agent or the remote fake job."""
    parser = _build_parser()
    args = parser.parse_args(argv)
    if args.remote_job:
        if args.run_s is None:
            parser.error("--run-s is required with --remote-job")
        return _run_remote_job(args)
    if not args.target:
        parser.error("--target is required")
    if not args.est:
        parser.error("--est is required")
    return _run_agent(args)


if __name__ == "__main__":
    sys.exit(main())
