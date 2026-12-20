"""Process liveness checks and slot lock and info file helpers."""

from __future__ import annotations

from collections.abc import Mapping
import fcntl
import os
from pathlib import Path
import tempfile


def read_stat(pid: int, proc: str = "/proc") -> tuple[str, int] | None:
    """Read (state, start_time) from <proc>/<pid>/stat, or return None."""
    if pid <= 0:
        return None
    try:
        text = (Path(proc) / str(pid) / "stat").read_text(
            encoding="utf-8", errors="replace"
        )
    except OSError:
        return None
    rparen = text.rfind(")")
    if rparen == -1:
        return None
    fields = text[rparen + 1 :].split()
    if len(fields) <= 19:
        return None
    try:
        start_time = int(fields[19])
    except ValueError:
        return None
    return fields[0], start_time


def pid_state(pid: int, proc: str = "/proc") -> str | None:
    """Return the process state letter from stat, or None."""
    result = read_stat(pid, proc=proc)
    return None if result is None else result[0]


def pid_start(pid: int, proc: str = "/proc") -> int | None:
    """Return field 22 (process start time) from stat, or None."""
    result = read_stat(pid, proc=proc)
    return None if result is None else result[1]


def pid_alive(pid: int, start: int | None, proc: str = "/proc") -> bool:
    """Return True when pid exists, is not Z or X, and matches start."""
    result = read_stat(pid, proc=proc)
    if result is None:
        return False
    state, actual_start = result
    if state in ("Z", "X"):
        return False
    if start is not None and actual_start != start:
        return False
    return True


def lock_busy(path: Path) -> bool:
    """Return True when another open file holds an exclusive flock on path."""
    if not path.exists():
        return False
    try:
        fd = os.open(path, os.O_RDONLY)
    except FileNotFoundError:
        return False
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        fcntl.flock(fd, fcntl.LOCK_UN)
        return False
    finally:
        os.close(fd)


def slot_lock_path(box_dir: Path, n: int) -> Path:
    """Return the lock file path for slot n."""
    return box_dir / f"slot{n}.lock"


def slot_busy(box_dir: Path, n: int) -> bool:
    """Return True when slot n lock is held."""
    return lock_busy(slot_lock_path(box_dir, n))


def take_lock(path: Path) -> int | None:
    """Take an exclusive flock without wait on path and return its fd, or None."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o664)
    os.set_inheritable(fd, False)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        os.close(fd)
        return None
    except BaseException:
        os.close(fd)
        raise
    return fd


def release_lock(fd: int) -> None:
    """Unlock and close fd; ignore OSError."""
    try:
        fcntl.flock(fd, fcntl.LOCK_UN)
    except OSError:
        pass
    try:
        os.close(fd)
    except OSError:
        pass


def read_slot_info(box_dir: Path, n: int) -> dict[str, str]:
    """Read key=value lines from slot<n>.info, or return {} if absent."""
    path = box_dir / f"slot{n}.info"
    try:
        text = path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return {}
    info: dict[str, str] = {}
    for line in text.splitlines():
        if "=" not in line:
            continue
        key, val = line.split("=", 1)
        info[key] = val
    return info


def write_slot_info(
    box_dir: Path, n: int, info: Mapping[str, object]
) -> None:
    """Write slot<n>.info atomically as key=value lines."""
    box_dir.mkdir(parents=True, exist_ok=True)
    path = box_dir / f"slot{n}.info"
    lines: list[str] = []
    for key, val in info.items():
        clean = str(val).replace("\r\n", " ").replace("\n", " ").replace("\r", " ")
        lines.append(f"{key}={clean}")
    content = "\n".join(lines) + ("\n" if lines else "")

    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=box_dir,
            prefix=f".slot{n}.info.",
            suffix=".tmp",
            delete=False,
        ) as tmp_file:
            tmp_path = Path(tmp_file.name)
            tmp_file.write(content)
            tmp_file.flush()
            os.fsync(tmp_file.fileno())
        os.replace(tmp_path, path)
        tmp_path = None
    finally:
        if tmp_path is not None and tmp_path.exists():
            tmp_path.unlink()


def remove_slot_info(box_dir: Path, n: int) -> None:
    """Remove slot<n>.info if it exists."""
    path = box_dir / f"slot{n}.info"
    try:
        path.unlink()
    except FileNotFoundError:
        pass
