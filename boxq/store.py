"""Locked JSON store and crash recovery for the box queue."""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from contextlib import contextmanager
import fcntl
import json
import math
import os
from pathlib import Path
import re
import tempfile
import time

from boxq.clock import iso, parse_iso
from boxq.history import History
from boxq.liveness import read_slot_info, slot_busy
from boxq.model import QueueState, Request, Target

_SLOT_INFO_RE = re.compile(r"^slot(\d+)\.info$")
_QID_RE = re.compile(r"^q(\d+)$")
_VALID_KINDS = frozenset({"shared", "exclusive"})

_DEFAULT_EST_S = 3600
_DEFAULT_GRACE_FACTOR = 0.25
_DEFAULT_GRACE_MIN_S = 600


def _fsync_dir(path: Path) -> None:
    """Sync a folder so rename operations persist on disk."""
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _write_atomic_bytes(
    tmp_path: Path, target_path: Path, data: bytes, fsync_parent: bool = True
) -> None:
    """Write bytes to tmp_path, sync the file, and replace target_path."""
    with open(tmp_path, "wb") as fh:
        fh.write(data)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp_path, target_path)
    if fsync_parent:
        _fsync_dir(target_path.parent)


def _parse_state_bytes(raw: bytes) -> QueueState | None:
    """Parse UTF-8 JSON bytes into a QueueState, or return None on error."""
    try:
        text = raw.decode("utf-8")
        data = json.loads(text)
        return QueueState.from_json(data)
    except (UnicodeDecodeError, ValueError, TypeError):
        return None


def _read_state_file(path: Path) -> QueueState | None:
    """Read and parse a queue state JSON file, or return None on error."""
    try:
        raw = path.read_bytes()
    except OSError:
        return None
    return _parse_state_bytes(raw)


def _parse_int(raw: str | None, default: int, minimum: int | None = None) -> int:
    """Parse an integer string, or return default on error."""
    if raw is None:
        return default
    try:
        val = int(raw.strip())
    except ValueError:
        return default
    if minimum is not None and val < minimum:
        return default
    return val


def _parse_bool(raw: str | None) -> bool:
    """Parse a boolean flag from a slot info string."""
    if raw is None:
        return False
    return raw.strip().lower() in ("1", "true", "yes")


def _parse_seq(info: Mapping[str, str]) -> int:
    """Extract a sequence integer from slot info keys, or return 0."""
    seq = _parse_int(info.get("seq"), -1, minimum=0)
    if seq >= 0:
        return seq
    raw_id = info.get("id", "").strip()
    match = _QID_RE.match(raw_id)
    if match is not None:
        return int(match.group(1))
    return 0


def _parse_start_time(info: Mapping[str, str], fallback: float) -> float:
    """Parse a job start timestamp from slot info keys, or return fallback."""
    raw_ts = info.get("start_ts")
    if raw_ts is not None:
        try:
            val = float(raw_ts.strip())
            if math.isfinite(val):
                return val
        except ValueError:
            pass

    raw_start = info.get("start")
    if raw_start is not None:
        cleaned = raw_start.strip()
        if cleaned:
            try:
                return parse_iso(cleaned)
            except ValueError:
                pass
            try:
                val = float(cleaned)
                if math.isfinite(val):
                    return val
            except ValueError:
                pass

    return fallback


def _default_hard_s(est_s: int) -> int:
    """Compute the default hard limit in seconds from an estimate."""
    grace = max(int(est_s * _DEFAULT_GRACE_FACTOR), _DEFAULT_GRACE_MIN_S)
    return est_s + grace


def _merge_slot_info(entries: list[dict[str, str]]) -> dict[str, str]:
    """Merge slot info dicts and prefer non-empty values from earlier slots."""
    merged: dict[str, str] = {}
    for item in entries:
        for key, val in item.items():
            if key not in merged or (not merged[key] and val):
                merged[key] = val
    return merged


def _build_running_request(
    box: str, req_id: str, infos: list[dict[str, str]], now: float
) -> Request:
    """Build one Request in the running state from grouped slot info dicts."""
    info = _merge_slot_info(infos)
    slot_count = len(infos)
    seq = _parse_seq(info)
    agent = info.get("agent", "").strip() or "unknown"
    label = info.get("label", "")

    raw_kind = info.get("kind", "").strip()
    if raw_kind in _VALID_KINDS:
        kind = raw_kind
    else:
        kind = "exclusive" if slot_count > 1 else "shared"

    est_s = _parse_int(info.get("est_s"), _DEFAULT_EST_S, minimum=1)
    hard_s = _parse_int(info.get("hard_s"), _default_hard_s(est_s), minimum=1)
    allow_io = _parse_bool(info.get("allow_io"))
    pid = _parse_int(info.get("pid"), 0, minimum=0)
    pid_start = _parse_int(info.get("pid_start"), 0, minimum=0)
    cwd = info.get("cwd", "")
    cmd = info.get("cmd", "")
    started = _parse_start_time(info, now)

    return Request(
        id=req_id,
        seq=seq,
        agent=agent,
        label=label,
        kind=kind,
        slots=slot_count,
        est_s=est_s,
        hard_s=hard_s,
        target=Target(boxes=[box]),
        allow_io=allow_io,
        pid=pid,
        pid_start=pid_start,
        cwd=cwd,
        cmd=cmd,
        submitted=started,
        wait_until=None,
        heartbeat=now,
        state="running",
        box=box,
        started=started,
    )


class QueueStore:
    """Locked file store for queue.json with backup and crash recovery."""

    def __init__(self, state_dir: Path) -> None:
        self.state_dir = Path(state_dir)
        self.lock_path = self.state_dir / "queue.lock"
        self.json_path = self.state_dir / "queue.json"
        self.bak_path = self.state_dir / "queue.json.bak"
        self.epoch_path = self.state_dir / "queue.epoch"
        self.errors_path = self.state_dir / "errors.log"
        self.exclusive: bool = False
        self.recovered: str | None = None
        self._lock_fd: int | None = None
        self.state_dir.mkdir(parents=True, exist_ok=True)

    @contextmanager
    def locked(self, exclusive: bool = True) -> Iterator[QueueStore]:
        """Acquire queue.lock with flock, yield self, and release the lock."""
        if self._lock_fd is not None:
            raise RuntimeError("this store already holds queue.lock")

        self.state_dir.mkdir(parents=True, exist_ok=True)
        fd = os.open(self.lock_path, os.O_RDWR | os.O_CREAT, 0o664)
        os.set_inheritable(fd, False)
        mode = fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH
        try:
            fcntl.flock(fd, mode)
        except BaseException:
            os.close(fd)
            raise

        self._lock_fd = fd
        self.exclusive = bool(exclusive)
        try:
            yield self
        finally:
            self._lock_fd = None
            self.exclusive = False
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            except OSError:
                pass
            try:
                os.close(fd)
            except OSError:
                pass

    def _require_lock(self, need_exclusive: bool = False) -> None:
        if self._lock_fd is None:
            raise RuntimeError("this store does not hold queue.lock")
        if need_exclusive and not self.exclusive:
            raise RuntimeError("save requires an exclusive queue lock")

    def _read_epoch(self) -> int:
        try:
            raw = self.epoch_path.read_text(encoding="utf-8")
        except OSError:
            return 0
        return _parse_int(raw, 0, minimum=0)

    def _write_epoch(self, epoch: int) -> None:
        self.state_dir.mkdir(parents=True, exist_ok=True)
        tmp_path: Path | None = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                dir=self.state_dir,
                prefix=".queue.epoch.",
                suffix=".tmp",
                delete=False,
            ) as tmp_file:
                tmp_path = Path(tmp_file.name)
                tmp_file.write(f"{epoch}\n")
                tmp_file.flush()
                os.fsync(tmp_file.fileno())
            os.replace(tmp_path, self.epoch_path)
            tmp_path = None
            _fsync_dir(self.state_dir)
        finally:
            if tmp_path is not None and tmp_path.exists():
                tmp_path.unlink()

    def _scan_slots(self) -> tuple[int, list[Request]]:
        """Scan box folders for the largest slot seq and busy slot jobs."""
        max_slot_seq = 0
        grouped: dict[tuple[str, str], list[dict[str, str]]] = {}

        if not self.state_dir.is_dir():
            return 0, []

        for entry in sorted(self.state_dir.iterdir(), key=lambda p: p.name):
            if not entry.is_dir():
                continue
            box_name = entry.name
            slot_numbers: list[int] = []
            try:
                children = list(entry.iterdir())
            except OSError:
                continue
            for child in children:
                match = _SLOT_INFO_RE.match(child.name)
                if match is not None and child.is_file():
                    slot_numbers.append(int(match.group(1)))

            for slot_num in sorted(slot_numbers):
                info = read_slot_info(entry, slot_num)
                if not info:
                    continue
                seq = _parse_seq(info)
                if seq > max_slot_seq:
                    max_slot_seq = seq
                req_id = info.get("id", "").strip()
                if not req_id:
                    continue
                if not slot_busy(entry, slot_num):
                    continue
                grouped.setdefault((box_name, req_id), []).append(info)

        now = time.time()
        rebuilt = [
            _build_running_request(box_name, req_id, infos, now)
            for (box_name, req_id), infos in grouped.items()
        ]
        rebuilt.sort(key=lambda req: (req.seq, req.id))
        return max_slot_seq, rebuilt

    def load(self) -> QueueState:
        """Load QueueState under the lock with backup fallback and crash recovery."""
        self._require_lock(need_exclusive=False)

        if not self.json_path.exists():
            self.recovered = None
            return QueueState()

        state = _read_state_file(self.json_path)
        if state is not None:
            self.recovered = None
            return state

        bak_state = _read_state_file(self.bak_path)
        if bak_state is not None:
            self.recovered = "bak"
            self.log_error("queue.json bad; used queue.json.bak")
            return bak_state

        history_max = History(self.state_dir).max_seq()
        slot_max, running_requests = self._scan_slots()
        next_seq = max(history_max, slot_max) + 1
        new_epoch = self._read_epoch() + 1
        self._write_epoch(new_epoch)
        self.recovered = "reset"
        self.log_error(
            f"queue.json and queue.json.bak bad; reset queue "
            f"(reset_epoch={new_epoch}, next_seq={next_seq})"
        )
        return QueueState(
            next_seq=next_seq,
            reset_epoch=new_epoch,
            requests=running_requests,
        )

    def save(self, state: QueueState) -> None:
        """Save QueueState atomically under the exclusive lock and update .bak."""
        self._require_lock(need_exclusive=True)
        self.state_dir.mkdir(parents=True, exist_ok=True)

        if self.json_path.exists():
            try:
                old_bytes = self.json_path.read_bytes()
            except OSError:
                old_bytes = None
            if old_bytes is not None and _parse_state_bytes(old_bytes) is not None:
                bak_tmp = self.state_dir / "queue.json.bak.tmp"
                _write_atomic_bytes(
                    bak_tmp, self.bak_path, old_bytes, fsync_parent=False
                )

        payload = (
            json.dumps(state.to_json(), indent=1, sort_keys=False) + "\n"
        ).encode("utf-8")
        json_tmp = self.state_dir / "queue.json.tmp"
        _write_atomic_bytes(json_tmp, self.json_path, payload, fsync_parent=True)

    def log_error(self, text: str) -> None:
        """Append one timestamped error line to errors.log."""
        self.state_dir.mkdir(parents=True, exist_ok=True)
        clean = text.replace("\r\n", " ").replace("\n", " ").replace("\r", " ")
        line = f"{iso(time.time())} {clean}\n"
        with open(self.errors_path, "a", encoding="utf-8") as fh:
            fh.write(line)
            fh.flush()
            os.fsync(fh.fileno())
