"""Queue cleanup and active job view for the box queue."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
import math
from pathlib import Path
import re

from boxq.clock import iso, parse_iso
from boxq.config import BoxConfig, QueueConfig
from boxq.errors import EX_REFUSED
from boxq.history import History
from boxq.liveness import (
    pid_alive,
    pid_state,
    read_slot_info,
    remove_slot_info,
    slot_busy,
)
from boxq.model import QueueState, Request, RunningJob, Tombstone

_SLOT_LOCK_RE = re.compile(r"^slot(\d+)\.lock$")
_SLOT_INFO_RE = re.compile(r"^slot(\d+)\.info$")
_VALID_KINDS = frozenset({"shared", "exclusive"})
_STOPPED_STATES = frozenset({"T", "t"})
_HARD_HEARTBEAT_S = 600.0


def box_dir(state_dir: Path, box: str) -> Path:
    """Return the state folder for one box."""
    return Path(state_dir) / box


def slot_numbers(bdir: Path, slots: int) -> list[int]:
    """Return slot numbers from 1 to the max of slots and slot lock files."""
    highest = max(0, slots)
    if bdir.is_dir():
        try:
            entries = list(bdir.iterdir())
        except OSError:
            entries = []
        for entry in entries:
            match = _SLOT_LOCK_RE.match(entry.name)
            if match is not None and entry.is_file():
                num = int(match.group(1))
                if num > highest:
                    highest = num
    return list(range(1, highest + 1))


def _parse_int(raw: str | None, minimum: int = 1) -> int | None:
    if raw is None:
        return None
    try:
        value = int(raw.strip())
    except ValueError:
        return None
    if value < minimum:
        return None
    return value


def _parse_bool(raw: str | None) -> bool:
    if raw is None:
        return False
    return raw.strip().lower() in ("1", "true", "yes")


def _parse_foreign_start(info: Mapping[str, str], now: float) -> float:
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
                dt = datetime.strptime(cleaned, "%Y-%m-%d %H:%M:%S")
                return dt.astimezone().timestamp()
            except ValueError:
                pass
            try:
                return parse_iso(cleaned)
            except ValueError:
                pass

    return now


def _merge_slot_info(entries: list[dict[str, str]]) -> dict[str, str]:
    merged: dict[str, str] = {}
    for item in entries:
        for key, val in item.items():
            if key not in merged or (not merged[key] and val):
                merged[key] = val
    return merged


def _busy_slot_ids(bdir: Path, slots: int) -> set[str]:
    """Return the request ids in busy slot info files of one box."""
    ids: set[str] = set()
    for num in slot_numbers(bdir, slots):
        if not slot_busy(bdir, num):
            continue
        info = read_slot_info(bdir, num)
        req_id = info.get("id", "").strip()
        if req_id:
            ids.add(req_id)
    return ids


def _remove_free_slot_infos(bdir: Path) -> None:
    """Remove each slot<N>.info file in bdir whose slot lock is free."""
    if not bdir.is_dir():
        return
    try:
        entries = list(bdir.iterdir())
    except OSError:
        return
    for entry in entries:
        match = _SLOT_INFO_RE.match(entry.name)
        if match is None or not entry.is_file():
            continue
        num = int(match.group(1))
        if num < 1:
            continue
        if not slot_busy(bdir, num):
            remove_slot_info(bdir, num)


def cleanup(
    state: QueueState,
    boxes: dict[str, BoxConfig],
    state_dir: Path,
    now: float,
    real_now: float,
    qconf: QueueConfig,
    proc: str = "/proc",
) -> list[Tombstone]:
    """Remove dead requests, stale slot info files, and old tombstones."""
    state_path = Path(state_dir)
    new_tombstones: list[Tombstone] = []
    kept_requests: list[Request] = []
    lost_requests: list[Request] = []

    box_names: set[str] = set(boxes.keys())
    busy_ids_cache: dict[str, set[str]] = {}

    for req in state.requests:
        if req.state == "waiting":
            if not pid_alive(req.pid, req.pid_start, proc=proc):
                new_tombstones.append(
                    Tombstone(
                        id=req.id,
                        reason="waiter died",
                        at=now,
                        code=EX_REFUSED,
                    )
                )
                continue

            hb_age = real_now - req.heartbeat
            if hb_age > _HARD_HEARTBEAT_S or (
                hb_age > qconf.heartbeat_timeout
                and pid_state(req.pid, proc=proc) in _STOPPED_STATES
            ):
                new_tombstones.append(
                    Tombstone(
                        id=req.id,
                        reason="no heartbeat",
                        at=now,
                        code=EX_REFUSED,
                    )
                )
                continue

            kept_requests.append(req)
        elif req.state == "running":
            if req.box:
                box_names.add(req.box)
                if req.box not in busy_ids_cache:
                    slots = boxes[req.box].slots if req.box in boxes else 0
                    busy_ids_cache[req.box] = _busy_slot_ids(
                        box_dir(state_path, req.box), slots
                    )
                if req.id in busy_ids_cache[req.box]:
                    kept_requests.append(req)
                    continue
            lost_requests.append(req)
        else:
            kept_requests.append(req)

    state.requests = kept_requests

    if lost_requests:
        history = History(state_path)
        for req in lost_requests:
            history.append(
                {
                    "id": req.id,
                    "seq": req.seq,
                    "agent": req.agent,
                    "label": req.label,
                    "kind": req.kind,
                    "box": req.box,
                    "est_s": req.est_s,
                    "hard_s": req.hard_s,
                    "start": iso(req.started) if req.started is not None else None,
                    "end": "lost",
                    "real_s": None,
                    "rc": None,
                    "reason": "job process died",
                }
            )

    for box_name in sorted(box_names):
        _remove_free_slot_infos(box_dir(state_path, box_name))

    state.tombstones.extend(new_tombstones)
    state.tombstones = [
        tomb
        for tomb in state.tombstones
        if now - tomb.at <= qconf.tombstone_keep
    ]

    return new_tombstones


def _build_foreign_job(
    box_name: str,
    infos: list[dict[str, str]],
    now: float,
    qconf: QueueConfig,
) -> RunningJob:
    info = _merge_slot_info(infos)
    raw_id = info.get("id", "").strip()
    job_id = raw_id or None
    raw_agent = info.get("agent", "").strip()
    agent = raw_agent or None

    raw_kind = info.get("kind", "").strip()
    kind = raw_kind if raw_kind in _VALID_KINDS else "shared"
    label = info.get("label", "")
    start = _parse_foreign_start(info, now)

    parsed_est = _parse_int(info.get("est_s"), minimum=1)
    if parsed_est is not None:
        est_s = parsed_est
        approximate = False
    else:
        est_s = qconf.default_est_shared
        approximate = True

    parsed_hard = _parse_int(info.get("hard_s"), minimum=1)
    hard_s = parsed_hard if parsed_hard is not None else qconf.hard_s(est_s)
    allow_io = _parse_bool(info.get("allow_io"))

    return RunningJob(
        id=job_id,
        agent=agent,
        kind=kind,
        label=label,
        box=box_name,
        slots=len(infos),
        start=start,
        est_s=est_s,
        hard_s=hard_s,
        allow_io=allow_io,
        foreign=True,
        approximate=approximate,
    )


def collect_running(
    state: QueueState,
    boxes: dict[str, BoxConfig],
    state_dir: Path,
    now: float,
    qconf: QueueConfig,
) -> list[RunningJob]:
    """Return RunningJob entries for active queue requests and foreign jobs."""
    state_path = Path(state_dir)
    jobs: list[RunningJob] = []
    running_keys: set[tuple[str, str]] = set()

    for req in state.running():
        box_name = req.box or ""
        if req.box:
            running_keys.add((req.box, req.id))
        jobs.append(
            RunningJob(
                id=req.id,
                agent=req.agent,
                kind=req.kind,
                label=req.label,
                box=box_name,
                slots=req.slots,
                start=req.started if req.started is not None else now,
                est_s=req.est_s,
                hard_s=req.hard_s,
                allow_io=req.allow_io,
                foreign=False,
                approximate=False,
            )
        )

    for box_name in sorted(boxes):
        cfg = boxes[box_name]
        bdir = box_dir(state_path, box_name)
        pid_groups: dict[str, list[dict[str, str]]] = {}
        ordered_groups: list[list[dict[str, str]]] = []

        for num in slot_numbers(bdir, cfg.slots):
            if not slot_busy(bdir, num):
                continue
            info = read_slot_info(bdir, num)
            info_id = info.get("id", "").strip()
            if info_id and (box_name, info_id) in running_keys:
                continue

            pid_key = info.get("pid", "").strip()
            if pid_key:
                group = pid_groups.get(pid_key)
                if group is None:
                    group = []
                    pid_groups[pid_key] = group
                    ordered_groups.append(group)
                group.append(info)
            else:
                ordered_groups.append([info])

        for group in ordered_groups:
            jobs.append(_build_foreign_job(box_name, group, now, qconf))

    return jobs
