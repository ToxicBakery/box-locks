"""Snapshot capture and JSON and text views for the box queue."""

from __future__ import annotations

from dataclasses import dataclass, field
import math
from pathlib import Path
import time
from typing import Any

from boxq import cleanup, config, liveness, schedule
from boxq.clock import Clock, hhmm, iso
from boxq.config import BoxConfig, QueueConfig
from boxq.duration import format_duration
from boxq.model import Plan, PlanEntry, QueueState, Request, RunningJob, Target
from boxq.store import QueueStore

_QUEUE_HEADERS = (
    "id",
    "agent",
    "kind",
    "est",
    "target",
    "box (probable)",
    "pos",
    "ETA",
    "latest",
)
_QUEUE_MIN_WIDTHS = (4, 5, 9, 4, 8, 14, 3, 13)
_CEIL_EPS = 1e-9


@dataclass
class SlotView:
    """State and info of one slot on a box."""

    n: int
    busy: bool
    info: dict[str, str]


@dataclass
class Snapshot:
    """Consistent view of the boxes, queue state, active jobs, and plan."""

    now: float
    boxes: dict[str, BoxConfig]
    qconf: QueueConfig
    state: QueueState
    running: list[RunningJob]
    plan: Plan
    slots: dict[str, list[SlotView]]
    light: dict[str, int]
    copies: dict[str, int] = field(default_factory=dict)


def _opt_iso(value: float | None) -> str | None:
    if value is None:
        return None
    return iso(value)


def _hhmm_ceil(value: float) -> str:
    """Format epoch seconds as local HH:MM and round partial minutes up."""
    rounded = math.ceil((value - _CEIL_EPS) / 60.0) * 60.0
    return hhmm(rounded)


def _rel_duration(eta: float, now: float) -> str:
    """Format the queue time left until eta."""
    rem_s = max(0.0, eta - now)
    if rem_s < 60.0:
        return format_duration(rem_s)
    rounded_s = round(rem_s / 60.0) * 60
    return format_duration(rounded_s)


def _overrun_seconds(job: RunningJob, now: float) -> int:
    """Return whole seconds past the estimate of job, or 0 if not past."""
    return max(0, int(now - (job.start + job.est_s)))


def _overrun_text(job: RunningJob, now: float) -> str:
    """Return compact text for the time past the estimate of job."""
    over_s = _overrun_seconds(job, now)
    if over_s == 0:
        return "0m"
    return format_duration(over_s)


def take_snapshot(conf_dir: Path, state_dir: Path, clock: Clock) -> Snapshot:
    """Take a consistent queue snapshot under the exclusive queue lock."""
    conf_path = Path(conf_dir)
    state_path = Path(state_dir)
    store = QueueStore(state_path)

    with store.locked(exclusive=True):
        now = clock.now()
        real_now = time.time()
        boxes = config.load_boxes(conf_path)
        qconf = config.load_queue_config(conf_path)
        state = store.load()

        cleanup.cleanup(state, boxes, state_path, now, real_now, qconf)
        running = cleanup.collect_running(state, boxes, state_path, now, qconf)
        plan = schedule.full_plan(now, boxes, running, state.waiting(), qconf)

        for rid, box_name in plan.freeze.items():
            frozen_req = state.find(rid)
            if frozen_req is not None:
                frozen_req.frozen = True
                frozen_req.reserved_box = box_name

        store.save(state)

        slots: dict[str, list[SlotView]] = {}
        light: dict[str, int] = {}
        copies: dict[str, int] = {}
        for box_name, cfg in boxes.items():
            bdir = cleanup.box_dir(state_path, box_name)
            box_slots: list[SlotView] = []
            for num in cleanup.slot_numbers(bdir, cfg.slots):
                busy = liveness.slot_busy(bdir, num)
                info = liveness.read_slot_info(bdir, num) if busy else {}
                box_slots.append(SlotView(n=num, busy=busy, info=info))
            slots[box_name] = box_slots
            light[box_name] = sum(
                1
                for idx in range(1, cfg.light_max + 1)
                if liveness.lock_busy(bdir / f"light.lock.{idx}")
            )
            copies[box_name] = sum(
                1
                for idx in range(1, qconf.copy_max + 1)
                if liveness.lock_busy(bdir / f"copy.lock.{idx}")
            )

    return Snapshot(
        now=now,
        boxes=boxes,
        qconf=qconf,
        state=state,
        running=running,
        plan=plan,
        slots=slots,
        light=light,
        copies=copies,
    )


def drain_state(s: Snapshot, box_name: str) -> tuple[int, int, int, bool | None]:
    """Return (jobs_running, light_running, copies_running, drained) for box_name."""
    jobs_running = sum(1 for job in s.running if job.box == box_name)
    light_running = s.light.get(box_name, 0)
    copies_running = s.copies.get(box_name, 0)
    box = s.boxes.get(box_name)
    if box is not None and box.mode == "drain":
        drained: bool | None = (
            jobs_running == 0 and light_running == 0 and copies_running == 0
        )
    else:
        drained = None
    return jobs_running, light_running, copies_running, drained


def entry_json(
    s: Snapshot,
    req: Request | None,
    entry: PlanEntry,
    target: Target,
    kind: str,
    est_s: int,
    hard_s: int,
) -> dict[str, Any]:
    """Build the JSON dict for one queued or what-if plan entry."""
    return {
        "id": None if req is None else req.id,
        "position": entry.position,
        "agent": None if req is None else req.agent,
        "label": None if req is None else req.label,
        "kind": kind,
        "est_s": est_s,
        "hard_s": hard_s,
        "target": target.to_json(),
        "pinned": target.pinned(),
        "probable_box": entry.box,
        "position_on_box": entry.position_on_box,
        "eta": _opt_iso(entry.eta),
        "eta_latest": _opt_iso(entry.eta_latest),
        "eta_end": _opt_iso(entry.eta_end),
        "eta_known": entry.eta is not None,
        "approximate": entry.approximate,
        "blocked_reason": entry.reason,
        "poll_after_s": schedule.poll_after(entry.eta, s.now),
        "submitted": None if req is None else iso(req.submitted),
        "wait_until": None if req is None else _opt_iso(req.wait_until),
    }


def queue_json(s: Snapshot) -> dict[str, Any]:
    """Build the full D5.4 JSON object for a snapshot."""
    boxes_out: list[dict[str, Any]] = []
    for box_name, box in s.boxes.items():
        box_running = [job for job in s.running if job.box == box_name]
        if box_name in s.slots:
            busy_slots = sum(1 for sv in s.slots[box_name] if sv.busy)
        else:
            busy_slots = sum(job.slots for job in box_running)
        slots_free = max(0, box.slots - busy_slots)

        running_out: list[dict[str, Any]] = []
        for job in box_running:
            pend = schedule.planned_end(job, s.now, s.qconf)
            running_out.append(
                {
                    "id": job.id,
                    "agent": job.agent,
                    "kind": job.kind,
                    "label": job.label,
                    "slots": job.slots,
                    "started": iso(job.start),
                    "est_s": job.est_s,
                    "hard_s": job.hard_s,
                    "planned_end": iso(pend),
                    "overrun_s": _overrun_seconds(job, s.now),
                    "foreign": job.foreign,
                    "approximate": job.approximate,
                }
            )

        jobs_running, light_running, copies_running, drained = drain_state(
            s, box_name
        )
        boxes_out.append(
            {
                "name": box.name,
                "class": box.cls,
                "tags": list(box.tags),
                "mode": box.mode,
                "mode_until": _opt_iso(box.mode_until),
                "mode_note": box.mode_note,
                "slots": box.slots,
                "slots_free": slots_free,
                "perf_epoch": box.perf_epoch,
                "jobs_running": jobs_running,
                "light_running": light_running,
                "copies_running": copies_running,
                "drained": drained,
                "running": running_out,
            }
        )

    waiting_by_id = {req.id: req for req in s.state.waiting()}
    queue_out: list[dict[str, Any]] = []
    for req_id in s.plan.order:
        req = waiting_by_id.get(req_id)
        entry = s.plan.entries.get(req_id)
        if req is None or entry is None:
            continue
        queue_out.append(
            entry_json(
                s,
                req,
                entry,
                req.target,
                req.kind,
                req.est_s,
                req.hard_s,
            )
        )

    return {
        "version": 1,
        "now": iso(s.now),
        "boxes": boxes_out,
        "queue": queue_out,
    }


def _format_box_header(box: BoxConfig, now: float) -> str:
    """Format the first status line for one box."""
    parts = [
        f"{box.name}: mode={box.mode}",
        f"slots={box.slots}",
        f"class={box.cls}",
    ]
    if box.tags:
        parts.append(f"tags={','.join(box.tags)}")
    if box.perf_epoch:
        parts.append(f"epoch={box.perf_epoch}")
    if box.mode_until is not None:
        parts.append(f"until={hhmm(box.mode_until)}")
    if box.mode_note:
        parts.append(f"note='{box.mode_note}'")
    if box.mode_until is not None and box.mode_until <= now:
        parts.append("(owner time passed)")
    return " ".join(parts)


def _format_slot_range(nums: list[int]) -> str:
    """Format one or more slot numbers as 'slot N' or 'slots A-B'."""
    ordered = sorted(nums)
    if len(ordered) == 1:
        return f"slot {ordered[0]}"
    if ordered == list(range(ordered[0], ordered[-1] + 1)):
        return f"slots {ordered[0]}-{ordered[-1]}"
    return f"slots {','.join(str(n) for n in ordered)}"


def _merge_infos(views: list[SlotView]) -> dict[str, str]:
    merged: dict[str, str] = {}
    for view in views:
        for key, val in view.info.items():
            if key not in merged or (not merged[key] and val):
                merged[key] = val
    return merged


def _match_box_slots(
    slot_views: list[SlotView],
    box_jobs: list[RunningJob],
) -> list[tuple[list[int], RunningJob | None, dict[str, str], bool]]:
    """Pair slot views of a box with active jobs and return ordered slot rows."""
    rows: list[tuple[list[int], RunningJob | None, dict[str, str], bool]] = []
    used_job_idx: set[int] = set()
    id_groups: dict[int, list[SlotView]] = {}
    unmatched_busy: list[SlotView] = []

    jobs_by_id: dict[str, int] = {}
    for idx, job in enumerate(box_jobs):
        if job.id is not None and job.id not in jobs_by_id:
            jobs_by_id[job.id] = idx

    for sv in sorted(slot_views, key=lambda item: item.n):
        if not sv.busy:
            rows.append(([sv.n], None, {}, False))
            continue
        info_id = sv.info.get("id", "").strip()
        if info_id and info_id in jobs_by_id:
            jidx = jobs_by_id[info_id]
            used_job_idx.add(jidx)
            id_groups.setdefault(jidx, []).append(sv)
        else:
            unmatched_busy.append(sv)

    for jidx, views in id_groups.items():
        nums = [sv.n for sv in views]
        rows.append((nums, box_jobs[jidx], _merge_infos(views), True))

    rem_jobs = [
        (idx, job)
        for idx, job in enumerate(box_jobs)
        if idx not in used_job_idx
    ]

    if unmatched_busy:
        pid_groups: dict[str, list[SlotView]] = {}
        ordered_groups: list[list[SlotView]] = []
        has_pid_info = False

        for sv in unmatched_busy:
            pid_key = sv.info.get("pid", "").strip()
            if pid_key:
                has_pid_info = True
                group = pid_groups.get(pid_key)
                if group is None:
                    group = []
                    pid_groups[pid_key] = group
                    ordered_groups.append(group)
                group.append(sv)
            else:
                ordered_groups.append([sv])

        if (
            not has_pid_info
            and len(rem_jobs) == 1
            and rem_jobs[0][1].slots == len(unmatched_busy)
        ):
            _idx, job = rem_jobs.pop(0)
            nums = [sv.n for sv in unmatched_busy]
            rows.append((nums, job, _merge_infos(unmatched_busy), True))
        else:
            for group in ordered_groups:
                job_match: RunningJob | None = None
                if rem_jobs:
                    # Prefer a foreign job with the same slot count.
                    pick: int | None = None
                    for pos, (_jidx, cand) in enumerate(rem_jobs):
                        if cand.foreign and cand.slots == len(group):
                            pick = pos
                            break
                    if pick is None:
                        for pos, (_jidx, cand) in enumerate(rem_jobs):
                            if cand.slots == len(group):
                                pick = pos
                                break
                    if pick is None:
                        pick = 0
                    _jidx, job_match = rem_jobs.pop(pick)
                nums = [sv.n for sv in group]
                rows.append((nums, job_match, _merge_infos(group), True))

    rows.sort(key=lambda item: min(item[0]))
    return rows


def _format_job_status_line(
    nums: list[int],
    job: RunningJob | None,
    info: dict[str, str],
    now: float,
    qconf: QueueConfig,
) -> str:
    """Format one busy slot or slot-range line for status_text."""
    prefix = f"  {_format_slot_range(nums)}:"
    if job is None:
        return f"{prefix} busy"

    pend = schedule.planned_end(job, now, qconf)
    tilde = "~" if job.approximate else ""
    est_end = job.start + job.est_s
    if now >= est_end:
        over = _overrun_text(job, now)
        end_part = f"(over estimate by {over}; ends {tilde}{hhmm(pend)})"
    else:
        end_part = f"(ends {tilde}{hhmm(pend)})"

    parts: list[str] = []
    if job.id is None:
        parts.append("legacy job")
        pid_text = info.get("pid", "").strip()
        if pid_text:
            parts.append(f"pid={pid_text}")
        parts.append(job.kind)
        if job.label:
            parts.append(f"label='{job.label}'")
        parts.append(f"since {hhmm(job.start)}")
        if not job.approximate:
            parts.append(f"est {format_duration(job.est_s)}")
        parts.append(end_part)
    else:
        parts.append(job.id)
        if job.agent:
            parts.append(f"agent={job.agent}")
        parts.append(job.kind)
        if job.label:
            parts.append(f"label='{job.label}'")
        parts.append(f"since {hhmm(job.start)}")
        if not job.approximate:
            parts.append(f"est {format_duration(job.est_s)}")
        parts.append(end_part)

    return f"{prefix} {' '.join(parts)}"


def _format_status_eta(entry: PlanEntry, show_reason_with_eta: bool = False) -> str:
    """Format the ETA text for a queued request in status_text."""
    if entry.eta is None:
        if entry.reason:
            return f"ETA unknown ({entry.reason})"
        return "ETA unknown"
    tilde = "~" if entry.approximate else ""
    base = f"ETA {tilde}{hhmm(entry.eta)}"
    if show_reason_with_eta and entry.reason:
        return f"{base} ({entry.reason})"
    return base


def status_text(s: Snapshot, only: list[str] | None = None) -> str:
    """Format the D5.2 human status view for all boxes or selected boxes."""
    if only is None:
        box_names = list(s.boxes.keys())
    else:
        box_names = [name for name in only if name in s.boxes]
    selected_set = set(box_names)

    waiting_by_id = {req.id: req for req in s.state.waiting()}
    per_box_queue: dict[str, list[tuple[Request, PlanEntry]]] = {
        name: [] for name in box_names
    }
    unplaced: list[tuple[Request, PlanEntry]] = []

    for req_id in s.plan.order:
        req = waiting_by_id.get(req_id)
        entry = s.plan.entries.get(req_id)
        if req is None or entry is None:
            continue
        if entry.box is not None:
            if entry.box in per_box_queue:
                per_box_queue[entry.box].append((req, entry))
        else:
            if only is None:
                unplaced.append((req, entry))
            else:
                cands = config.candidates(req.target, s.boxes)
                if any(cand in selected_set for cand in cands):
                    unplaced.append((req, entry))

    lines: list[str] = []
    for box_name in box_names:
        box = s.boxes[box_name]
        lines.append(_format_box_header(box, s.now))
        jobs_running, light_running, copies_running, drained = drain_state(
            s, box_name
        )
        if drained is True:
            lines.append(
                "  drain: drained (idle); no job runs; the maintenance can start"
            )
        elif drained is False:
            lines.append(
                f"  drain: not drained (jobs {jobs_running}, "
                f"light {light_running}, copies {copies_running}); "
                "new jobs are refused"
            )

        if box_name in s.slots:
            slot_views = s.slots[box_name]
        else:
            slot_views = [
                SlotView(n=num, busy=False, info={})
                for num in range(1, box.slots + 1)
            ]
        box_jobs = [job for job in s.running if job.box == box_name]
        matched = _match_box_slots(slot_views, box_jobs)

        any_busy = False
        for nums, job, info, busy in matched:
            if not busy:
                lines.append(f"  {_format_slot_range(nums)}: free")
            else:
                any_busy = True
                lines.append(
                    _format_job_status_line(nums, job, info, s.now, s.qconf)
                )

        box_queue = sorted(
            per_box_queue[box_name],
            key=lambda pair: pair[1].position_on_box,
        )
        if not any_busy and not box_queue:
            lines.append("  no job runs")

        if not box_queue:
            lines.append("  queue: (empty)")
        else:
            qrows: list[tuple[str, str]] = []
            for req, entry in box_queue:
                tgt = "(pinned)" if req.target.pinned() else f"({req.target.text()})"
                left = (
                    f"{entry.position_on_box}) {req.id} {req.agent} "
                    f"{req.kind} {format_duration(req.est_s)} {tgt}"
                )
                right = _format_status_eta(entry)
                qrows.append((left, right))
            width = max(len(left) for left, _right in qrows)
            for idx, (left, right) in enumerate(qrows):
                lead = "  queue: " if idx == 0 else "         "
                lines.append(f"{lead}{left:<{width}}  {right}")

    if unplaced:
        lines.append("unplaced:")
        urows: list[tuple[str, str]] = []
        for req, entry in unplaced:
            tgt = f"({req.target.text()})"
            left = (
                f"{req.id} {req.agent} {req.kind} "
                f"{format_duration(req.est_s)} {tgt}"
            )
            right = _format_status_eta(entry, show_reason_with_eta=True)
            urows.append((left, right))
        width = max(len(left) for left, _right in urows)
        for left, right in urows:
            lines.append(f"  {left:<{width}}  {right}")

    return "\n".join(lines)


def _format_queue_eta_cell(entry: PlanEntry, now: float) -> str:
    """Format the ETA column cell for one row of queue_text."""
    if entry.eta is None:
        if entry.reason:
            return f"unknown ({entry.reason})"
        return "unknown"
    tilde = "~" if entry.approximate else ""
    rel = _rel_duration(entry.eta, now)
    if entry.reason:
        return f"{tilde}{hhmm(entry.eta)} ({rel}; {entry.reason})"
    return f"{tilde}{hhmm(entry.eta)} ({rel})"


def _format_running_queue_line(
    job: RunningJob, now: float, qconf: QueueConfig
) -> str:
    """Format one active job line under the 'running:' section of queue_text."""
    pend = schedule.planned_end(job, now, qconf)
    tilde = "~" if job.approximate else ""
    est_end = job.start + job.est_s

    parts: list[str] = []
    if job.id is None:
        parts.append("legacy job")
    else:
        parts.append(job.id)
        if job.agent:
            parts.append(job.agent)
    parts.append(job.kind)
    parts.append(job.box)
    parts.append(f"since {hhmm(job.start)}")
    if not job.approximate:
        parts.append(f"est {format_duration(job.est_s)}")
    if now >= est_end:
        over = _overrun_text(job, now)
        parts.append(f"ends {tilde}{hhmm(pend)} (over estimate by {over})")
    else:
        parts.append(f"ends {tilde}{hhmm(pend)}")
    return f"  {' '.join(parts)}"


def queue_text(s: Snapshot) -> str:
    """Format the queue table and active job list for a snapshot."""
    waiting_by_id = {req.id: req for req in s.state.waiting()}
    rows: list[tuple[str, ...]] = []

    for req_id in s.plan.order:
        req = waiting_by_id.get(req_id)
        entry = s.plan.entries.get(req_id)
        if req is None or entry is None:
            continue
        box_cell = "-" if entry.box is None else entry.box
        eta_cell = _format_queue_eta_cell(entry, s.now)
        latest_cell = (
            "-" if entry.eta_latest is None else _hhmm_ceil(entry.eta_latest)
        )
        rows.append(
            (
                req.id,
                req.agent,
                req.kind,
                format_duration(req.est_s),
                req.target.text(),
                box_cell,
                str(entry.position),
                eta_cell,
                latest_cell,
            )
        )

    lines: list[str] = []
    if not rows:
        lines.append("queue: (empty)")
    else:
        all_rows = [_QUEUE_HEADERS, *rows]
        widths = [
            max(_QUEUE_MIN_WIDTHS[col], *(len(row[col]) for row in all_rows))
            for col in range(len(_QUEUE_MIN_WIDTHS))
        ]
        for row in all_rows:
            padded = [f"{row[col]:<{widths[col]}}" for col in range(len(widths))]
            padded.append(row[-1])
            lines.append("  ".join(padded))

    if not s.running:
        lines.append("running: (none)")
    else:
        lines.append("running:")
        for job in s.running:
            lines.append(_format_running_queue_line(job, s.now, s.qconf))

    return "\n".join(lines)
