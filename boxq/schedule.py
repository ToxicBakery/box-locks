"""Queue order, time helpers, and placement for the scheduler."""

from __future__ import annotations

import math

from boxq.config import BoxConfig, QueueConfig, candidates as target_candidates
from boxq.duration import format_duration
from boxq.model import Plan, PlanEntry, Request, RunningJob

Interval = tuple[float, float, int]
_NOW_EPS = 1e-6


def _order_key(req: Request) -> tuple[int, int, int, int, int]:
    return (-req.priority, req.sub, 0 if req.frozen else 1, req.round, req.seq)


def queue_order(waiting: list[Request]) -> list[Request]:
    """Return a new list of queued requests in scheduler order."""
    return sorted(waiting, key=_order_key)


def max_used(timeline: list[Interval], t0: float, t1: float) -> int:
    """Return the largest slot sum that covers a point in [t0, t1)."""
    points: set[float] = {t0}
    if t1 > t0:
        for start, _end, _used in timeline:
            if t0 < start < t1:
                points.add(start)

    peak = 0
    for point in points:
        used = sum(
            slots for start, end, slots in timeline if start <= point < end
        )
        if used > peak:
            peak = used
    return peak


def earliest_fit(
    timeline: list[Interval],
    t0: float,
    length: float,
    need: int,
    slots: int,
) -> float | None:
    """Return the first time >= t0 with need free slots for length seconds."""
    if need > slots:
        return None
    candidates = sorted(
        {t0, *(end for _start, end, _used in timeline if end >= t0)}
    )
    for t in candidates:
        if max_used(timeline, t, t + length) + need <= slots:
            return float(t)
    return None


def latest_end(job: RunningJob, qconf: QueueConfig) -> float:
    """Return the latest possible end time of an active job."""
    return float(job.start + job.hard_s + qconf.stop_margin)


def planned_end(job: RunningJob, now: float, qconf: QueueConfig) -> float:
    """Return the planned end time of an active job at now."""
    end = float(job.start + job.est_s)
    if now < end:
        return end
    step = max(qconf.overrun_step * job.est_s, qconf.overrun_min)
    k = math.floor((now - end) / step) + 1
    return min(latest_end(job, qconf), end + k * step)


def poll_after(eta: float | None, now: float) -> int:
    """Return the poll interval in seconds for eta at now."""
    if eta is None:
        return 600
    remaining = eta - now
    if remaining <= 120:
        return 30
    return int(max(30.0, min(900.0, remaining / 4.0)))


def _is_now(t: float, now: float) -> bool:
    return t <= now + _NOW_EPS


def _open_at(box: BoxConfig, now: float) -> float | None:
    if box.mode in ("shared", "exclusive-only"):
        return now
    if box.mode == "drain":
        return None
    if box.mode_until is not None and box.mode_until > now:
        return float(box.mode_until)
    return None


def _has_interval(timeline: list[Interval], t0: float, t1: float) -> bool:
    return any(
        slots > 0 and start < t1 and end > t0
        for start, end, slots in timeline
    )


def _fit_time(
    timeline: list[Interval],
    t0: float,
    length: float,
    need: int,
    slots: int,
    settle_s: int,
) -> float | None:
    t = earliest_fit(timeline, t0, length, need, slots)
    if t is None or settle_s <= 0:
        return t

    candidates: set[float] = {t}
    for _start, end, _used in timeline:
        if end >= t:
            candidates.add(end)
        shifted = end + settle_s
        if shifted >= t:
            candidates.add(shifted)

    for cand in sorted(candidates):
        if _has_interval(timeline, cand - settle_s, cand):
            continue
        if max_used(timeline, cand, cand + length) + need <= slots:
            return float(cand)
    return None


def _box_skip_reason(
    box: BoxConfig,
    req: Request,
    open_at: float | None,
    now: float,
) -> str | None:
    if box.mode == "drain":
        return f"{box.name} is draining (no new jobs)"
    if box.mode == "exclusive-only" and req.kind == "shared":
        return f"{box.name} takes only exclusive jobs"
    if open_at is None:
        if box.mode_until is not None and box.mode_until <= now:
            return f"{box.name}: owner time passed (mode {box.mode})"
        if box.mode == "hold":
            return f"{box.name} is held by the owner"
        return f"{box.name} is off"
    limit = box.max_est(req.kind)
    if req.est_s > limit:
        est_text = format_duration(req.est_s)
        limit_text = format_duration(limit)
        return (
            f"est {est_text} is above max_est_{req.kind} "
            f"{limit_text} on {box.name}"
        )
    return None


def _need_slots(req: Request, box: BoxConfig) -> int:
    return 1 if req.kind == "shared" else box.slots


def _add_reservation(
    timeline: list[Interval],
    now: float,
    t: float,
    req: Request,
    box: BoxConfig,
    length: float | None = None,
) -> list[Interval]:
    added: list[Interval] = []
    if req.settle_s > 0 and not _is_now(t, now):
        settle_start = max(now, t - req.settle_s)
        if settle_start < t:
            added.append((settle_start, t, box.slots))
    span = float(req.est_s) if length is None else length
    added.append((t, t + span, _need_slots(req, box)))
    timeline.extend(added)
    return added


def _remove_intervals(
    timeline: list[Interval],
    intervals: list[Interval],
) -> None:
    for item in intervals:
        timeline.remove(item)


def plan(
    now: float,
    boxes: dict[str, BoxConfig],
    running: list[RunningJob],
    waiting: list[Request],
    qconf: QueueConfig,
) -> Plan:
    """Calculate a pure placement plan for all queued requests at now."""
    timelines: dict[str, list[Interval]] = {name: [] for name in boxes}
    box_approx: dict[str, bool] = {name: False for name in boxes}
    open_times: dict[str, float | None] = {
        name: _open_at(cfg, now) for name, cfg in boxes.items()
    }

    agent_box_slots: dict[tuple[str, str], int] = {}
    agent_box_ends: dict[tuple[str, str], list[float]] = {}
    for job in running:
        if job.box in timelines:
            end = max(planned_end(job, now, qconf), now + 60.0)
            timelines[job.box].append((float(job.start), end, job.slots))
            if job.approximate:
                box_approx[job.box] = True
        if job.kind == "shared" and not job.foreign and job.agent is not None:
            pair = (job.agent, job.box)
            agent_box_slots[pair] = agent_box_slots.get(pair, 0) + job.slots
            agent_box_ends.setdefault(pair, []).append(
                planned_end(job, now, qconf)
            )

    ordered = queue_order(waiting)
    order_ids = [req.id for req in ordered]
    reservations: dict[str, int] = {name: 0 for name in boxes}
    entries: dict[str, PlanEntry] = {}
    freeze: dict[str, str] = {}
    placed_intervals: dict[str, list[Interval]] = {}
    sticky_items: list[tuple[Request, list[str]]] = []
    freeze_open = True

    for req in ordered:
        cands = target_candidates(req.target, boxes)
        if not cands:
            entries[req.id] = PlanEntry(
                id=req.id,
                box=None,
                eta=None,
                reason="no box matches the target",
            )
            continue

        # The sticky box rule applies only while the reserved box can take
        # the request. When the owner closes it, the request is placed again.
        sticky_box = req.reserved_box
        if sticky_box is not None and (
            sticky_box not in cands
            or _box_skip_reason(
                boxes[sticky_box], req, open_times[sticky_box], now
            )
            is not None
        ):
            sticky_box = None

        reasons: list[str] = []
        limit_blocked: list[tuple[str, int]] = []
        best: tuple[tuple[float, int, int, str], str, float] | None = None
        for name in cands:
            box = boxes[name]
            skip_reason = _box_skip_reason(box, req, open_times[name], now)
            if skip_reason is not None:
                reasons.append(skip_reason)
                continue
            if sticky_box is not None and name != sticky_box:
                reasons.append(
                    f"{name} cannot start now (reserved on {sticky_box})"
                )
                continue
            in_use = agent_box_slots.get((req.agent, name), 0)
            if (
                req.kind == "shared"
                and not req.limit_free
                and in_use >= box.effective_max_slots(qconf)
            ):
                limit_blocked.append((name, in_use))
                reasons.append(f"agent limit: {in_use} slots in use")
                continue
            open_at = open_times[name]
            assert open_at is not None
            t = _fit_time(
                timelines[name],
                max(now, open_at),
                float(req.hard_s),
                _need_slots(req, box),
                box.slots,
                req.settle_s,
            )
            if t is None:
                reasons.append(f"{name} has no free slots")
                continue
            key = (
                t,
                0 if name == req.prefer else 1,
                reservations[name],
                name,
            )
            if best is None or key < best[0]:
                best = (key, name, t)

        if best is not None:
            _key, chosen, eta = best
            added = _add_reservation(
                timelines[chosen], now, eta, req, boxes[chosen]
            )
            placed_intervals[req.id] = added
            reservations[chosen] += 1
            approx = box_approx[chosen] and not _is_now(eta, now)
            entries[req.id] = PlanEntry(
                id=req.id,
                box=chosen,
                eta=eta,
                eta_end=eta + req.est_s,
                approximate=approx,
            )
            if req.kind == "shared" and _is_now(eta, now):
                pair = (req.agent, chosen)
                agent_box_slots[pair] = agent_box_slots.get(pair, 0) + 1
                agent_box_ends.setdefault(pair, []).append(eta + req.est_s)
            near = eta - now <= qconf.freeze_window + _NOW_EPS
            if not req.frozen and near and freeze_open:
                freeze[req.id] = chosen
            if not (req.frozen or (near and freeze_open)):
                # A request may freeze only when each placed request before
                # it in the queue order is frozen. Frozen requests sort
                # first, so a frozen backfill job must not pass an earlier
                # request that is not frozen.
                freeze_open = False
        elif limit_blocked and len(limit_blocked) == len(reasons):
            ends: list[float] = []
            for bname, _used in limit_blocked:
                ends.extend(agent_box_ends.get((req.agent, bname), ()))
            eta = min(ends) if ends else None
            shown_used = limit_blocked[0][1]
            entries[req.id] = PlanEntry(
                id=req.id,
                box=None,
                eta=eta,
                approximate=True,
                reason=f"agent limit: {shown_used} slots in use",
            )
        else:
            entries[req.id] = PlanEntry(
                id=req.id,
                box=None,
                eta=None,
                reason="; ".join(reasons),
            )

        if sticky_box is not None:
            sticky_items.append((req, cands))

    # Move a frozen request to a different box only when it starts now.
    # This keeps all reservations from the first pass intact.
    for req, cands in sticky_items:
        entry = entries[req.id]
        if entry.box is not None and entry.eta is not None and _is_now(entry.eta, now):
            continue

        best_now: tuple[tuple[float, int, int, str], str, float] | None = None
        for name in cands:
            if name == req.reserved_box:
                continue
            box = boxes[name]
            if _box_skip_reason(box, req, open_times[name], now) is not None:
                continue
            if (
                req.kind == "shared"
                and not req.limit_free
                and agent_box_slots.get((req.agent, name), 0)
                >= box.effective_max_slots(qconf)
            ):
                continue
            open_at = open_times[name]
            assert open_at is not None
            t = _fit_time(
                timelines[name],
                max(now, open_at),
                float(req.hard_s),
                _need_slots(req, box),
                box.slots,
                req.settle_s,
            )
            if t is None or not _is_now(t, now):
                continue
            key = (
                t,
                0 if name == req.prefer else 1,
                reservations[name],
                name,
            )
            if best_now is None or key < best_now[0]:
                best_now = (key, name, t)

        if best_now is None:
            continue

        _key, chosen, eta = best_now
        if entry.box is not None:
            _remove_intervals(timelines[entry.box], placed_intervals[req.id])
            reservations[entry.box] -= 1
        added = _add_reservation(
            timelines[chosen], now, eta, req, boxes[chosen]
        )
        placed_intervals[req.id] = added
        reservations[chosen] += 1
        entries[req.id] = PlanEntry(
            id=req.id,
            box=chosen,
            eta=eta,
            eta_end=eta + req.est_s,
            approximate=False,
        )
        if req.kind == "shared":
            pair = (req.agent, chosen)
            agent_box_slots[pair] = agent_box_slots.get(pair, 0) + 1
            agent_box_ends.setdefault(pair, []).append(eta + req.est_s)
        if not req.frozen and eta - now <= qconf.freeze_window + _NOW_EPS:
            freeze[req.id] = chosen

    box_pos: dict[str, int] = {}
    for pos, req_id in enumerate(order_ids, start=1):
        entry = entries[req_id]
        entry.position = pos
        if entry.box is not None:
            rank = box_pos.get(entry.box, 0) + 1
            box_pos[entry.box] = rank
            entry.position_on_box = rank

    return Plan(entries=entries, order=order_ids, freeze=freeze)


def starts_now(p: Plan, rid: str, now: float) -> bool:
    """Return True when the plan starts rid at now."""
    entry = p.entries.get(rid)
    if entry is None or entry.box is None or entry.eta is None:
        return False
    return _is_now(entry.eta, now)


def plan_latest(
    now: float,
    boxes: dict[str, BoxConfig],
    running: list[RunningJob],
    waiting: list[Request],
    qconf: QueueConfig,
    main: Plan,
) -> dict[str, float | None]:
    """Return the latest start time for each queued request, with no backfill."""
    timelines: dict[str, list[Interval]] = {name: [] for name in boxes}
    open_times: dict[str, float | None] = {
        name: _open_at(cfg, now) for name, cfg in boxes.items()
    }
    for job in running:
        if job.box in timelines:
            end = max(latest_end(job, qconf), now + 60.0)
            timelines[job.box].append((float(job.start), end, job.slots))

    req_by_id = {req.id: req for req in waiting}
    prev_start: dict[str, float] = {}
    result: dict[str, float | None] = {}

    for req_id in main.order:
        entry = main.entries.get(req_id)
        req = req_by_id.get(req_id)
        if entry is None or entry.box is None or req is None:
            result[req_id] = None
            continue
        box_name = entry.box
        box = boxes.get(box_name)
        open_at = open_times.get(box_name)
        if box is None or open_at is None:
            result[req_id] = None
            continue

        t0 = max(now, open_at)
        if box_name in prev_start:
            t0 = max(t0, prev_start[box_name])

        t = _fit_time(
            timelines[box_name],
            t0,
            float(req.hard_s),
            _need_slots(req, box),
            box.slots,
            req.settle_s,
        )
        if t is None:
            result[req_id] = None
            continue

        _add_reservation(
            timelines[box_name],
            now,
            t,
            req,
            box,
            length=float(req.hard_s),
        )
        prev_start[box_name] = t
        result[req_id] = t

    return result


def full_plan(
    now: float,
    boxes: dict[str, BoxConfig],
    running: list[RunningJob],
    waiting: list[Request],
    qconf: QueueConfig,
) -> Plan:
    """Return the placement plan with eta_latest set on each entry."""
    main = plan(now, boxes, running, waiting, qconf)
    latest = plan_latest(now, boxes, running, waiting, qconf, main)
    for req_id, entry in main.entries.items():
        entry.eta_latest = latest.get(req_id)
    return main
