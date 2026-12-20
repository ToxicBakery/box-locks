"""Request validation, queue submit, wait loop, job run, and finish logic for box-run."""

from __future__ import annotations

from collections.abc import Sequence
import copy
from dataclasses import dataclass
from datetime import datetime
import os
from pathlib import Path
import re
import shlex
import subprocess
import sys
import threading
import time
from typing import TYPE_CHECKING, TextIO

from boxq import cleanup, config, copy as box_copy, liveness, remote, schedule
from boxq.clock import Clock, hhmm, hhmmss, iso
from boxq.config import BoxConfig, QueueConfig
from boxq.duration import format_duration, parse_duration
from boxq.errors import (
    BoxError,
    EX_CANCELLED,
    EX_HARDLIMIT,
    EX_REFUSED,
    EX_USAGE,
)
from boxq.history import History
from boxq.model import Plan, PlanEntry, QueueState, Request, Target, Tombstone
from boxq.store import QueueStore

if TYPE_CHECKING:
    from boxq.cli import RunArgs

_DETACHED_WORD_RE = re.compile(r"\b(nohup|setsid|disown)\b")
_TIMEOUT_ARG_OPTS = frozenset({"-k", "-s", "--kill-after", "--signal"})
_TIMEOUT_FLAG_OPTS = frozenset({"--preserve-status", "--foreground", "-v", "--verbose"})
_MIN_EST_S = 60
_LOCAL_GUARD_DELAY_S = 90.0
_STOP_TERM_DELAY_S = 35.0
_STOP_KILL_DELAY_S = 10.0
_RUN_POLL_S = 0.05


@dataclass
class Validated:
    """Validated parameters for a queued box-run request."""

    target: Target
    kind: str
    est_s: int
    hard_s: int
    wait_s: int | None
    settle_s: int
    warnings: list[str]


def timeout_est(cmd: str) -> int | None:
    """Return the duration in seconds of an initial timeout command, or None."""
    try:
        words = shlex.split(cmd)
    except ValueError:
        return None
    if not words or words[0] != "timeout":
        return None

    i = 1
    while i < len(words):
        word = words[i]
        if word in _TIMEOUT_ARG_OPTS:
            i += 2
            continue
        if word.startswith("--kill-after=") or word.startswith("--signal="):
            i += 1
            continue
        if word in _TIMEOUT_FLAG_OPTS:
            i += 1
            continue
        if word == "--":
            i += 1
            break
        if (word.startswith("-k") or word.startswith("-s")) and len(word) > 2:
            i += 1
            continue
        if word.startswith("-"):
            return None
        break

    if i >= len(words):
        return None

    try:
        return parse_duration(words[i], "s")
    except ValueError:
        return None


def check_detached(cmd: str) -> None:
    """Refuse commands that try to detach a remote job from the session."""
    if _DETACHED_WORD_RE.search(cmd):
        raise BoxError(
            EX_USAGE,
            "detached remote jobs are not permitted (nohup, setsid, disown); "
            "keep the job in the session",
        )
    stripped = cmd.rstrip()
    if stripped.endswith("&") and not stripped.endswith("&&"):
        raise BoxError(
            EX_USAGE,
            "a trailing '&' detaches the remote job; keep the job in the session",
        )


def validate(
    args: RunArgs,
    boxes: dict[str, BoxConfig],
    qconf: QueueConfig,
) -> Validated:
    """Validate box-run arguments for a shared or exclusive request."""
    if args.kind not in ("shared", "exclusive"):
        raise BoxError(EX_USAGE, f"invalid queue request kind '{args.kind}'")

    target = config.resolve_target(args.positional, args.any_list, args.tags, boxes)
    if args.prefer is not None:
        config.resolve_box(args.prefer, boxes)

    warnings: list[str] = []
    t_est = timeout_est(args.cmd)

    if args.est_text is not None:
        try:
            parsed_est = parse_duration(args.est_text, "m")
        except ValueError as err:
            raise BoxError(EX_USAGE, f"bad --est value '{args.est_text}'") from err
        assert parsed_est is not None
        est_s = parsed_est
    elif t_est is not None:
        est_s = t_est
        warnings.append(
            f"--est not given; using {format_duration(est_s)} from timeout"
        )
    elif qconf.require_est == "warn":
        est_s = (
            qconf.default_est_shared
            if args.kind == "shared"
            else qconf.default_est_exclusive
        )
        warnings.append(
            f"--est not given; using the default {format_duration(est_s)}; "
            "give --est DUR (expected run time)"
        )
    else:
        raise BoxError(
            EX_USAGE,
            "--est is required (expected run time), for example --est 30m",
        )

    if est_s < _MIN_EST_S:
        raise BoxError(
            EX_USAGE,
            f"estimate {format_duration(est_s)} is too short (minimum 1m)",
        )

    cand_names = config.candidates(target, boxes)
    if not any(est_s <= boxes[name].max_est(args.kind) for name in cand_names):
        max_limit = max(boxes[name].max_est(args.kind) for name in cand_names)
        raise BoxError(
            EX_USAGE,
            f"estimate {format_duration(est_s)} is above "
            f"max_est_{args.kind} ({format_duration(max_limit)}) "
            f"for {target.text()}",
        )

    hard_s = qconf.hard_s(est_s)
    if t_est is not None and t_est > hard_s:
        warnings.append(
            f"timeout {format_duration(t_est)} is longer than the hard limit "
            f"{format_duration(hard_s)}; the queue stops the job first"
        )

    if args.wait_text is None:
        wait_s: int | None = 0
    else:
        try:
            wait_s = parse_duration(args.wait_text, "s", allow_inf=True)
        except ValueError as err:
            raise BoxError(EX_USAGE, f"bad --wait value '{args.wait_text}'") from err

    if args.settle_text is None:
        settle_s = 0
    else:
        try:
            parsed_settle = parse_duration(args.settle_text, "m")
        except ValueError as err:
            raise BoxError(
                EX_USAGE, f"bad --settle value '{args.settle_text}'"
            ) from err
        assert parsed_settle is not None
        settle_s = parsed_settle

    for spec in args.push:
        box_copy.split_spec(spec, "--push")
    for spec in args.pull:
        box_copy.split_spec(spec, "--pull")

    check_detached(args.cmd)

    return Validated(
        target=target,
        kind=args.kind,
        est_s=est_s,
        hard_s=hard_s,
        wait_s=wait_s,
        settle_s=settle_s,
        warnings=warnings,
    )


def _request_boxes(req: Request, boxes: dict[str, BoxConfig]) -> set[str]:
    """Return the box names counted against req for per-box agent quotas."""
    if req.state == "running" and req.box:
        return {req.box}
    return set(config.candidates(req.target, boxes))


def submit(
    store: QueueStore,
    boxes: dict[str, BoxConfig],
    qconf: QueueConfig,
    v: Validated,
    args: RunArgs,
    agent: str,
    clock: Clock,
    pid: int,
    pid_start: int,
    cwd: str,
    state_dir: Path,
) -> Request:
    """Add a validated request to queue.json under the exclusive lock."""
    prefer = config.resolve_box(args.prefer, boxes) if args.prefer is not None else None
    cands = config.candidates(v.target, boxes)
    cand_set = set(cands)

    with store.locked(exclusive=True):
        state = store.load()
        now = clock.now()
        real_now = time.time()
        cleanup.cleanup(state, boxes, state_dir, now, real_now, qconf)

        drain_text = config.drain_refusal(v.target, boxes)
        if drain_text is not None:
            raise BoxError(EX_CANCELLED, drain_text)

        waiting_by_box: dict[str, int] = {}
        for bname in cands:
            waiting_by_box[bname] = sum(
                1
                for req in state.waiting()
                if req.agent == agent and bname in _request_boxes(req, boxes)
            )
        if cands and all(
            waiting_by_box[bname] >= boxes[bname].effective_max_queued(qconf)
            for bname in cands
        ):
            ref = cands[0]
            limit = boxes[ref].effective_max_queued(qconf)
            raise BoxError(
                EX_REFUSED,
                f"agent {agent} has {waiting_by_box[ref]} queued requests on {ref} "
                f"(max_queued_per_agent={limit})",
            )

        if v.kind == "exclusive":
            excl_by_box: dict[str, int] = {}
            for bname in cands:
                excl_by_box[bname] = sum(
                    1
                    for req in state.requests
                    if req.agent == agent
                    and req.kind == "exclusive"
                    and req.state in ("waiting", "running")
                    and bname in _request_boxes(req, boxes)
                )
            if cands and all(
                excl_by_box[bname] >= boxes[bname].effective_max_exclusive(qconf)
                for bname in cands
            ):
                ref = cands[0]
                limit = boxes[ref].effective_max_exclusive(qconf)
                noun = "request" if excl_by_box[ref] == 1 else "requests"
                raise BoxError(
                    EX_REFUSED,
                    f"agent {agent} has {excl_by_box[ref]} exclusive {noun} on {ref} "
                    f"(max_exclusive_per_agent={limit})",
                )

        agent_round = sum(
            1
            for req in state.requests
            if req.agent == agent
            and req.state in ("waiting", "running")
            and bool(_request_boxes(req, boxes) & cand_set)
        )

        req_id, seq = state.new_id()
        wait_until = None if v.wait_s is None else now + v.wait_s
        slots = 1 if v.kind == "shared" else 0

        req = Request(
            id=req_id,
            seq=seq,
            agent=agent,
            label=args.label,
            kind=v.kind,
            slots=slots,
            est_s=v.est_s,
            hard_s=v.hard_s,
            target=v.target,
            prefer=prefer,
            allow_io=args.allow_io,
            limit_free=False,
            settle_s=v.settle_s,
            pid=pid,
            pid_start=pid_start,
            cwd=cwd,
            cmd=args.cmd,
            submitted=now,
            wait_until=wait_until,
            heartbeat=real_now,
            priority=0,
            round=agent_round,
            frozen=False,
            sub=0,
            reserved_box=None,
            state="waiting",
            box=None,
            started=None,
        )
        state.requests.append(req)
        store.save(state)
        return req


@dataclass
class Started:
    """Result of a queue start with its box, slots, and lock fds."""

    request: Request
    box: BoxConfig
    slots: list[int]
    fds: list[int]


def _find_tombstone(state: QueueState, req_id: str) -> Tombstone | None:
    """Return the latest tombstone for req_id, or None."""
    for tomb in reversed(state.tombstones):
        if tomb.id == req_id:
            return tomb
    return None


def _release_fds(fds: list[int]) -> None:
    """Release and close each lock file descriptor in fds."""
    for fd in fds:
        liveness.release_lock(fd)


def _acquire_locks(
    bdir: Path,
    box: BoxConfig,
    req: Request,
    qconf: QueueConfig,
) -> tuple[list[int], list[int]] | None:
    """Take all required locks for req on box without wait, or return None."""
    if req.kind == "shared":
        for num in range(1, box.slots + 1):
            fd = liveness.take_lock(liveness.slot_lock_path(bdir, num))
            if fd is not None:
                return ([num], [fd])
        return None

    slots: list[int] = []
    fds: list[int] = []
    try:
        for num in range(1, box.slots + 1):
            fd = liveness.take_lock(liveness.slot_lock_path(bdir, num))
            if fd is None:
                _release_fds(fds)
                return None
            slots.append(num)
            fds.append(fd)

        if not req.allow_io:
            for idx in range(1, box.light_max + 1):
                fd = liveness.take_lock(bdir / f"light.lock.{idx}")
                if fd is None:
                    _release_fds(fds)
                    return None
                fds.append(fd)
            for idx in range(1, qconf.copy_max + 1):
                fd = liveness.take_lock(bdir / f"copy.lock.{idx}")
                if fd is None:
                    _release_fds(fds)
                    return None
                fds.append(fd)

        return (slots, fds)
    except BaseException:
        _release_fds(fds)
        raise


def _slot_info_dict(req: Request, box: BoxConfig, now: float) -> dict[str, object]:
    """Build the slot<N>.info key-value map for a started request."""
    start_text = datetime.fromtimestamp(now).astimezone().strftime("%Y-%m-%d %H:%M:%S")
    return {
        "pid": req.pid,
        "pid_start": req.pid_start,
        "id": req.id,
        "seq": req.seq,
        "agent": req.agent,
        "kind": req.kind,
        "label": req.label,
        "box": box.name,
        "est_s": req.est_s,
        "hard_s": req.hard_s,
        "allow_io": 1 if req.allow_io else 0,
        "start": start_text,
        "start_ts": now,
        "cwd": req.cwd,
        "cmd": req.cmd[:300],
    }


def _box_mode_text(box: BoxConfig) -> str:
    """Return status text for a box whose mode is not shared."""
    if box.mode == "hold":
        text = f"{box.name} is held by the owner"
    elif box.mode == "off":
        text = f"{box.name} is off"
    elif box.mode == "exclusive-only":
        text = f"{box.name} takes only exclusive jobs"
    elif box.mode == "drain":
        text = f"{box.name} is draining (no new jobs)"
    else:
        text = f"{box.name} mode {box.mode}"
    if box.mode_note:
        return f"{text} (owner: {box.mode_note})"
    return text


def _annotate_reason(
    reason: str | None, boxes: dict[str, BoxConfig]
) -> str | None:
    """Add owner notes to mode reason parts for non-shared boxes."""
    if not reason:
        return None
    parts = reason.split("; ")
    out: list[str] = []
    for part in parts:
        updated = part
        for box in boxes.values():
            if box.mode == "shared" or not box.mode_note:
                continue
            if part.startswith(f"{box.name} ") or part.startswith(f"{box.name}:"):
                updated = f"{part} (owner: {box.mode_note})"
                break
        out.append(updated)
    return "; ".join(out)


def _in_duration(eta: float, now: float) -> str:
    """Format the queue time left, rounded to whole minutes."""
    remaining_s = max(0.0, eta - now)
    rounded_s = round(remaining_s / 60.0) * 60
    return format_duration(rounded_s)


def _wait_expired_message(
    req: Request,
    entry: PlanEntry | None,
    boxes: dict[str, BoxConfig],
    lock_reason: str | None,
) -> str:
    """Build the EX_REFUSED message when a request reaches wait_until."""
    assert req.wait_until is not None
    cands = config.candidates(req.target, boxes)

    if req.wait_until <= req.submitted:
        box_name: str | None = None
        if entry is not None and entry.box is not None:
            box_name = entry.box
        elif len(cands) == 1:
            box_name = cands[0]

        if box_name is not None and box_name in boxes:
            box = boxes[box_name]
            if box.mode == "hold":
                return (
                    f"{box.name} is held by the owner; "
                    "use --wait DUR to stay in the queue"
                )
            if box.mode == "off":
                return (
                    f"{box.name} is off (owner pause); "
                    "use --wait DUR to stay in the queue"
                )
            if box.mode == "exclusive-only" and req.kind == "shared":
                return (
                    f"{box.name} takes only exclusive jobs now "
                    "(mode exclusive-only)"
                )

        if entry is not None and entry.box is not None and entry.eta is not None:
            return (
                f"{req.id}: no free slot on {entry.box} now; "
                f"position {entry.position}, ETA {hhmm(entry.eta)}; "
                "use --wait DUR to stay in the queue"
            )
        if entry is not None and entry.reason:
            if entry.eta is not None:
                return (
                    f"{req.id}: {entry.reason}; "
                    f"position {entry.position}, ETA {hhmm(entry.eta)}; "
                    "use --wait DUR to stay in the queue"
                )
            return f"{req.id}: {entry.reason}; use --wait DUR to stay in the queue"
        target_name = box_name or req.target.text()
        pos = entry.position if entry is not None else 0
        return (
            f"{req.id}: no free slot on {target_name} now; "
            f"position {pos}, ETA unknown; use --wait DUR to stay in the queue"
        )

    dur_text = format_duration(req.wait_until - req.submitted)
    if lock_reason is not None:
        detail = lock_reason
    elif entry is not None and entry.reason:
        detail = entry.reason
    elif entry is not None and entry.box is not None and entry.eta is not None:
        box = boxes.get(entry.box)
        if box is not None and box.mode == "hold":
            detail = f"{box.name} is held by the owner (ETA {hhmm(entry.eta)})"
        elif box is not None and box.mode == "off":
            detail = f"{box.name} is off (ETA {hhmm(entry.eta)})"
        else:
            detail = f"position {entry.position} on {entry.box}, ETA {hhmm(entry.eta)}"
    else:
        detail = "no free slot"
    return f"{req.id}: the wait time ({dur_text}) ended; {detail}"


class Waiter:
    """Queue waiter that runs scheduler passes until start or refusal."""

    def __init__(
        self,
        store: QueueStore,
        conf_dir: Path,
        state_dir: Path,
        request: Request,
        clock: Clock,
        err: TextIO = sys.stderr,
        pass_s: float | None = None,
        proc: str = "/proc",
    ) -> None:
        self.store = store
        self.conf_dir = Path(conf_dir)
        self.state_dir = Path(state_dir)
        self.request = request
        self.clock = clock
        self.err = err
        self.pass_s = (
            float(os.environ.get("BOX_PASS_S", "5"))
            if pass_s is None
            else float(pass_s)
        )
        self.proc = proc

        self._last_epoch: int | None = None
        self.last_plan: Plan | None = None
        self.last_entry: PlanEntry | None = None
        self._last_boxes: dict[str, BoxConfig] = {}
        self._last_now: float = 0.0
        self._last_lock_reason: str | None = None

        self._last_status_key: tuple[int, str | None, int | None, str | None] | None = (
            None
        )
        self._last_eta_hhmm: str | None = None
        self._next_update_real: float = 0.0

    def pass_once(self) -> Started | None:
        """Run one locked scheduler pass and start the request if ready."""
        with self.store.locked(exclusive=True):
            now = self.clock.now()
            real_now = time.time()
            state = self.store.load()
            dirty = self.store.recovered is not None
            boxes = config.load_boxes(self.conf_dir)
            qconf = config.load_queue_config(self.conf_dir)

            before_req_ids = [r.id for r in state.requests]
            before_tombs = len(state.tombstones)
            new_tombs = cleanup.cleanup(
                state,
                boxes,
                self.state_dir,
                now,
                real_now,
                qconf,
                proc=self.proc,
            )
            if (
                new_tombs
                or len(state.tombstones) != before_tombs
                or [r.id for r in state.requests] != before_req_ids
            ):
                dirty = True

            req_id = self.request.id
            req = state.find(req_id)
            if req is None:
                was_reset = (
                    self._last_epoch is not None
                    and state.reset_epoch != self._last_epoch
                ) or (self._last_epoch is None and self.store.recovered == "reset")
                if was_reset:
                    req = copy.deepcopy(self.request)
                    req.state = "waiting"
                    req.box = None
                    req.started = None
                    state.requests.append(req)
                    if state.next_seq <= req.seq:
                        state.next_seq = req.seq + 1
                    self.request = req
                    self._last_epoch = state.reset_epoch
                    dirty = True
                    print(
                        f"box: {req.id} queue state was reset; "
                        "the request is back in the queue",
                        file=self.err,
                        flush=True,
                    )
                else:
                    if dirty:
                        self.store.save(state)
                    tomb = _find_tombstone(state, req_id)
                    if tomb is not None:
                        raise BoxError(tomb.code, f"{req_id}: {tomb.reason}")
                    raise BoxError(
                        EX_REFUSED,
                        f"{req_id}: the request was removed from the queue",
                    )
            else:
                self.request = req
                self._last_epoch = state.reset_epoch

            drain_text = config.drain_refusal(req.target, boxes)
            if drain_text is not None:
                state.requests = [r for r in state.requests if r.id != req.id]
                state.tombstones.append(
                    Tombstone(id=req.id, reason=drain_text, at=now, code=EX_CANCELLED)
                )
                self.store.save(state)
                raise BoxError(EX_CANCELLED, f"{req.id}: {drain_text}")

            hb_base = min(15.0, max(0.5, qconf.heartbeat_timeout / 4.0))
            hb_interval = hb_base * (0.6 + 0.04 * (req.seq % 11))
            if dirty or abs(real_now - req.heartbeat) >= hb_interval:
                req.heartbeat = real_now
                dirty = True

            running = cleanup.collect_running(
                state, boxes, self.state_dir, now, qconf
            )
            plan = schedule.full_plan(now, boxes, running, state.waiting(), qconf)
            for rid, box_name in plan.freeze.items():
                frozen_req = state.find(rid)
                if frozen_req is not None and (
                    not frozen_req.frozen or frozen_req.reserved_box != box_name
                ):
                    frozen_req.frozen = True
                    frozen_req.reserved_box = box_name
                    dirty = True

            entry = plan.entries.get(req.id)
            lock_reason: str | None = None

            if schedule.starts_now(plan, req.id, now):
                assert entry is not None and entry.box is not None
                box = boxes[entry.box]
                bdir = cleanup.box_dir(self.state_dir, box.name)
                acquired = _acquire_locks(bdir, box, req, qconf)
                if acquired is not None:
                    slots, fds = acquired
                    try:
                        info = _slot_info_dict(req, box, now)
                        for slot_num in slots:
                            liveness.write_slot_info(bdir, slot_num, info)
                        req.state = "running"
                        req.box = box.name
                        req.started = now
                        req.slots = len(slots)
                        req.heartbeat = real_now
                        self.store.save(state)
                    except BaseException:
                        _release_fds(fds)
                        raise
                    self.request = req
                    self.last_plan = plan
                    self.last_entry = entry
                    self._last_boxes = boxes
                    self._last_now = now
                    self._last_lock_reason = None
                    return Started(request=req, box=box, slots=slots, fds=fds)
                lock_reason = "slot busy (foreign process)"

            if req.wait_until is not None and now >= req.wait_until:
                state.requests = [r for r in state.requests if r.id != req.id]
                self.store.save(state)
                msg = _wait_expired_message(req, entry, boxes, lock_reason)
                raise BoxError(EX_REFUSED, msg)

            if dirty:
                req.heartbeat = real_now
                self.store.save(state)
            self.last_plan = plan
            self.last_entry = entry
            self._last_boxes = boxes
            self._last_now = now
            self._last_lock_reason = lock_reason
            return None

    def _effective_status(
        self, entry: PlanEntry
    ) -> tuple[float | None, int | None, str | None]:
        """Return (effective_eta, eta_minute, effective_reason) for status text."""
        if self._last_lock_reason is not None:
            return (None, None, self._last_lock_reason)
        if entry.eta is None:
            return (None, None, _annotate_reason(entry.reason, self._last_boxes))
        eta_min = int(entry.eta // 60)
        if entry.reason:
            reason: str | None = entry.reason
        elif entry.box is not None and entry.box in self._last_boxes:
            box = self._last_boxes[entry.box]
            reason = _box_mode_text(box) if box.mode != "shared" else None
        else:
            reason = None
        return (entry.eta, eta_min, reason)

    def _format_status_line(
        self,
        entry: PlanEntry,
        now: float,
        effective_eta: float | None,
        effective_reason: str | None,
        first: bool,
    ) -> str:
        """Format one status line for stderr."""
        req = self.request
        if first:
            head = (
                f"box: {req.id} queued ({req.kind}, est {format_duration(req.est_s)}, "
                f"target {req.target.text()}); position {entry.position}"
            )
        else:
            head = f"box: {req.id} position {entry.position}"

        if effective_eta is None:
            reason = effective_reason or "unknown"
            return f"{head}; ETA unknown ({reason}); still queued"

        parts = [head]
        if entry.box is not None:
            parts.append(f"probable box {entry.box}")

        new_hhmm = hhmm(effective_eta)
        in_text = _in_duration(effective_eta, now)
        if (
            not first
            and self._last_eta_hhmm is not None
            and new_hhmm != self._last_eta_hhmm
        ):
            eta_text = f"ETA {self._last_eta_hhmm} -> {new_hhmm} (in {in_text})"
        else:
            eta_text = f"ETA {new_hhmm} (in {in_text})"
        if entry.eta_latest is not None:
            eta_text = f"{eta_text}, latest {hhmm(entry.eta_latest)}"
        parts.append(eta_text)

        if effective_reason:
            parts.append(effective_reason)

        return "; ".join(parts)

    def _maybe_print_status(self) -> None:
        """Write a status line when the plan changes or the update time arrives."""
        entry = self.last_entry
        if entry is None:
            return

        effective_eta, eta_min, effective_reason = self._effective_status(entry)
        key = (entry.position, entry.box, eta_min, effective_reason)
        real_now = time.monotonic()

        if (
            self._last_status_key is not None
            and key == self._last_status_key
            and real_now < self._next_update_real
        ):
            return

        line = self._format_status_line(
            entry=entry,
            now=self._last_now,
            effective_eta=effective_eta,
            effective_reason=effective_reason,
            first=(self._last_status_key is None),
        )
        print(line, file=self.err, flush=True)
        self._last_status_key = key
        self._last_eta_hhmm = None if effective_eta is None else hhmm(effective_eta)
        poll_s = schedule.poll_after(effective_eta, self._last_now)
        self._next_update_real = real_now + self.clock.real(poll_s)

    def wait(self, stop: threading.Event | None = None) -> Started:
        """Wait in the queue until the request starts or raises BoxError."""
        while True:
            if stop is not None and stop.is_set():
                raise BoxError(EX_CANCELLED, f"{self.request.id}: cancelled")
            started = self.pass_once()
            if started is not None:
                return started
            self._maybe_print_status()
            if self.pass_s > 0:
                end = time.monotonic() + self.pass_s
                while True:
                    if stop is not None and stop.is_set():
                        raise BoxError(EX_CANCELLED, f"{self.request.id}: cancelled")
                    rem = end - time.monotonic()
                    if rem <= 0:
                        break
                    time.sleep(min(_RUN_POLL_S, rem))

    def withdraw(self) -> None:
        """Remove the own request in state 'waiting' from queue.json without a tombstone."""
        with self.store.locked(exclusive=True):
            state = self.store.load()
            before = len(state.requests)
            state.requests = [
                req
                for req in state.requests
                if not (req.id == self.request.id and req.state == "waiting")
            ]
            if len(state.requests) != before:
                self.store.save(state)


def start_line(started: Started, clock: Clock, qconf: QueueConfig) -> str:
    """Format the start line with box, class, epoch, start time, and hard limit."""
    req = started.request
    box = started.box
    start_ts = req.started if req.started is not None else clock.now()
    hard_s = req.hard_s if req.hard_s > 0 else qconf.hard_s(req.est_s)
    hard_ts = start_ts + hard_s
    if box.perf_epoch:
        meta = f"class {box.cls}, perf_epoch {box.perf_epoch}"
    else:
        meta = f"class {box.cls}"
    return (
        f"box: {req.id} starts on {box.name} ({meta}) "
        f"at {hhmmss(start_ts)}; hard limit {hhmmss(hard_ts)}"
    )


def _close_stdin(proc: subprocess.Popen[bytes]) -> None:
    """Close the stdin pipe of proc when it is open."""
    if proc.stdin is None:
        return
    try:
        proc.stdin.close()
    except OSError:
        pass
    proc.stdin = None


def run_job(
    started: Started,
    cmd: str,
    clock: Clock,
    out: TextIO = sys.stdout,
    err: TextIO = sys.stderr,
    cancel: threading.Event | None = None,
    push: Sequence[str] | None = None,
    pull: Sequence[str] | None = None,
    *,
    cwd: str | None = None,
    quiet: bool = False,
) -> tuple[int, str]:
    """Run pushes, cmd through the remote wrapper, and pulls, then return code and reason."""
    if cancel is not None and cancel.is_set():
        return (EX_CANCELLED, "cancelled")

    req = started.request
    box = started.box
    start_ts = req.started if req.started is not None else clock.now()
    est_s = req.est_s
    hard_s = req.hard_s
    est_real_s = clock.real(est_s)
    hard_real_s = clock.real(hard_s)

    line = start_line(started, clock, QueueConfig())
    if not quiet:
        print(line, file=out, flush=True)
    print(line, file=err, flush=True)

    push_specs = list(push) if push else []
    pull_specs = list(pull) if pull else []

    if push_specs:
        push_rc = box_copy.run_transfers(box, push_specs, "push", err)
        if push_rc != 0:
            print(
                f"box: {req.id} push failed (exit {push_rc}); "
                "the command does not run",
                file=err,
                flush=True,
            )
            return (push_rc, "push failed")

    if cancel is not None and cancel.is_set():
        rc = EX_CANCELLED
        reason = "cancelled"
    else:
        cpus, cpu_quota, threads = remote.slot_resources(
            box, started.slots, light=False
        )
        run_cwd = cwd if cwd is not None else (req.cwd if box.preserve_cwd else None)
        env = remote.job_env(
            box.name,
            req.id,
            est_s,
            hard_s,
            slots=started.slots if (cpus or cpu_quota or box.cgroup_slice) else None,
            cpus=cpus,
            threads=threads,
        )
        argv = remote.remote_command(
            box,
            cmd,
            env,
            hard_real_s,
            cwd=run_cwd,
            cpus=cpus,
            cpu_quota=cpu_quota,
        )

        start_mono = time.monotonic()
        proc = subprocess.Popen(argv, stdin=subprocess.PIPE)

        est_warned = False
        est_deadline = start_mono + est_real_s
        guard_deadline = start_mono + hard_real_s + _LOCAL_GUARD_DELAY_S
        stop_kind: str | None = None
        stop_stage = 0
        next_escalate = 0.0

        try:
            while True:
                child_rc = proc.poll()
                if child_rc is not None:
                    break

                now_mono = time.monotonic()

                if not est_warned and stop_stage == 0 and now_mono >= est_deadline:
                    print(
                        f"box: {req.id} passed its estimate "
                        f"(est {format_duration(est_s)}); "
                        f"hard limit {hhmmss(start_ts + hard_s)}",
                        file=err,
                        flush=True,
                    )
                    est_warned = True

                if stop_stage == 0:
                    if cancel is not None and cancel.is_set():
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
                    if cancel is not None and cancel.is_set():
                        stop_kind = "cancelled"
                    if now_mono >= next_escalate:
                        try:
                            proc.terminate()
                        except OSError:
                            pass
                        stop_stage = 2
                        next_escalate = now_mono + _STOP_KILL_DELAY_S
                elif stop_stage == 2:
                    if cancel is not None and cancel.is_set():
                        stop_kind = "cancelled"
                    if now_mono >= next_escalate:
                        try:
                            proc.kill()
                        except OSError:
                            pass
                        stop_stage = 3
                elif cancel is not None and cancel.is_set():
                    stop_kind = "cancelled"

                next_event = guard_deadline
                if stop_stage == 0 and not est_warned:
                    next_event = min(est_deadline, guard_deadline)
                elif stop_stage in (1, 2):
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

        if stop_kind == "cancelled" or (cancel is not None and cancel.is_set()):
            rc = EX_CANCELLED
            reason = "cancelled"
        elif stop_kind == "guard" or (
            child_rc == 124 and elapsed_real >= hard_real_s - 1.0
        ):
            print(
                f"box: {req.id} stopped at its hard limit "
                f"(est {format_duration(est_s)}, hard {format_duration(hard_s)})",
                file=err,
                flush=True,
            )
            rc = EX_HARDLIMIT
            reason = "hard limit"
        else:
            rc = 128 + (-child_rc) if child_rc < 0 else child_rc
            reason = "done"

    if pull_specs:
        pull_rc = box_copy.run_transfers(box, pull_specs, "pull", err)
        if pull_rc != 0:
            print(
                f"box: {req.id} pull failed (exit {pull_rc})",
                file=err,
                flush=True,
            )
            if rc == 0:
                rc = pull_rc

    return (rc, reason)


def finish(
    store: QueueStore,
    state_dir: Path,
    started: Started,
    rc: int,
    reason: str,
    clock: Clock,
) -> None:
    """Remove the finished request, append history, clear slot info, and release locks."""
    state_path = Path(state_dir)
    req = started.request
    bdir = cleanup.box_dir(state_path, started.box.name)
    released = False
    try:
        with store.locked(exclusive=True):
            state = store.load()
            now = clock.now()
            started_ts = req.started if req.started is not None else now
            real_s = max(0, round(now - started_ts))

            state.requests = [r for r in state.requests if r.id != req.id]

            History(state_path).append(
                {
                    "id": req.id,
                    "seq": req.seq,
                    "agent": req.agent,
                    "label": req.label,
                    "kind": req.kind,
                    "box": started.box.name,
                    "est_s": req.est_s,
                    "hard_s": req.hard_s,
                    "start": iso(started_ts),
                    "end": iso(now),
                    "real_s": real_s,
                    "rc": rc,
                    "reason": reason,
                }
            )

            for slot_num in started.slots:
                liveness.remove_slot_info(bdir, slot_num)

            store.save(state)
            _release_fds(started.fds)
            released = True
    finally:
        if not released:
            _release_fds(started.fds)
