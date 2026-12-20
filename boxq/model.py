"""Data model for the box queue state and schedule."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from boxq.clock import iso, parse_iso

_VALID_KINDS = frozenset({"shared", "exclusive"})
_VALID_STATES = frozenset({"waiting", "running"})

_TARGET_KEYS = frozenset({"boxes", "class", "tags"})
_REQUEST_KEYS = frozenset(
    {
        "id",
        "seq",
        "agent",
        "label",
        "kind",
        "slots",
        "est_s",
        "hard_s",
        "target",
        "prefer",
        "allow_io",
        "limit_free",
        "settle_s",
        "pid",
        "pid_start",
        "cwd",
        "cmd",
        "submitted",
        "wait_until",
        "heartbeat",
        "priority",
        "round",
        "frozen",
        "sub",
        "reserved_box",
        "state",
        "box",
        "started",
    }
)
_TOMBSTONE_KEYS = frozenset({"id", "reason", "at", "code"})
_STATE_KEYS = frozenset({"version", "next_seq", "reset_epoch", "requests", "tombstones"})


def _require_dict(value: Any, name: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ValueError(f"{name} must be a dict")
    return value


def _req_key(data: dict[str, Any], key: str) -> Any:
    if key not in data:
        raise ValueError(f"key {key!r} is absent")
    return data[key]


def _as_str(value: Any, key: str) -> str:
    if not isinstance(value, str):
        raise ValueError(f"key {key!r} must be a string")
    return value


def _as_opt_str(value: Any, key: str) -> str | None:
    if value is None:
        return None
    return _as_str(value, key)


def _as_int(value: Any, key: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"key {key!r} must be an int")
    return value


def _as_bool(value: Any, key: str) -> bool:
    if not isinstance(value, bool):
        raise ValueError(f"key {key!r} must be a bool")
    return value


def _as_str_list(value: Any, key: str) -> list[str]:
    if not isinstance(value, list) or not all(isinstance(item, str) for item in value):
        raise ValueError(f"key {key!r} must be a list of strings")
    return list(value)


def _as_opt_str_list(value: Any, key: str) -> list[str] | None:
    if value is None:
        return None
    return _as_str_list(value, key)


def _as_time(value: Any, key: str) -> float:
    text = _as_str(value, key)
    return parse_iso(text)


def _as_opt_time(value: Any, key: str) -> float | None:
    if value is None:
        return None
    return _as_time(value, key)


def _to_opt_iso(value: float | None) -> str | None:
    if value is None:
        return None
    return iso(value)


def _merge_extra(out: dict[str, Any], extra: dict[str, Any]) -> dict[str, Any]:
    for key, val in extra.items():
        if key not in out:
            out[key] = val
    return out


@dataclass
class Target:
    """Box selection target of a request."""

    boxes: list[str] | None = None
    cls: str | None = None
    tags: list[str] = field(default_factory=list)
    extra: dict[str, Any] = field(default_factory=dict)

    def pinned(self) -> bool:
        """Return True when the target names one box and no class."""
        return self.boxes is not None and len(self.boxes) == 1 and self.cls is None

    def text(self) -> str:
        """Return a short display text for the target."""
        parts: list[str] = []
        if self.boxes:
            if len(self.boxes) == 1:
                parts.append(self.boxes[0])
            else:
                parts.append(f"any({','.join(self.boxes)})")
        if self.cls is not None:
            parts.append(f"@{self.cls}")
        for tag in self.tags:
            parts.append(f"+{tag}")
        return " ".join(parts)

    def to_json(self) -> dict[str, Any]:
        """Convert this target to a JSON dict."""
        out: dict[str, Any] = {
            "boxes": None if self.boxes is None else list(self.boxes),
            "class": self.cls,
            "tags": list(self.tags),
        }
        return _merge_extra(out, self.extra)

    @classmethod
    def from_json(cls, d: dict[str, Any]) -> Target:
        """Build a Target from a JSON dict."""
        data = _require_dict(d, "target")
        boxes = _as_opt_str_list(data.get("boxes"), "boxes")
        box_class = _as_opt_str(data.get("class"), "class")
        tags = _as_str_list(data.get("tags", []), "tags")
        extra = {k: v for k, v in data.items() if k not in _TARGET_KEYS}
        return cls(boxes=boxes, cls=box_class, tags=tags, extra=extra)


@dataclass(kw_only=True)
class Request:
    """Queued or active job request stored in queue.json."""

    id: str
    seq: int
    agent: str
    label: str
    kind: str
    slots: int
    est_s: int
    hard_s: int
    target: Target
    prefer: str | None = None
    allow_io: bool = False
    limit_free: bool = False
    settle_s: int = 0
    pid: int
    pid_start: int
    cwd: str
    cmd: str
    submitted: float
    wait_until: float | None = None
    heartbeat: float
    priority: int = 0
    round: int = 0
    frozen: bool = False
    sub: int = 0
    reserved_box: str | None = None
    state: str = "waiting"
    box: str | None = None
    started: float | None = None
    extra: dict[str, Any] = field(default_factory=dict)

    def to_json(self) -> dict[str, Any]:
        """Convert this request to a JSON dict."""
        out: dict[str, Any] = {
            "id": self.id,
            "seq": self.seq,
            "agent": self.agent,
            "label": self.label,
            "kind": self.kind,
            "slots": self.slots,
            "est_s": self.est_s,
            "hard_s": self.hard_s,
            "target": self.target.to_json(),
            "prefer": self.prefer,
            "allow_io": self.allow_io,
            "limit_free": self.limit_free,
            "settle_s": self.settle_s,
            "pid": self.pid,
            "pid_start": self.pid_start,
            "cwd": self.cwd,
            "cmd": self.cmd,
            "submitted": iso(self.submitted),
            "wait_until": _to_opt_iso(self.wait_until),
            "heartbeat": iso(self.heartbeat),
            "priority": self.priority,
            "round": self.round,
            "frozen": self.frozen,
            "sub": self.sub,
            "reserved_box": self.reserved_box,
            "state": self.state,
            "box": self.box,
            "started": _to_opt_iso(self.started),
        }
        return _merge_extra(out, self.extra)

    @classmethod
    def from_json(cls, d: dict[str, Any]) -> Request:
        """Build a Request from a JSON dict."""
        data = _require_dict(d, "request")
        kind = _as_str(_req_key(data, "kind"), "kind")
        if kind not in _VALID_KINDS:
            raise ValueError(f"invalid request kind: {kind!r}")

        state = _as_str(data.get("state", "waiting"), "state")
        if state not in _VALID_STATES:
            raise ValueError(f"invalid request state: {state!r}")

        extra = {k: v for k, v in data.items() if k not in _REQUEST_KEYS}
        return cls(
            id=_as_str(_req_key(data, "id"), "id"),
            seq=_as_int(_req_key(data, "seq"), "seq"),
            agent=_as_str(_req_key(data, "agent"), "agent"),
            label=_as_str(_req_key(data, "label"), "label"),
            kind=kind,
            slots=_as_int(_req_key(data, "slots"), "slots"),
            est_s=_as_int(_req_key(data, "est_s"), "est_s"),
            hard_s=_as_int(_req_key(data, "hard_s"), "hard_s"),
            target=Target.from_json(_req_key(data, "target")),
            prefer=_as_opt_str(data.get("prefer"), "prefer"),
            allow_io=_as_bool(data.get("allow_io", False), "allow_io"),
            limit_free=_as_bool(data.get("limit_free", False), "limit_free"),
            settle_s=_as_int(data.get("settle_s", 0), "settle_s"),
            pid=_as_int(_req_key(data, "pid"), "pid"),
            pid_start=_as_int(_req_key(data, "pid_start"), "pid_start"),
            cwd=_as_str(_req_key(data, "cwd"), "cwd"),
            cmd=_as_str(_req_key(data, "cmd"), "cmd"),
            submitted=_as_time(_req_key(data, "submitted"), "submitted"),
            wait_until=_as_opt_time(data.get("wait_until"), "wait_until"),
            heartbeat=_as_time(_req_key(data, "heartbeat"), "heartbeat"),
            priority=_as_int(data.get("priority", 0), "priority"),
            round=_as_int(data.get("round", 0), "round"),
            frozen=_as_bool(data.get("frozen", False), "frozen"),
            sub=_as_int(data.get("sub", 0), "sub"),
            reserved_box=_as_opt_str(data.get("reserved_box"), "reserved_box"),
            state=state,
            box=_as_opt_str(data.get("box"), "box"),
            started=_as_opt_time(data.get("started"), "started"),
            extra=extra,
        )


@dataclass
class RunningJob:
    """Scheduler view of an active job on a box."""

    id: str | None
    agent: str | None
    kind: str
    label: str
    box: str
    slots: int
    start: float
    est_s: int
    hard_s: int
    allow_io: bool = False
    foreign: bool = False
    approximate: bool = False

    def to_json(self) -> dict[str, Any]:
        """Convert this RunningJob to a JSON dict."""
        return {
            "id": self.id,
            "agent": self.agent,
            "kind": self.kind,
            "label": self.label,
            "box": self.box,
            "slots": self.slots,
            "start": iso(self.start),
            "est_s": self.est_s,
            "hard_s": self.hard_s,
            "allow_io": self.allow_io,
            "foreign": self.foreign,
            "approximate": self.approximate,
        }

    @classmethod
    def from_json(cls, d: dict[str, Any]) -> RunningJob:
        """Build a RunningJob from a JSON dict."""
        data = _require_dict(d, "running_job")
        kind = _as_str(_req_key(data, "kind"), "kind")
        if kind not in _VALID_KINDS:
            raise ValueError(f"invalid job kind: {kind!r}")
        return cls(
            id=_as_opt_str(data.get("id"), "id"),
            agent=_as_opt_str(data.get("agent"), "agent"),
            kind=kind,
            label=_as_str(_req_key(data, "label"), "label"),
            box=_as_str(_req_key(data, "box"), "box"),
            slots=_as_int(_req_key(data, "slots"), "slots"),
            start=_as_time(_req_key(data, "start"), "start"),
            est_s=_as_int(_req_key(data, "est_s"), "est_s"),
            hard_s=_as_int(_req_key(data, "hard_s"), "hard_s"),
            allow_io=_as_bool(data.get("allow_io", False), "allow_io"),
            foreign=_as_bool(data.get("foreign", False), "foreign"),
            approximate=_as_bool(data.get("approximate", False), "approximate"),
        )


@dataclass
class Tombstone:
    """Record of a cancelled or removed request."""

    id: str
    reason: str
    at: float
    code: int = 75
    extra: dict[str, Any] = field(default_factory=dict)

    def to_json(self) -> dict[str, Any]:
        """Convert this tombstone to a JSON dict."""
        out: dict[str, Any] = {
            "id": self.id,
            "reason": self.reason,
            "at": iso(self.at),
            "code": self.code,
        }
        return _merge_extra(out, self.extra)

    @classmethod
    def from_json(cls, d: dict[str, Any]) -> Tombstone:
        """Build a Tombstone from a JSON dict."""
        data = _require_dict(d, "tombstone")
        extra = {k: v for k, v in data.items() if k not in _TOMBSTONE_KEYS}
        return cls(
            id=_as_str(_req_key(data, "id"), "id"),
            reason=_as_str(_req_key(data, "reason"), "reason"),
            at=_as_time(_req_key(data, "at"), "at"),
            code=_as_int(data.get("code", 75), "code"),
            extra=extra,
        )


@dataclass
class PlanEntry:
    """Scheduled forecast for one queued request."""

    id: str | None
    box: str | None
    eta: float | None
    eta_end: float | None = None
    eta_latest: float | None = None
    position: int = 0
    position_on_box: int = 0
    reason: str | None = None
    approximate: bool = False

    def to_json(self) -> dict[str, Any]:
        """Convert this PlanEntry to a JSON dict."""
        return {
            "id": self.id,
            "box": self.box,
            "eta": _to_opt_iso(self.eta),
            "eta_end": _to_opt_iso(self.eta_end),
            "eta_latest": _to_opt_iso(self.eta_latest),
            "position": self.position,
            "position_on_box": self.position_on_box,
            "reason": self.reason,
            "approximate": self.approximate,
        }

    @classmethod
    def from_json(cls, d: dict[str, Any]) -> PlanEntry:
        """Build a PlanEntry from a JSON dict."""
        data = _require_dict(d, "plan_entry")
        return cls(
            id=_as_opt_str(data.get("id"), "id"),
            box=_as_opt_str(data.get("box"), "box"),
            eta=_as_opt_time(data.get("eta"), "eta"),
            eta_end=_as_opt_time(data.get("eta_end"), "eta_end"),
            eta_latest=_as_opt_time(data.get("eta_latest"), "eta_latest"),
            position=_as_int(data.get("position", 0), "position"),
            position_on_box=_as_int(data.get("position_on_box", 0), "position_on_box"),
            reason=_as_opt_str(data.get("reason"), "reason"),
            approximate=_as_bool(data.get("approximate", False), "approximate"),
        )


@dataclass
class Plan:
    """Full schedule computed by a scheduler pass."""

    entries: dict[str, PlanEntry] = field(default_factory=dict)
    order: list[str] = field(default_factory=list)
    freeze: dict[str, str] = field(default_factory=dict)

    def to_json(self) -> dict[str, Any]:
        """Convert this Plan to a JSON dict."""
        return {
            "entries": {k: v.to_json() for k, v in self.entries.items()},
            "order": list(self.order),
            "freeze": dict(self.freeze),
        }

    @classmethod
    def from_json(cls, d: dict[str, Any]) -> Plan:
        """Build a Plan from a JSON dict."""
        data = _require_dict(d, "plan")
        raw_entries = _require_dict(_req_key(data, "entries"), "entries")
        entries: dict[str, PlanEntry] = {}
        for req_id, raw_entry in raw_entries.items():
            entries[_as_str(req_id, "entries")] = PlanEntry.from_json(raw_entry)

        order = _as_str_list(_req_key(data, "order"), "order")

        raw_freeze = _require_dict(_req_key(data, "freeze"), "freeze")
        freeze: dict[str, str] = {}
        for req_id, box_name in raw_freeze.items():
            freeze[_as_str(req_id, "freeze")] = _as_str(box_name, "freeze")

        return cls(entries=entries, order=order, freeze=freeze)


@dataclass
class QueueState:
    """Persistent state stored in queue.json."""

    version: int = 1
    next_seq: int = 1
    reset_epoch: int = 0
    requests: list[Request] = field(default_factory=list)
    tombstones: list[Tombstone] = field(default_factory=list)
    extra: dict[str, Any] = field(default_factory=dict)

    def find(self, req_id: str) -> Request | None:
        """Return the request with req_id, or None."""
        for req in self.requests:
            if req.id == req_id:
                return req
        return None

    def waiting(self) -> list[Request]:
        """Return all requests in the waiting state."""
        return [req for req in self.requests if req.state == "waiting"]

    def running(self) -> list[Request]:
        """Return all requests in the running state."""
        return [req for req in self.requests if req.state == "running"]

    def new_id(self) -> tuple[str, int]:
        """Return the next request id and sequence number, and increment next_seq."""
        seq = self.next_seq
        self.next_seq += 1
        return (f"q{seq}", seq)

    def to_json(self) -> dict[str, Any]:
        """Convert this QueueState to a JSON dict."""
        out: dict[str, Any] = {
            "version": self.version,
            "next_seq": self.next_seq,
            "reset_epoch": self.reset_epoch,
            "requests": [req.to_json() for req in self.requests],
            "tombstones": [tomb.to_json() for tomb in self.tombstones],
        }
        return _merge_extra(out, self.extra)

    @classmethod
    def from_json(cls, d: dict[str, Any]) -> QueueState:
        """Build a QueueState from a JSON dict."""
        data = _require_dict(d, "queue_state")
        version = _as_int(_req_key(data, "version"), "version")
        if version != 1:
            raise ValueError(f"unsupported queue state version: {version}")

        next_seq = _as_int(_req_key(data, "next_seq"), "next_seq")
        reset_epoch = _as_int(_req_key(data, "reset_epoch"), "reset_epoch")

        raw_requests = _req_key(data, "requests")
        if not isinstance(raw_requests, list):
            raise ValueError("key 'requests' must be a list")
        requests = [Request.from_json(item) for item in raw_requests]

        raw_tombstones = _req_key(data, "tombstones")
        if not isinstance(raw_tombstones, list):
            raise ValueError("key 'tombstones' must be a list")
        tombstones = [Tombstone.from_json(item) for item in raw_tombstones]

        extra = {k: v for k, v in data.items() if k not in _STATE_KEYS}
        return cls(
            version=version,
            next_seq=next_seq,
            reset_epoch=reset_epoch,
            requests=requests,
            tombstones=tombstones,
            extra=extra,
        )
