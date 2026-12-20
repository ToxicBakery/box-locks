"""Box configuration and global queue configuration."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
import math
import os
from pathlib import Path
import re
import stat
import sys
import tempfile

from boxq.clock import parse_iso
from boxq.duration import parse_duration
from boxq.errors import BoxError, EX_USAGE
from boxq.model import Target

_VALID_MODES = frozenset({"shared", "exclusive-only", "drain", "hold", "off"})
_VALID_OS = frozenset({"linux", "darwin"})
_VALID_TRANSPORTS = frozenset({"ssh", "local"})
_VALID_COPY_TOOLS = frozenset({"rsync", "scp"})
_VALID_REQUIRE_EST = frozenset({"warn", "error"})
_VALID_LOCAL_GUARDS = frozenset({"off", "warn", "enforce"})

_INLINE_COMMENT_RE = re.compile(r"[ \t]#")
_LIST_SEP_RE = re.compile(r"[\s,]+")
_CPU_LIST_RE = re.compile(r"^\d+(?:-\d+)?(?:,\d+(?:-\d+)?)*$")
_CPU_QUOTA_RE = re.compile(r"^(?:[1-9]\d*%|infinity)$")
_SLICE_RE = re.compile(r"^[A-Za-z0-9_.@-]+\.slice$")


def home_dir(env: Mapping[str, str] | None = None) -> Path:
    """Return the base home folder from BOX_HOME or HOME."""
    source = os.environ if env is None else env
    raw = source.get("BOX_HOME") or source.get("HOME")
    if raw:
        return Path(raw)
    return Path.home()


def conf_dir(env: Mapping[str, str] | None = None) -> Path:
    """Return the config folder from BOX_CONF_DIR or the default path."""
    source = os.environ if env is None else env
    raw = source.get("BOX_CONF_DIR")
    if raw:
        return Path(raw)
    return home_dir(source) / ".config" / "box-locks"


def state_dir(env: Mapping[str, str] | None = None) -> Path:
    """Return the state folder from BOX_STATE_DIR or the default path."""
    source = os.environ if env is None else env
    raw = source.get("BOX_STATE_DIR")
    if raw:
        return Path(raw)
    return home_dir(source) / ".local" / "state" / "box-locks"


def _strip_comment(line: str) -> str:
    match = _INLINE_COMMENT_RE.search(line)
    if match is None:
        return line
    return line[: match.start()]


def _parse_kv_file(path: Path) -> tuple[dict[str, str], list[str]]:
    values: dict[str, str] = {}
    problems: list[str] = []
    text = path.read_text(encoding="utf-8")
    for lineno, raw_line in enumerate(text.splitlines(), start=1):
        stripped = raw_line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        cleaned = _strip_comment(raw_line)
        if "=" not in cleaned:
            problems.append(f"{path.name}:{lineno}: line has no '='")
            continue
        raw_key, raw_val = cleaned.split("=", 1)
        key = raw_key.strip()
        val = raw_val.strip()
        if not key:
            problems.append(f"{path.name}:{lineno}: empty key")
            continue
        values[key] = val
    return values, problems


def _split_list(text: str) -> list[str]:
    out: list[str] = []
    for item in _LIST_SEP_RE.split(text.strip()):
        if item and item not in out:
            out.append(item)
    return out


def _parse_int(val: str, minimum: int) -> int:
    num = int(val)
    if num < minimum:
        raise ValueError(f"value must be at least {minimum}")
    return num


def _parse_float(val: str, minimum: float, strict: bool = False) -> float:
    num = float(val)
    if not math.isfinite(num):
        raise ValueError("value must be finite")
    if strict and num <= minimum:
        raise ValueError(f"value must be greater than {minimum}")
    if not strict and num < minimum:
        raise ValueError(f"value must be at least {minimum}")
    return num


def _parse_pos_duration(val: str, minimum: int = 1) -> int:
    sec = parse_duration(val, "s")
    assert sec is not None
    if sec < minimum:
        raise ValueError(f"duration must be at least {minimum}s")
    return sec


def _parse_bool(val: str) -> bool:
    low = val.strip().lower()
    if low in ("1", "true", "yes"):
        return True
    if low in ("0", "false", "no"):
        return False
    raise ValueError(f"bad boolean value {val!r}")


def _parse_light_rate(val: str) -> tuple[int, int] | None:
    """Parse N/DUR into (count, window_s), or '0'/'off'/'none' into None."""
    low = val.strip().lower()
    if low in ("0", "off", "none"):
        return None
    parts = val.split("/")
    if len(parts) != 2:
        raise ValueError(f"bad light_rate value {val!r}")
    count = _parse_int(parts[0].strip(), 1)
    window = _parse_pos_duration(parts[1], 1)
    return (count, window)


def _valid_cpu_spec(spec: str) -> bool:
    if not _CPU_LIST_RE.match(spec):
        return False
    for part in spec.split(","):
        if "-" in part:
            lo_s, hi_s = part.split("-", 1)
            if int(lo_s) > int(hi_s):
                return False
    return True


@dataclass
class BoxConfig:
    """Configuration of one compute box."""

    name: str
    ssh: str
    hosts: list[str]
    cls: str
    tags: list[str]
    slots: int = 2
    mode: str = "off"
    mode_until: float | None = None
    mode_note: str = ""
    os: str = "linux"
    threads: int | None = None
    perf_epoch: str = ""
    light_max: int = 3
    light_rate_count: int | None = None
    light_rate_window: int | None = None
    light_rate_disabled: bool = False
    max_est_shared: int = 43200
    max_est_exclusive: int = 10800
    max_slots_per_agent: int | None = None
    max_queued_per_agent: int | None = None
    max_exclusive_per_agent: int | None = None
    transport: str = "ssh"
    copy_tool: str = "rsync"
    preserve_cwd: bool = False
    cgroup_slice: str = ""
    slot_cpus: list[str] = field(default_factory=list)
    slot_cpu_quota: str = ""
    light_cpus: str = ""
    light_cpu_quota: str = ""
    path: Path | None = None
    problems: list[str] = field(default_factory=list)
    extra: dict[str, str] = field(default_factory=dict)

    def max_est(self, kind: str) -> int:
        """Return the maximum estimate in seconds for the given job kind."""
        if kind == "shared":
            return self.max_est_shared
        if kind == "exclusive":
            return self.max_est_exclusive
        raise ValueError(f"unknown job kind: {kind!r}")

    def effective_light_rate(self, qconf: QueueConfig) -> tuple[int, int] | None:
        """Return (count, window_s) for light jobs on this box, or None when disabled."""
        if self.light_rate_disabled:
            return None
        if self.light_rate_count is not None and self.light_rate_window is not None:
            return (self.light_rate_count, self.light_rate_window)
        return (qconf.light_rate_count, qconf.light_rate_window)

    def effective_max_slots(self, qconf: QueueConfig) -> int:
        """Return the per-agent shared slot limit for this box."""
        if self.max_slots_per_agent is not None:
            return self.max_slots_per_agent
        return qconf.max_slots_per_agent

    def effective_max_queued(self, qconf: QueueConfig) -> int:
        """Return the per-agent queued request limit for this box."""
        if self.max_queued_per_agent is not None:
            return self.max_queued_per_agent
        return qconf.max_queued_per_agent

    def effective_max_exclusive(self, qconf: QueueConfig) -> int:
        """Return the per-agent exclusive request limit for this box."""
        if self.max_exclusive_per_agent is not None:
            return self.max_exclusive_per_agent
        return qconf.max_exclusive_per_agent


@dataclass
class QueueConfig:
    """Global queue configuration from queue.conf."""

    grace_factor: float = 0.25
    grace_min: int = 600
    freeze_window: int = 900
    overrun_step: float = 0.10
    overrun_min: int = 120
    stop_margin: int = 95
    require_est: str = "warn"
    local_guard: str = "off"
    local_box: str = ""
    owner_commands: list[str] = field(default_factory=list)
    local_guard_exempt: list[str] = field(default_factory=list)
    local_guard_eval_exempt: list[str] = field(default_factory=list)
    default_est_shared: int = 3600
    default_est_exclusive: int = 3600
    max_slots_per_agent: int = 2
    max_queued_per_agent: int = 4
    max_exclusive_per_agent: int = 1
    heartbeat_timeout: int = 60
    light_timeout: int = 60
    light_rate_count: int = 20
    light_rate_window: int = 600
    copy_timeout: int = 1800
    copy_max: int = 2
    tombstone_keep: int = 3600
    extra: dict[str, str] = field(default_factory=dict)

    def hard_s(self, est_s: int) -> int:
        """Return the hard limit in seconds for est_s."""
        return est_s + max(round(est_s * self.grace_factor), self.grace_min)


def _load_one_box(path: Path) -> BoxConfig:
    name = path.stem
    kv, problems = _parse_kv_file(path)

    transport = "ssh"
    if "transport" in kv:
        if kv["transport"] in _VALID_TRANSPORTS:
            transport = kv["transport"]
        else:
            problems.append(f"{name}: unknown transport {kv['transport']!r}")

    raw_ssh = kv.get("ssh", "")
    if raw_ssh:
        ssh = raw_ssh
    else:
        ssh = name
        if transport == "ssh":
            problems.append(f"{name}: ssh key is absent")

    if "hosts" in kv:
        hosts = _split_list(kv["hosts"])
    else:
        hosts = [ssh] if ssh == name else [ssh, name]

    cls = name
    if "class" in kv and kv["class"]:
        if any(ch.isspace() for ch in kv["class"]):
            problems.append(f"{name}: bad class value {kv['class']!r}")
        else:
            cls = kv["class"]

    tags = _split_list(kv["tags"]) if "tags" in kv else []

    slots = 2
    if "slots" in kv:
        try:
            slots = _parse_int(kv["slots"], 1)
        except ValueError:
            problems.append(f"{name}: bad slots value {kv['slots']!r}")

    mode = "off"
    if "mode" in kv:
        if kv["mode"] in _VALID_MODES:
            mode = kv["mode"]
        else:
            problems.append(f"{name}: unknown mode {kv['mode']!r}")

    mode_until: float | None = None
    if "mode_until" in kv and kv["mode_until"]:
        try:
            mode_until = parse_iso(kv["mode_until"])
        except ValueError:
            problems.append(f"{name}: bad mode_until value {kv['mode_until']!r}")

    mode_note = kv.get("mode_note", "")

    box_os = "linux"
    if "os" in kv:
        if kv["os"] in _VALID_OS:
            box_os = kv["os"]
        else:
            problems.append(f"{name}: unknown os {kv['os']!r}")

    threads: int | None = None
    if "threads" in kv and kv["threads"]:
        try:
            threads = _parse_int(kv["threads"], 1)
        except ValueError:
            problems.append(f"{name}: bad threads value {kv['threads']!r}")

    perf_epoch = kv.get("perf_epoch", "")

    light_max = 3
    if "light_max" in kv:
        try:
            light_max = _parse_int(kv["light_max"], 0)
        except ValueError:
            problems.append(f"{name}: bad light_max value {kv['light_max']!r}")

    light_rate_count: int | None = None
    light_rate_window: int | None = None
    light_rate_disabled = False
    if "light_rate" in kv and kv["light_rate"]:
        try:
            parsed_rate = _parse_light_rate(kv["light_rate"])
            if parsed_rate is None:
                light_rate_disabled = True
            else:
                light_rate_count, light_rate_window = parsed_rate
        except ValueError:
            problems.append(f"{name}: bad light_rate value {kv['light_rate']!r}")

    max_est_shared = 43200
    if "max_est_shared" in kv:
        try:
            max_est_shared = _parse_pos_duration(kv["max_est_shared"], 1)
        except ValueError:
            problems.append(
                f"{name}: bad max_est_shared value {kv['max_est_shared']!r}"
            )

    max_est_exclusive = 10800
    if "max_est_exclusive" in kv:
        try:
            max_est_exclusive = _parse_pos_duration(kv["max_est_exclusive"], 1)
        except ValueError:
            problems.append(
                f"{name}: bad max_est_exclusive value {kv['max_est_exclusive']!r}"
            )

    max_slots_per_agent: int | None = None
    if "max_slots_per_agent" in kv and kv["max_slots_per_agent"]:
        try:
            max_slots_per_agent = _parse_int(kv["max_slots_per_agent"], 1)
        except ValueError:
            problems.append(
                f"{name}: bad max_slots_per_agent value {kv['max_slots_per_agent']!r}"
            )

    max_queued_per_agent: int | None = None
    if "max_queued_per_agent" in kv and kv["max_queued_per_agent"]:
        try:
            max_queued_per_agent = _parse_int(kv["max_queued_per_agent"], 1)
        except ValueError:
            problems.append(
                f"{name}: bad max_queued_per_agent value {kv['max_queued_per_agent']!r}"
            )

    max_exclusive_per_agent: int | None = None
    if "max_exclusive_per_agent" in kv and kv["max_exclusive_per_agent"]:
        try:
            max_exclusive_per_agent = _parse_int(kv["max_exclusive_per_agent"], 1)
        except ValueError:
            problems.append(
                f"{name}: bad max_exclusive_per_agent value {kv['max_exclusive_per_agent']!r}"
            )

    copy_tool = "rsync"
    if "copy_tool" in kv:
        if kv["copy_tool"] in _VALID_COPY_TOOLS:
            copy_tool = kv["copy_tool"]
        else:
            problems.append(f"{name}: unknown copy_tool {kv['copy_tool']!r}")

    preserve_cwd = False
    if "preserve_cwd" in kv and kv["preserve_cwd"]:
        try:
            preserve_cwd = _parse_bool(kv["preserve_cwd"])
        except ValueError:
            problems.append(
                f"{name}: bad preserve_cwd value {kv['preserve_cwd']!r}"
            )

    cgroup_slice = ""
    if "cgroup_slice" in kv and kv["cgroup_slice"]:
        raw_slice = kv["cgroup_slice"].strip()
        if _SLICE_RE.match(raw_slice):
            cgroup_slice = raw_slice
        else:
            problems.append(f"{name}: bad cgroup_slice value {raw_slice!r}")

    slot_cpus: list[str] = []
    if "slot_cpus" in kv and kv["slot_cpus"]:
        parts = [item.strip() for item in kv["slot_cpus"].split(";")]
        if not parts or any(not _valid_cpu_spec(item) for item in parts):
            problems.append(f"{name}: bad slot_cpus value {kv['slot_cpus']!r}")
        else:
            slot_cpus = parts

    slot_cpu_quota = ""
    if "slot_cpu_quota" in kv and kv["slot_cpu_quota"]:
        raw_quota = kv["slot_cpu_quota"].strip()
        if _CPU_QUOTA_RE.match(raw_quota):
            slot_cpu_quota = raw_quota
        else:
            problems.append(f"{name}: bad slot_cpu_quota value {raw_quota!r}")

    light_cpus = ""
    if "light_cpus" in kv and kv["light_cpus"]:
        raw_lcpus = kv["light_cpus"].strip()
        if _valid_cpu_spec(raw_lcpus):
            light_cpus = raw_lcpus
        else:
            problems.append(f"{name}: bad light_cpus value {raw_lcpus!r}")

    light_cpu_quota = ""
    if "light_cpu_quota" in kv and kv["light_cpu_quota"]:
        raw_lquota = kv["light_cpu_quota"].strip()
        if _CPU_QUOTA_RE.match(raw_lquota):
            light_cpu_quota = raw_lquota
        else:
            problems.append(f"{name}: bad light_cpu_quota value {raw_lquota!r}")

    known = {
        "ssh",
        "hosts",
        "class",
        "tags",
        "slots",
        "mode",
        "mode_until",
        "mode_note",
        "os",
        "threads",
        "perf_epoch",
        "light_max",
        "light_rate",
        "max_est_shared",
        "max_est_exclusive",
        "max_slots_per_agent",
        "max_queued_per_agent",
        "max_exclusive_per_agent",
        "transport",
        "copy_tool",
        "preserve_cwd",
        "cgroup_slice",
        "slot_cpus",
        "slot_cpu_quota",
        "light_cpus",
        "light_cpu_quota",
    }
    extra = {k: v for k, v in kv.items() if k not in known}

    return BoxConfig(
        name=name,
        ssh=ssh,
        hosts=hosts,
        cls=cls,
        tags=tags,
        slots=slots,
        mode=mode,
        mode_until=mode_until,
        mode_note=mode_note,
        os=box_os,
        threads=threads,
        perf_epoch=perf_epoch,
        light_max=light_max,
        light_rate_count=light_rate_count,
        light_rate_window=light_rate_window,
        light_rate_disabled=light_rate_disabled,
        max_est_shared=max_est_shared,
        max_est_exclusive=max_est_exclusive,
        max_slots_per_agent=max_slots_per_agent,
        max_queued_per_agent=max_queued_per_agent,
        max_exclusive_per_agent=max_exclusive_per_agent,
        transport=transport,
        copy_tool=copy_tool,
        preserve_cwd=preserve_cwd,
        cgroup_slice=cgroup_slice,
        slot_cpus=slot_cpus,
        slot_cpu_quota=slot_cpu_quota,
        light_cpus=light_cpus,
        light_cpu_quota=light_cpu_quota,
        path=path,
        problems=problems,
        extra=extra,
    )


def load_boxes(conf_dir: Path) -> dict[str, BoxConfig]:
    """Load all box config files from conf_dir, sorted by box name."""
    if not conf_dir.exists():
        return {}
    files = sorted(
        (
            p
            for p in conf_dir.glob("*.conf")
            if p.is_file() and p.name != "queue.conf"
        ),
        key=lambda p: p.stem,
    )
    return {p.stem: _load_one_box(p) for p in files}


def _warn_queue(message: str) -> None:
    print(f"box: queue.conf: {message}", file=sys.stderr)


def load_queue_config(conf_dir: Path) -> QueueConfig:
    """Load queue.conf from conf_dir, or return the default QueueConfig."""
    path = conf_dir / "queue.conf"
    cfg = QueueConfig()
    if not path.is_file():
        return cfg

    kv, problems = _parse_kv_file(path)
    for problem in problems:
        _warn_queue(problem)

    float_fields: list[tuple[str, float, bool]] = [
        ("grace_factor", 0.0, False),
        ("overrun_step", 0.0, True),
    ]
    for key, minimum, strict in float_fields:
        if key in kv:
            try:
                setattr(cfg, key, _parse_float(kv[key], minimum, strict=strict))
            except ValueError:
                _warn_queue(f"bad {key} value {kv[key]!r}")

    dur_fields: list[tuple[str, int]] = [
        ("grace_min", 0),
        ("freeze_window", 0),
        ("overrun_min", 1),
        ("stop_margin", 0),
        ("default_est_shared", 1),
        ("default_est_exclusive", 1),
        ("heartbeat_timeout", 1),
        ("light_timeout", 1),
        ("copy_timeout", 1),
        ("tombstone_keep", 0),
    ]
    for key, minimum in dur_fields:
        if key in kv:
            try:
                setattr(cfg, key, _parse_pos_duration(kv[key], minimum))
            except ValueError:
                _warn_queue(f"bad {key} value {kv[key]!r}")

    int_fields: list[tuple[str, int]] = [
        ("max_slots_per_agent", 1),
        ("max_queued_per_agent", 1),
        ("max_exclusive_per_agent", 1),
        ("copy_max", 1),
    ]
    for key, minimum in int_fields:
        if key in kv:
            try:
                setattr(cfg, key, _parse_int(kv[key], minimum))
            except ValueError:
                _warn_queue(f"bad {key} value {kv[key]!r}")

    if "require_est" in kv:
        if kv["require_est"] in _VALID_REQUIRE_EST:
            cfg.require_est = kv["require_est"]
        else:
            _warn_queue(f"unknown require_est value {kv['require_est']!r}")

    if "local_guard" in kv:
        if kv["local_guard"] in _VALID_LOCAL_GUARDS:
            cfg.local_guard = kv["local_guard"]
        else:
            _warn_queue(f"unknown local_guard value {kv['local_guard']!r}")

    if "local_box" in kv and kv["local_box"]:
        if any(ch.isspace() for ch in kv["local_box"]):
            _warn_queue(f"bad local_box value {kv['local_box']!r}")
        else:
            cfg.local_box = kv["local_box"]

    if "owner_commands" in kv:
        cfg.owner_commands = _split_list(kv["owner_commands"])

    if "local_guard_exempt" in kv:
        cfg.local_guard_exempt = _split_list(kv["local_guard_exempt"])

    if "local_guard_eval_exempt" in kv:
        cfg.local_guard_eval_exempt = _split_list(kv["local_guard_eval_exempt"])

    if "light_rate" in kv:
        parts = kv["light_rate"].split("/")
        if len(parts) != 2:
            _warn_queue(f"bad light_rate value {kv['light_rate']!r}")
        else:
            try:
                count = _parse_int(parts[0].strip(), 1)
                window = _parse_pos_duration(parts[1], 1)
                cfg.light_rate_count = count
                cfg.light_rate_window = window
            except ValueError:
                _warn_queue(f"bad light_rate value {kv['light_rate']!r}")

    known = {
        "grace_factor",
        "grace_min",
        "freeze_window",
        "overrun_step",
        "overrun_min",
        "stop_margin",
        "require_est",
        "local_guard",
        "local_box",
        "owner_commands",
        "local_guard_exempt",
        "local_guard_eval_exempt",
        "default_est_shared",
        "default_est_exclusive",
        "max_slots_per_agent",
        "max_queued_per_agent",
        "max_exclusive_per_agent",
        "heartbeat_timeout",
        "light_timeout",
        "light_rate",
        "copy_timeout",
        "copy_max",
        "tombstone_keep",
    }
    cfg.extra = {k: v for k, v in kv.items() if k not in known}
    return cfg


def host_names(boxes: dict[str, BoxConfig]) -> dict[str, list[str]]:
    """Map each host name, box name, and ssh value to its sorted box list."""
    mapping: dict[str, set[str]] = {}
    for box_name, cfg in boxes.items():
        names = set(cfg.hosts)
        names.add(cfg.name)
        if cfg.ssh:
            names.add(cfg.ssh)
        for host in names:
            mapping.setdefault(host, set()).add(box_name)
    return {host: sorted(names) for host, names in sorted(mapping.items())}


def check_boxes(boxes: dict[str, BoxConfig]) -> list[str]:
    """Return all config problems across boxes."""
    issues: list[str] = []
    for box_name in sorted(boxes):
        cfg = boxes[box_name]
        issues.extend(cfg.problems)
        if cfg.ssh and cfg.ssh not in cfg.hosts:
            issues.append(f"{box_name}: ssh value '{cfg.ssh}' is not in hosts")
        if cfg.slot_cpus and len(cfg.slot_cpus) < cfg.slots:
            issues.append(
                f"{box_name}: slot_cpus has {len(cfg.slot_cpus)} entries for {cfg.slots} slots"
            )

    for host, box_list in host_names(boxes).items():
        if len(box_list) > 1:
            joined = ", ".join(box_list)
            issues.append(f"host name '{host}' is in more than one box: {joined}")
    return issues


def _join_or(items: list[str]) -> str:
    if len(items) == 1:
        return items[0]
    return f"{', '.join(items[:-1])} or {items[-1]}"


def resolve_box(name: str, boxes: dict[str, BoxConfig]) -> str:
    """Resolve a box name or unique host alias to a canonical box name."""
    mapping = host_names(boxes)
    if name in mapping:
        matches = mapping[name]
        if len(matches) == 1:
            return matches[0]
        joined = ", ".join(matches)
        raise BoxError(EX_USAGE, f"'{name}' names more than one box: {joined}")

    cls_boxes = sorted(b for b, cfg in boxes.items() if cfg.cls == name)
    if cls_boxes:
        choices = _join_or(cls_boxes)
        raise BoxError(
            EX_USAGE,
            f"'{name}' is not a box; use @{name} for any box of class {name}, or {choices}",
        )

    known = ", ".join(sorted(boxes))
    raise BoxError(EX_USAGE, f"unknown box '{name}' (known: {known})")


def candidates(target: Target, boxes: dict[str, BoxConfig]) -> list[str]:
    """Return sorted box names that match target, without a mode check."""
    req_tags = set(target.tags)
    matched: list[str] = []
    for name in sorted(boxes):
        cfg = boxes[name]
        if target.boxes is not None and name not in target.boxes:
            continue
        if target.cls is not None and cfg.cls != target.cls:
            continue
        if not req_tags.issubset(cfg.tags):
            continue
        matched.append(name)
    return matched


def drain_message(names: list[str], boxes: dict[str, BoxConfig]) -> str:
    """Return the refusal text for new work on boxes in drain mode."""
    if not names:
        raise ValueError("names must not be empty")
    if len(names) == 1:
        name = names[0]
        box = boxes.get(name)
        note = box.mode_note if box is not None else ""
        if note:
            return (
                f"{name} is draining for maintenance ({note}); "
                "it takes no new jobs; use a different box"
            )
        return (
            f"{name} is draining for maintenance; "
            "it takes no new jobs; use a different box"
        )
    parts: list[str] = []
    for name in names:
        box = boxes.get(name)
        note = box.mode_note if box is not None else ""
        parts.append(f"{name} ({note})" if note else name)
    joined = ", ".join(parts)
    return (
        f"{joined} are draining for maintenance; "
        "they take no new jobs; use a different box"
    )


def drain_refusal(target: Target, boxes: dict[str, BoxConfig]) -> str | None:
    """Return the refusal text when each candidate box of target is in drain mode."""
    cands = candidates(target, boxes)
    if not cands:
        return None
    if any(boxes[name].mode != "drain" for name in cands):
        return None
    return drain_message(cands, boxes)


def resolve_target(
    positional: str | None,
    any_list: list[str] | None,
    tags: list[str],
    boxes: dict[str, BoxConfig],
) -> Target:
    """Resolve CLI target arguments into a validated Target."""
    if positional is not None and any_list is not None:
        raise BoxError(EX_USAGE, "cannot use both a positional target and --any")

    if any(not tag for tag in tags):
        raise BoxError(EX_USAGE, "tag must not be empty")
    clean_tags = sorted(set(tags))

    if positional is None and any_list is None and not clean_tags:
        raise BoxError(
            EX_USAGE, "no target: give a box, @class, --any, or --tag"
        )

    if positional is not None:
        if positional.startswith("@"):
            cls_name = positional[1:]
            known_classes = sorted({cfg.cls for cfg in boxes.values()})
            if not cls_name or cls_name not in known_classes:
                known = ", ".join(known_classes)
                raise BoxError(
                    EX_USAGE, f"unknown class '{cls_name}' (known: {known})"
                )
            target = Target(cls=cls_name, tags=clean_tags)
        else:
            box_name = resolve_box(positional, boxes)
            target = Target(boxes=[box_name], tags=clean_tags)
    elif any_list is not None:
        if not any_list:
            raise BoxError(EX_USAGE, "--any needs at least one box")
        resolved: list[str] = []
        for item in any_list:
            box_name = resolve_box(item, boxes)
            if box_name not in resolved:
                resolved.append(box_name)
        target = Target(boxes=resolved, tags=clean_tags)
    else:
        target = Target(tags=clean_tags)

    if not candidates(target, boxes):
        raise BoxError(EX_USAGE, f"no box matches {target.text()}")
    return target


def set_box_keys(conf_dir: Path, box: str, **keys: str | None) -> None:
    """Update or remove keys in <box>.conf atomically."""
    for key, val in keys.items():
        if val is not None and ("\n" in val or "\r" in val):
            raise ValueError(f"value for {key!r} must not contain a newline")

    path = conf_dir / f"{box}.conf"
    mode = stat.S_IMODE(path.stat().st_mode)
    lines = path.read_text(encoding="utf-8").splitlines()

    handled: set[str] = set()
    out_lines: list[str] = []
    for raw_line in lines:
        stripped = raw_line.strip()
        if not stripped or stripped.startswith("#"):
            out_lines.append(raw_line)
            continue
        cleaned = _strip_comment(raw_line)
        if "=" not in cleaned:
            out_lines.append(raw_line)
            continue
        line_key = cleaned.split("=", 1)[0].strip()
        if line_key in keys and line_key not in handled:
            handled.add(line_key)
            new_val = keys[line_key]
            if new_val is not None:
                out_lines.append(f"{line_key}={new_val}")
        else:
            out_lines.append(raw_line)

    for key, val in keys.items():
        if key not in handled and val is not None:
            out_lines.append(f"{key}={val}")

    content = "\n".join(out_lines) + ("\n" if out_lines else "")

    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=conf_dir,
            prefix=f".{box}.conf.",
            suffix=".tmp",
            delete=False,
        ) as tmp_file:
            tmp_path = Path(tmp_file.name)
            tmp_file.write(content)
            tmp_file.flush()
            os.fsync(tmp_file.fileno())
        os.chmod(tmp_path, mode)
        os.replace(tmp_path, path)
        tmp_path = None
    finally:
        if tmp_path is not None and tmp_path.exists():
            tmp_path.unlink()
