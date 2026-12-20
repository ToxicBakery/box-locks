"""Build remote wrapper commands for local and ssh boxes."""

from __future__ import annotations

from collections.abc import Sequence
import math
from pathlib import Path
import re
import shlex

from boxq.config import BoxConfig

WRAPPER: Path = Path(__file__).resolve().with_name("remote_wrap.sh")

_ENV_KEY_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_QUOTA_PCT_RE = re.compile(r"^([1-9]\d*)%$")


def _format_seconds(value: float) -> str:
    """Format a non-negative duration in seconds with up to 3 decimals."""
    if isinstance(value, bool) or not math.isfinite(value) or value < 0:
        raise ValueError(f"bad seconds value: {value!r}")
    if value == 0:
        return "0"
    text = f"{value:.3f}".rstrip("0").rstrip(".")
    if text == "0":
        return "0.001"
    return text


def parse_cpu_list(spec: str) -> list[int]:
    """Expand a Linux CPU list (for example '0-3,24-27') into sorted unique IDs."""
    cpus: set[int] = set()
    for part in spec.split(","):
        item = part.strip()
        if not item:
            continue
        if "-" in item:
            lo_s, hi_s = item.split("-", 1)
            lo = int(lo_s)
            hi = int(hi_s)
            if lo > hi:
                raise ValueError(f"bad cpu range: {item!r}")
            cpus.update(range(lo, hi + 1))
        else:
            cpus.add(int(item))
    return sorted(cpus)


def format_cpu_list(cpus: Sequence[int]) -> str:
    """Format CPU IDs as a compact sorted Linux CPU range string."""
    ordered = sorted(set(cpus))
    if not ordered:
        return ""
    ranges: list[str] = []
    start = ordered[0]
    prev = ordered[0]
    for cpu in ordered[1:]:
        if cpu == prev + 1:
            prev = cpu
            continue
        ranges.append(f"{start}-{prev}" if start != prev else str(start))
        start = cpu
        prev = cpu
    ranges.append(f"{start}-{prev}" if start != prev else str(start))
    return ",".join(ranges)


def scale_cpu_quota(quota: str, count: int) -> str:
    """Scale a percentage CPUQuota by count, or keep 'infinity'."""
    if not quota or quota == "infinity" or count <= 1:
        return quota
    match = _QUOTA_PCT_RE.match(quota)
    if match is None:
        return quota
    return f"{int(match.group(1)) * count}%"


def slot_resources(
    box: BoxConfig,
    slots: Sequence[int] | None,
    *,
    light: bool = False,
) -> tuple[str | None, str | None, int | None]:
    """Return (cpus_spec, cpu_quota, thread_count) for a job on box."""
    if light:
        cpus_spec: str | None = None
        if box.light_cpus:
            cpus_spec = format_cpu_list(parse_cpu_list(box.light_cpus))
        elif box.slot_cpus:
            all_cpus: list[int] = []
            for entry in box.slot_cpus[: box.slots]:
                all_cpus.extend(parse_cpu_list(entry))
            if all_cpus:
                cpus_spec = format_cpu_list(all_cpus)
        quota = box.light_cpu_quota or box.slot_cpu_quota or None
        threads: int | None = None
        if quota:
            match = _QUOTA_PCT_RE.match(quota)
            if match is not None:
                threads = max(1, int(match.group(1)) // 100)
        if threads is None and cpus_spec:
            threads = len(parse_cpu_list(cpus_spec))
        return (cpus_spec, quota, threads)

    slot_list = list(slots) if slots else []
    cpus_spec = None
    if box.slot_cpus and slot_list:
        merged: list[int] = []
        for slot_num in slot_list:
            idx = slot_num - 1
            if 0 <= idx < len(box.slot_cpus):
                merged.extend(parse_cpu_list(box.slot_cpus[idx]))
        if merged:
            cpus_spec = format_cpu_list(merged)

    quota = (
        scale_cpu_quota(box.slot_cpu_quota, max(1, len(slot_list)))
        if box.slot_cpu_quota
        else None
    )
    threads = len(parse_cpu_list(cpus_spec)) if cpus_spec else None
    if threads is None and quota:
        match = _QUOTA_PCT_RE.match(quota)
        if match is not None:
            threads = max(1, int(match.group(1)) // 100)
    return (cpus_spec, quota, threads)


def env_prefix(env: dict[str, str]) -> str:
    """Return the export prefix for env, or empty text for an empty dict."""
    if not env:
        return ""
    parts: list[str] = []
    for key, val in env.items():
        if not _ENV_KEY_RE.match(key):
            raise ValueError(f"bad environment key: {key!r}")
        parts.append(f"{key}={shlex.quote(val)}")
    return "export " + " ".join(parts) + "; "


def job_env(
    box_name: str,
    request_id: str,
    est_s: int,
    hard_s: int,
    *,
    slots: Sequence[int] | str | None = None,
    cpus: str | None = None,
    threads: int | None = None,
) -> dict[str, str]:
    """Return the standard environment dict for a remote job."""
    env = {
        "BOX_NAME": box_name,
        "BOX_REQUEST_ID": request_id,
        "BOX_EST_S": str(est_s),
        "BOX_HARD_S": str(hard_s),
    }
    if slots is not None:
        if isinstance(slots, str):
            env["BOX_SLOTS"] = slots
        else:
            env["BOX_SLOTS"] = ",".join(str(num) for num in slots)
    if cpus:
        env["BOX_CPUS"] = cpus
    if threads is not None:
        env["BOX_THREADS"] = str(threads)
    return env


def _cgroup_shell_prefix(
    slice_name: str,
    cpus: str | None,
    cpu_quota: str | None,
) -> str:
    """Build the shell prefix that runs the command inside a user systemd scope."""
    parts = [
        'export XDG_RUNTIME_DIR="${XDG_RUNTIME_DIR:-/run/user/$(id -u)}"',
        f"_box_cg=(--user --scope --quiet --slice={shlex.quote(slice_name)})",
    ]
    if cpu_quota:
        parts.append(f"_box_cg+=(-p {shlex.quote(f'CPUQuota={cpu_quota}')})")
    if cpus:
        parts.append(
            'if grep -qw cpuset "/sys/fs/cgroup/user.slice/user-$(id -u).slice/'
            'user@$(id -u).service/cgroup.controllers" 2>/dev/null; then '
            f"_box_cg+=(-p {shlex.quote(f'AllowedCPUs={cpus}')}); fi"
        )
    exec_cmd = 'exec systemd-run "${_box_cg[@]}" -- '
    if cpus:
        exec_cmd += f"taskset -c {shlex.quote(cpus)} "
    return "; ".join(parts) + "; " + exec_cmd


def remote_command(
    box: BoxConfig,
    cmd: str,
    env: dict[str, str],
    hard_real_s: float,
    kill_delay_s: float = 60,
    eof_delay_s: float = 30,
    *,
    cwd: str | None = None,
    cpus: str | None = None,
    cpu_quota: str | None = None,
) -> list[str]:
    """Build the command argv to run cmd on box through the wrapper."""
    h_text = _format_seconds(hard_real_s)
    k_text = _format_seconds(kill_delay_s)
    e_text = _format_seconds(eof_delay_s)
    cwd_prefix = f"cd -- {shlex.quote(cwd)} || exit 64; " if cwd else ""
    cmd2 = env_prefix(env) + cwd_prefix + cmd

    if box.transport == "local":
        base_argv = ["bash", str(WRAPPER), h_text, k_text, e_text, cmd2]
        if box.cgroup_slice:
            prefix = _cgroup_shell_prefix(box.cgroup_slice, cpus, cpu_quota)
            inner = " ".join(shlex.quote(tok) for tok in base_argv)
            return ["bash", "-c", prefix + inner]
        if cpus:
            return ["taskset", "-c", cpus, *base_argv]
        return base_argv

    if box.transport == "ssh":
        wrapper_text = WRAPPER.read_text(encoding="utf-8")
        inner = (
            "bash -c "
            + shlex.quote(wrapper_text)
            + " boxwrap "
            + h_text
            + " "
            + k_text
            + " "
            + e_text
            + " "
            + shlex.quote(cmd2)
        )
        if box.cgroup_slice:
            remote = _cgroup_shell_prefix(box.cgroup_slice, cpus, cpu_quota) + inner
        elif cpus:
            remote = f"taskset -c {shlex.quote(cpus)} " + inner
        else:
            remote = inner
        return [
            "ssh",
            "-o",
            "BatchMode=yes",
            "-o",
            "ServerAliveInterval=30",
            "-o",
            "ServerAliveCountMax=6",
            box.ssh,
            remote,
        ]

    raise ValueError(f"unknown transport: {box.transport!r}")
