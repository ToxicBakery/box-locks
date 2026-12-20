"""Duration text parser and formatter."""

from __future__ import annotations

from decimal import Decimal, ROUND_HALF_UP
import math
import re

_BARE_UNITS: dict[str, int] = {
    "s": 1,
    "m": 60,
}

_UNIT_SECONDS: dict[str, int] = {
    "d": 86400,
    "h": 3600,
    "m": 60,
    "s": 1,
}

_UNIT_ORDER: dict[str, int] = {
    "d": 0,
    "h": 1,
    "m": 2,
    "s": 3,
}

_NUMBER_RE = re.compile(r"\d+(?:\.\d+)?")
_PART_RE = re.compile(r"(\d+(?:\.\d+)?)([a-z]+)")


def _round_half_up(value: Decimal) -> int:
    """Round a non-negative Decimal to the nearest whole integer (half up)."""
    return int(value.to_integral_value(rounding=ROUND_HALF_UP))


def parse_duration(text: str, bare_unit: str, allow_inf: bool = False) -> int | None:
    """Parse a duration text into whole seconds, or None for inf."""
    if bare_unit not in _BARE_UNITS:
        raise ValueError(f"bare_unit must be 's' or 'm', not {bare_unit!r}")

    raw = text.strip().lower()
    if not raw:
        raise ValueError("duration text is empty")

    if raw == "inf":
        if allow_inf:
            return None
        raise ValueError("inf is not valid when allow_inf is false")

    if raw.startswith("-"):
        raise ValueError(f"duration must not be negative: {text!r}")

    if _NUMBER_RE.fullmatch(raw):
        total = Decimal(raw) * _BARE_UNITS[bare_unit]
        return _round_half_up(total)

    pos = 0
    prev_rank = -1
    total = Decimal(0)

    for match in _PART_RE.finditer(raw):
        if match.start() != pos:
            raise ValueError(f"invalid duration: {text!r}")
        pos = match.end()

        num_text, unit = match.group(1), match.group(2)
        if unit not in _UNIT_SECONDS:
            raise ValueError(f"unknown duration unit {unit!r} in {text!r}")

        rank = _UNIT_ORDER[unit]
        if rank == prev_rank:
            raise ValueError(f"repeated duration unit {unit!r} in {text!r}")
        if rank < prev_rank:
            raise ValueError(f"wrong unit order in duration: {text!r}")
        prev_rank = rank

        total += Decimal(num_text) * _UNIT_SECONDS[unit]

    if pos != len(raw) or prev_rank == -1:
        raise ValueError(f"invalid duration: {text!r}")

    return _round_half_up(total)


def format_duration(seconds: float) -> str:
    """Format a duration in seconds as compact text."""
    if not math.isfinite(seconds):
        raise ValueError(f"duration must be finite: {seconds!r}")

    total = _round_half_up(Decimal(str(abs(seconds))))
    if total == 0:
        return "0s"

    sign = "-" if seconds < 0 else ""
    if total < 60:
        return f"{sign}{total}s"

    hours, rem = divmod(total, 3600)
    minutes, secs = divmod(rem, 60)

    parts: list[str] = []
    if hours:
        parts.append(f"{hours}h")
    if minutes:
        parts.append(f"{minutes}m")
    if secs:
        parts.append(f"{secs}s")
    return f"{sign}{''.join(parts)}"
