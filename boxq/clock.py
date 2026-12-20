"""Queue clock and local time format helpers."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
import math
import os
import time


class Clock:
    """Real or scaled clock for queue time."""

    def __init__(self, scale: float = 1.0, epoch: float | None = None) -> None:
        if not math.isfinite(scale) or scale <= 0:
            raise ValueError(f"clock scale must be positive: {scale!r}")
        if epoch is not None and not math.isfinite(epoch):
            raise ValueError(f"clock epoch must be finite: {epoch!r}")
        if scale != 1.0 and epoch is None:
            raise ValueError("set clock epoch when scale is not 1")

        self.scale: float = float(scale)
        self._epoch: float | None = None if epoch is None else float(epoch)

    def now(self) -> float:
        """Return queue time in epoch seconds."""
        if self.scale == 1.0:
            return time.time()
        assert self._epoch is not None
        return self._epoch + (time.time() - self._epoch) * self.scale

    def sleep(self, duration: float) -> None:
        """Sleep for duration queue seconds."""
        if duration <= 0:
            return
        time.sleep(duration / self.scale)

    def real(self, duration: float) -> float:
        """Convert duration queue seconds to real seconds."""
        return duration / self.scale

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> Clock:
        """Build a Clock from BOX_CLOCK_SCALE and BOX_CLOCK_EPOCH."""
        source = os.environ if env is None else env
        raw_scale = source.get("BOX_CLOCK_SCALE")
        raw_epoch = source.get("BOX_CLOCK_EPOCH")

        scale = 1.0
        if raw_scale:
            try:
                scale = float(raw_scale)
            except ValueError as err:
                raise ValueError(f"bad BOX_CLOCK_SCALE: {raw_scale!r}") from err

        epoch: float | None = None
        if raw_epoch:
            try:
                epoch = float(raw_epoch)
            except ValueError as err:
                raise ValueError(f"bad BOX_CLOCK_EPOCH: {raw_epoch!r}") from err

        return cls(scale=scale, epoch=epoch)


class FakeClock(Clock):
    """Manual clock for unit tests."""

    def __init__(self, start: float = 1_800_000_000.0, scale: float = 1.0) -> None:
        super().__init__(scale=scale, epoch=start)
        self._now: float = float(start)

    def now(self) -> float:
        """Return the internal test time."""
        return self._now

    def advance(self, duration: float) -> None:
        """Add duration seconds to the internal time."""
        self._now += duration

    def sleep(self, duration: float) -> None:
        """Advance the internal time without a real sleep."""
        if duration <= 0:
            return
        self.advance(duration)


def iso(t: float) -> str:
    """Format epoch seconds as local ISO text with UTC offset."""
    return datetime.fromtimestamp(t).astimezone().isoformat(timespec="seconds")


def parse_iso(text: str) -> float:
    """Parse ISO text into epoch seconds; local time if no offset."""
    dt = datetime.fromisoformat(text.strip())
    if dt.tzinfo is None:
        dt = dt.astimezone()
    return dt.timestamp()


def hhmm(t: float) -> str:
    """Format epoch seconds as local HH:MM text."""
    return datetime.fromtimestamp(t).astimezone().strftime("%H:%M")


def hhmmss(t: float) -> str:
    """Format epoch seconds as local HH:MM:SS text."""
    return datetime.fromtimestamp(t).astimezone().strftime("%H:%M:%S")
