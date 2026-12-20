"""Append-only job history store in history.jsonl."""

from __future__ import annotations

import fcntl
import json
import math
import os
from pathlib import Path
import statistics
from typing import Any


def _is_number(value: Any) -> bool:
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(value)
    )


class History:
    """Locked JSON Lines history log for finished jobs."""

    def __init__(self, state_dir: Path) -> None:
        self.state_dir = state_dir
        self.path = state_dir / "history.jsonl"
        self.lock_path = state_dir / "history.lock"
        self.state_dir.mkdir(parents=True, exist_ok=True)

    def append(self, entry: dict[str, Any]) -> None:
        """Append one JSON entry to history.jsonl under an exclusive flock."""
        line = json.dumps(entry, sort_keys=True) + "\n"
        self.state_dir.mkdir(parents=True, exist_ok=True)
        with open(self.lock_path, "a", encoding="utf-8") as lock_file:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
            try:
                with open(self.path, "a", encoding="utf-8") as hist_file:
                    hist_file.write(line)
                    hist_file.flush()
                    os.fsync(hist_file.fileno())
            finally:
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)

    def entries(self) -> list[dict[str, Any]]:
        """Read all valid JSON object lines from history.jsonl in file order."""
        if not self.path.is_file():
            return []
        result: list[dict[str, Any]] = []
        with open(self.lock_path, "a", encoding="utf-8") as lock_file:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_SH)
            try:
                if not self.path.is_file():
                    return []
                with open(
                    self.path, "r", encoding="utf-8", errors="replace"
                ) as hist_file:
                    for raw_line in hist_file:
                        stripped = raw_line.strip()
                        if not stripped:
                            continue
                        try:
                            item = json.loads(stripped)
                        except json.JSONDecodeError:
                            continue
                        if isinstance(item, dict):
                            result.append(item)
            finally:
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
        return result

    def max_seq(self) -> int:
        """Return the largest integer seq in history.jsonl, or 0 if none."""
        best = 0
        for entry in self.entries():
            seq = entry.get("seq")
            if isinstance(seq, int) and not isinstance(seq, bool) and seq > best:
                best = seq
        return best

    def ratio(self, label: str, n: int = 5) -> float | None:
        """Return the median real_s/est_s ratio of the last n entries with label."""
        if n <= 0:
            return None
        ratios: list[float] = []
        for entry in self.entries():
            if entry.get("label") != label:
                continue
            est_s = entry.get("est_s")
            real_s = entry.get("real_s")
            if _is_number(est_s) and est_s > 0 and _is_number(real_s):
                ratios.append(float(real_s) / float(est_s))
        recent = ratios[-n:]
        if len(recent) < 3:
            return None
        return float(statistics.median(recent))
