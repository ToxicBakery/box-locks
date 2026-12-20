"""Error types and exit codes for boxq."""

from __future__ import annotations

EX_USAGE = 64
EX_REFUSED = 75
EX_HARDLIMIT = 76
EX_CANCELLED = 77


class BoxError(Exception):
    """Error with a CLI exit code and a message."""

    def __init__(self, code: int, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
