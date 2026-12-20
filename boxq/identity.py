"""Agent identity resolution for queue fairness."""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
import re

from boxq.errors import BoxError, EX_USAGE

_AGENT_RE = re.compile(r"[A-Za-z0-9._-]{1,32}")


def valid_agent(name: str) -> bool:
    """Return True when name has 1 to 32 allowed agent name characters."""
    return _AGENT_RE.fullmatch(name) is not None


def _read_stat(proc_root: Path, pid: int) -> tuple[int, int] | None:
    """Read (ppid, session) from <proc>/<pid>/stat, or return None."""
    try:
        text = (proc_root / str(pid) / "stat").read_text(encoding="utf-8")
    except OSError:
        return None
    rparen = text.rfind(")")
    if rparen == -1:
        return None
    fields = text[rparen + 1 :].split()
    if len(fields) < 4:
        return None
    try:
        ppid = int(fields[1])
        session = int(fields[3])
    except ValueError:
        return None
    return ppid, session


def _read_comm(proc_root: Path, pid: int) -> str | None:
    """Read the command name from <proc>/<pid>/comm, or return None."""
    try:
        return (proc_root / str(pid) / "comm").read_text(encoding="utf-8").strip()
    except OSError:
        return None


def default_agent(
    env: Mapping[str, str], pid: int, proc: str = "/proc"
) -> str:
    """Determine the default fairness agent key from env and proc."""
    box_agent = env.get("BOX_AGENT")
    if box_agent:
        if not valid_agent(box_agent):
            raise BoxError(
                EX_USAGE,
                f"BOX_AGENT '{box_agent}' is not valid: use 1 to 32 letters, digits, '.', '_', or '-'",
            )
        return box_agent

    cc_session = env.get("CLAUDE_CODE_SESSION_ID")
    if cc_session:
        return f"cc-{cc_session[:8]}"

    agy_conv = env.get("AGY_CONVERSATION_ID")
    if agy_conv:
        return f"agy-{agy_conv[:8]}"

    proc_root = Path(proc)
    self_stat = _read_stat(proc_root, pid)
    if self_stat is None:
        return "user-unknown"

    cur_pid, session = self_stat
    seen: set[int] = {pid}
    while cur_pid > 1 and cur_pid not in seen:
        seen.add(cur_pid)
        comm = _read_comm(proc_root, cur_pid)
        if comm is None:
            break
        if comm == "claude":
            return f"cc-p{cur_pid}"
        if comm in ("agy", "antigravity"):
            return f"agy-p{cur_pid}"
        parent_stat = _read_stat(proc_root, cur_pid)
        if parent_stat is None:
            break
        cur_pid = parent_stat[0]

    return f"user-{session}"


def resolve_agent(
    cli_agent: str | None,
    env: Mapping[str, str],
    pid: int,
    proc: str = "/proc",
) -> str:
    """Resolve the agent key, with an optional --agent CLI override."""
    if cli_agent is None:
        return default_agent(env, pid, proc=proc)

    if not valid_agent(cli_agent):
        raise BoxError(
            EX_USAGE,
            f"agent name '{cli_agent}' is not valid: use 1 to 32 letters, digits, '.', '_', or '-'",
        )

    if env.get("BOX_LEAD_ADMIN") == "1":
        return cli_agent

    default = default_agent(env, pid, proc=proc)
    if cli_agent == default:
        return cli_agent

    raise BoxError(
        EX_USAGE,
        f"--agent NAME needs BOX_LEAD_ADMIN=1 (default agent: {default})",
    )
