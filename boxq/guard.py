"""Quote-aware shell command guard for box-guard.sh and box-guard-agy.sh."""

from __future__ import annotations

from dataclasses import dataclass, field
import json
import os
from pathlib import Path
import re
import sys

_BOX_COMMANDS = frozenset(
    {"box-run", "box-cp", "box-status", "box-mode", "box-queue", "box-config"}
)
_REMOTE_TOOLS = frozenset({"ssh", "scp", "rsync", "sftp", "sshfs"})
_SHELL_NAMES = frozenset({"sh", "bash", "dash", "zsh", "ksh"})
_WRAPPERS = frozenset(
    {"timeout", "nice", "taskset", "stdbuf", "env", "command", "exec", "time", "sudo"}
)
_SAFE_LOCAL_WRAPPERS = frozenset({"timeout", "stdbuf", "env", "command", "exec", "time"})
_ASSIGN_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*=")
_REDIR_RE = re.compile(r"^(?:\d+)?(?:<<-|<<|<<<|>>|<>|>&|<&|&>>|&>|>\|?|<)(.*)$")
_INLINE_COMMENT_RE = re.compile(r"[ \t]#")
_LIST_SEP_RE = re.compile(r"[\s,]+")
_VALID_LOCAL_GUARDS = frozenset({"off", "warn", "enforce"})


@dataclass
class Token:
    """One shell word token and any local command substitutions inside it."""

    text: str
    raw: str
    quoted: bool = False
    substitutions: list[str] = field(default_factory=list)


@dataclass
class Segment:
    """One top-level command segment between shell separators."""

    tokens: list[Token] = field(default_factory=list)
    substitutions: list[str] = field(default_factory=list)


@dataclass
class GuardConfig:
    """Box host names and local guard settings loaded from BOX_CONF_DIR."""

    box_names: list[str]
    host_re: re.Pattern[str] | None
    local_guard: str = "off"
    local_box: str = ""
    owner_commands: frozenset[str] = field(default_factory=frozenset)
    local_guard_exempt: frozenset[str] = field(default_factory=frozenset)
    local_guard_eval_exempt: frozenset[str] = field(default_factory=frozenset)


@dataclass
class GuardResult:
    """Evaluation result of one shell command string."""

    blocked: bool = False
    reason: str = ""
    hint: str = ""
    warnings: list[str] = field(default_factory=list)


def load_guard_config(conf_dir: Path) -> GuardConfig:
    """Load box names, host regex, and local_guard from conf_dir."""
    box_names: list[str] = []
    hosts: list[str] = []
    seen_hosts: set[str] = set()
    local_guard = "off"
    local_box = ""
    owner_commands: set[str] = set()
    local_guard_exempt: set[str] = set()
    local_guard_eval_exempt: set[str] = set()

    def add_host(name: str) -> None:
        if name and name not in seen_hosts:
            seen_hosts.add(name)
            hosts.append(name)

    if conf_dir.is_dir():
        for path in sorted(conf_dir.glob("*.conf"), key=lambda p: p.name):
            if not path.is_file():
                continue
            if path.name == "queue.conf":
                try:
                    qtext = path.read_text(encoding="utf-8")
                except OSError:
                    continue
                for raw_line in qtext.splitlines():
                    stripped = raw_line.strip()
                    if not stripped or stripped.startswith("#"):
                        continue
                    cleaned = _strip_comment(raw_line)
                    if "=" not in cleaned:
                        continue
                    key, val = cleaned.split("=", 1)
                    k = key.strip()
                    v = val.strip()
                    if k == "local_guard":
                        cand = v.lower()
                        if cand in _VALID_LOCAL_GUARDS:
                            local_guard = cand
                    elif k == "local_box":
                        if v and not any(ch.isspace() for ch in v):
                            local_box = v
                    elif k == "owner_commands":
                        owner_commands.update(p for p in _LIST_SEP_RE.split(v) if p)
                    elif k == "local_guard_exempt":
                        local_guard_exempt.update(p for p in _LIST_SEP_RE.split(v) if p)
                    elif k == "local_guard_eval_exempt":
                        local_guard_eval_exempt.update(p for p in _LIST_SEP_RE.split(v) if p)
                continue

            stem = path.stem
            box_names.append(stem)
            add_host(stem)
            try:
                text = path.read_text(encoding="utf-8")
            except OSError:
                continue
            for raw_line in text.splitlines():
                stripped = raw_line.strip()
                if not stripped or stripped.startswith("#"):
                    continue
                cleaned = _strip_comment(raw_line)
                if "=" not in cleaned:
                    continue
                key, val = cleaned.split("=", 1)
                if key.strip() in ("ssh", "hosts"):
                    for part in _LIST_SEP_RE.split(val.strip()):
                        add_host(part)

    host_re: re.Pattern[str] | None = None
    if hosts:
        alts = "|".join(re.escape(h) for h in hosts)
        host_re = re.compile(
            rf"(^|[^A-Za-z0-9._-])(?:{alts})(?:[^A-Za-z0-9._-]|$)"
        )
    return GuardConfig(
        box_names=box_names,
        host_re=host_re,
        local_guard=local_guard,
        local_box=local_box,
        owner_commands=frozenset(owner_commands),
        local_guard_exempt=frozenset(local_guard_exempt),
        local_guard_eval_exempt=frozenset(local_guard_eval_exempt),
    )


def _strip_comment(line: str) -> str:
    match = _INLINE_COMMENT_RE.search(line)
    if match is None:
        return line
    return line[: match.start()]


def _scan_dollar_paren(text: str, pos: int) -> tuple[str, int]:
    """Scan from the '(' of '$(...)' and return (inner_text, next_pos)."""
    n = len(text)
    i = pos + 1
    depth = 1
    in_sq = False
    in_dq = False
    in_bt = False
    start = i
    while i < n and depth > 0:
        ch = text[i]
        if in_sq:
            if ch == "'":
                in_sq = False
            i += 1
            continue
        if in_bt:
            if ch == "\\" and i + 1 < n:
                i += 2
                continue
            if ch == "`":
                in_bt = False
            i += 1
            continue
        if in_dq:
            if ch == "\\" and i + 1 < n:
                i += 2
                continue
            if ch == '"':
                in_dq = False
                i += 1
                continue
            if ch == "$" and i + 1 < n and text[i + 1] == "(":
                depth += 1
                i += 2
                continue
            if ch == "`":
                in_bt = True
                i += 1
                continue
            i += 1
            continue
        if ch == "\\" and i + 1 < n:
            i += 2
            continue
        if ch == "'":
            in_sq = True
            i += 1
            continue
        if ch == '"':
            in_dq = True
            i += 1
            continue
        if ch == "`":
            in_bt = True
            i += 1
            continue
        if ch == "(":
            depth += 1
            i += 1
            continue
        if ch == ")":
            depth -= 1
            if depth == 0:
                return (text[start:i], i + 1)
            i += 1
            continue
        i += 1
    return (text[start:i], i)


def _scan_backtick(text: str, pos: int, in_dq: bool) -> tuple[str, int]:
    """Scan from the opening backtick and return (inner_text, next_pos)."""
    n = len(text)
    i = pos + 1
    chars: list[str] = []
    while i < n:
        ch = text[i]
        if ch == "\\" and i + 1 < n:
            nxt = text[i + 1]
            if nxt in ("$", "`", "\\") or (in_dq and nxt == '"'):
                chars.append(nxt)
                i += 2
                continue
            if nxt == "\n":
                i += 2
                continue
        if ch == "`":
            return ("".join(chars), i + 1)
        chars.append(ch)
        i += 1
    return ("".join(chars), i)


def _extract_unquoted_substitutions(text: str) -> list[str]:
    """Extract $(...) and `...` command substitutions from an unquoted heredoc."""
    subs: list[str] = []
    n = len(text)
    i = 0
    while i < n:
        ch = text[i]
        if ch == "\\" and i + 1 < n:
            i += 2
            continue
        if ch == "$" and i + 1 < n and text[i + 1] == "(":
            if i + 2 < n and text[i + 2] == "(":
                inner, i = _scan_dollar_paren(text, i + 1)
                subs.extend(_extract_unquoted_substitutions(inner))
            else:
                inner, i = _scan_dollar_paren(text, i + 1)
                subs.append(inner)
            continue
        if ch == "`":
            inner, i = _scan_backtick(text, i, in_dq=False)
            subs.append(inner)
            continue
        i += 1
    return subs


def _unquote_delim(raw: str) -> tuple[str, bool]:
    """Strip quotes/escapes from a heredoc delimiter and return (delim, was_quoted)."""
    out: list[str] = []
    quoted = False
    i = 0
    n = len(raw)
    while i < n:
        ch = raw[i]
        if ch == "'" or ch == '"':
            quoted = True
            i += 1
            continue
        if ch == "\\" and i + 1 < n:
            quoted = True
            out.append(raw[i + 1])
            i += 2
            continue
        out.append(ch)
        i += 1
    return ("".join(out), quoted)


def parse_commands(text: str) -> list[Segment]:
    """Split a bash script into top-level command segments with quote awareness."""
    segments: list[Segment] = []
    cur = Segment()
    pending_heredocs: list[tuple[str, bool, bool]] = []
    expect_heredoc_delim: tuple[bool, Segment] | None = None

    n = len(text)
    i = 0

    def finish_segment() -> None:
        nonlocal cur
        if cur.tokens or cur.substitutions:
            segments.append(cur)
            cur = Segment()

    def consume_heredocs(pos: int) -> int:
        nonlocal pending_heredocs
        queue = pending_heredocs
        pending_heredocs = []
        idx = pos
        for delim, strip_tabs, is_quoted in queue:
            body_lines: list[str] = []
            while idx < n:
                nl = text.find("\n", idx)
                if nl == -1:
                    line = text[idx:]
                    idx = n
                else:
                    line = text[idx:nl]
                    idx = nl + 1
                cmp_line = line.lstrip("\t") if strip_tabs else line
                if cmp_line == delim:
                    break
                body_lines.append(line)
            if not is_quoted and body_lines:
                subs = _extract_unquoted_substitutions("\n".join(body_lines))
                if subs:
                    target_seg = segments[-1] if segments else cur
                    target_seg.substitutions.extend(subs)
        return idx

    while i < n:
        ch = text[i]

        # Skip horizontal whitespace.
        if ch in (" ", "\t", "\r"):
            i += 1
            continue

        # Newline ends a command segment and starts any queued heredoc bodies.
        if ch == "\n":
            expect_heredoc_delim = None
            finish_segment()
            i += 1
            if pending_heredocs:
                i = consume_heredocs(i)
            continue

        # Comment runs to end of line.
        if ch == "#":
            nl = text.find("\n", i)
            if nl == -1:
                break
            i = nl
            continue

        # Line continuation outside a token.
        if ch == "\\" and i + 1 < n and text[i + 1] == "\n":
            i += 2
            continue

        # Command separators.
        if ch == ";":
            expect_heredoc_delim = None
            finish_segment()
            i += 1
            continue
        if ch == "&":
            if i + 1 < n and text[i + 1] == "&":
                expect_heredoc_delim = None
                finish_segment()
                i += 2
                continue
            if i + 1 < n and text[i + 1] == ">":
                pass  # redirection token &> or &>>
            else:
                expect_heredoc_delim = None
                finish_segment()
                i += 1
                continue
        if ch == "|":
            expect_heredoc_delim = None
            finish_segment()
            if i + 1 < n and text[i + 1] in ("|", "&"):
                i += 2
            else:
                i += 1
            continue

        # Standalone grouping parentheses/braces at command boundary.
        if ch in ("(", ")"):
            if ch == "(":
                cur.tokens.append(Token(text="(", raw="(", quoted=False))
            else:
                finish_segment()
            i += 1
            continue

        # Read one shell word token (or redirection operator).
        tok_start = i
        buf: list[str] = []
        tok_subs: list[str] = []
        tok_quoted = False

        # Handle standalone redirection operators like <<, <<-, <<<, >>, >&, <&.
        if ch in ("<", ">", "&") and not (
            ch == "<" and i + 1 < n and text[i + 1] == "("
        ) and not (ch == ">" and i + 1 < n and text[i + 1] == "("):
            if text.startswith("<<-", i):
                tok_raw = "<<-"
                i += 3
                cur.tokens.append(Token(text=tok_raw, raw=tok_raw))
                expect_heredoc_delim = (True, cur)
                continue
            if text.startswith("<<<", i):
                tok_raw = "<<<"
                i += 3
                cur.tokens.append(Token(text=tok_raw, raw=tok_raw))
                continue
            if text.startswith("<<", i):
                tok_raw = "<<"
                i += 2
                cur.tokens.append(Token(text=tok_raw, raw=tok_raw))
                expect_heredoc_delim = (False, cur)
                continue
            if text.startswith("&>>", i):
                i += 3
                cur.tokens.append(Token(text="&>>", raw="&>>"))
                continue
            if text.startswith(("&>", ">>", ">&", "<&", "<>", ">|"), i):
                tok_raw = text[i : i + 2]
                i += 2
                cur.tokens.append(Token(text=tok_raw, raw=tok_raw))
                continue
            if ch in ("<", ">"):
                i += 1
                cur.tokens.append(Token(text=ch, raw=ch))
                continue

        while i < n:
            c = text[i]
            if c in (" ", "\t", "\r", "\n", ";", "|", "&", ")"):
                break
            if c == "(" and not (buf and buf[-1] in ("$", "<", ">")):
                break
            if c in ("<", ">") and not (i + 1 < n and text[i + 1] == "("):
                # Allow leading fd digits like 2>&1 or 2>file.
                if buf and all(x.isdigit() for x in buf):
                    if text.startswith("<<-", i):
                        buf.append("<<-")
                        i += 3
                        expect_heredoc_delim = (True, cur)
                        break
                    if text.startswith("<<<", i):
                        buf.append("<<<")
                        i += 3
                        break
                    if text.startswith("<<", i):
                        buf.append("<<")
                        i += 2
                        expect_heredoc_delim = (False, cur)
                        break
                    if text.startswith((">>", ">&", "<&", "<>", ">|"), i):
                        buf.append(text[i : i + 2])
                        i += 2
                        # Continue to capture attached target like 2>&1 or 3<&-.
                        continue
                    buf.append(c)
                    i += 1
                    continue
                break

            if c == "\\" and i + 1 < n:
                nxt = text[i + 1]
                if nxt == "\n":
                    i += 2
                    continue
                buf.append(nxt)
                i += 2
                continue

            if c == "'":
                tok_quoted = True
                i += 1
                while i < n and text[i] != "'":
                    buf.append(text[i])
                    i += 1
                if i < n and text[i] == "'":
                    i += 1
                continue

            if c == '"':
                tok_quoted = True
                i += 1
                while i < n and text[i] != '"':
                    dc = text[i]
                    if dc == "\\" and i + 1 < n:
                        nxt = text[i + 1]
                        if nxt in ('"', "\\", "$", "`"):
                            buf.append(nxt)
                            i += 2
                            continue
                        if nxt == "\n":
                            i += 2
                            continue
                        buf.append(dc)
                        i += 1
                        continue
                    if dc == "$" and i + 1 < n and text[i + 1] == "(":
                        if i + 2 < n and text[i + 2] == "(":
                            inner, i = _scan_dollar_paren(text, i + 1)
                            tok_subs.extend(_extract_unquoted_substitutions(inner))
                            buf.append(f"$({inner})")
                        else:
                            inner, i = _scan_dollar_paren(text, i + 1)
                            tok_subs.append(inner)
                            buf.append(f"$({inner})")
                        continue
                    if dc == "`":
                        inner, i = _scan_backtick(text, i, in_dq=True)
                        tok_subs.append(inner)
                        buf.append(f"`{inner}`")
                        continue
                    buf.append(dc)
                    i += 1
                if i < n and text[i] == '"':
                    i += 1
                continue

            if c == "$" and i + 1 < n and text[i + 1] == "(":
                if i + 2 < n and text[i + 2] == "(":
                    inner, i = _scan_dollar_paren(text, i + 1)
                    tok_subs.extend(_extract_unquoted_substitutions(inner))
                    buf.append(f"$({inner})")
                else:
                    inner, i = _scan_dollar_paren(text, i + 1)
                    tok_subs.append(inner)
                    buf.append(f"$({inner})")
                continue

            if c in ("<", ">") and i + 1 < n and text[i + 1] == "(":
                inner, i = _scan_dollar_paren(text, i + 1)
                tok_subs.append(inner)
                buf.append(f"{c}({inner})")
                continue

            if c == "`":
                inner, i = _scan_backtick(text, i, in_dq=False)
                tok_subs.append(inner)
                buf.append(f"`{inner}`")
                continue

            buf.append(c)
            i += 1

        raw_tok = text[tok_start:i]
        tok_text = "".join(buf)
        token = Token(
            text=tok_text,
            raw=raw_tok,
            quoted=tok_quoted,
            substitutions=tok_subs,
        )
        cur.tokens.append(token)
        if tok_subs:
            cur.substitutions.extend(tok_subs)

        if expect_heredoc_delim is not None:
            strip_tabs, _seg = expect_heredoc_delim
            delim, is_quoted = _unquote_delim(raw_tok)
            if delim:
                pending_heredocs.append((delim, strip_tabs, is_quoted))
            expect_heredoc_delim = None

    finish_segment()
    return segments


def _strip_redirections(tokens: list[Token]) -> list[Token]:
    """Return command tokens with I/O redirections and their targets removed."""
    out: list[Token] = []
    i = 0
    n = len(tokens)
    while i < n:
        tok = tokens[i]
        if not tok.quoted:
            match = _REDIR_RE.match(tok.raw)
            if match is not None:
                rest = match.group(1)
                # Standalone operator (for example '>', '2>', '<<') consumes next token.
                if rest == "":
                    i += 2
                    continue
                # Attached target (for example '2>&1', '>out.log') consumes only itself.
                i += 1
                continue
        out.append(tok)
        i += 1
    return out


@dataclass
class ParsedCommand:
    """Extracted command word, arguments, wrappers, and admin flag."""

    cw: str
    args: list[Token]
    wrappers: list[str]
    has_lead_admin: bool
    has_assignments: bool


def _extract_command(seg: Segment) -> ParsedCommand:
    """Extract the effective command word and arguments from a segment."""
    words = _strip_redirections(seg.tokens)
    i = 0
    n = len(words)
    wrappers: list[str] = []
    has_lead_admin = False
    has_assignments = False

    while i < n:
        tok = words[i]
        t = tok.text
        if not tok.quoted and t == "(":
            i += 1
            continue
        if _ASSIGN_RE.match(t):
            has_assignments = True
            if t == "BOX_LEAD_ADMIN=1":
                has_lead_admin = True
            i += 1
            continue
        base = t.rstrip("/").rsplit("/", 1)[-1] if "/" in t else t
        if base == "timeout":
            wrappers.append(base)
            i += 1
            while i < n and words[i].text.startswith("-"):
                if words[i].text in ("-k", "-s", "--kill-after", "--signal"):
                    i += 2
                else:
                    i += 1
            i += 1  # duration argument
            continue
        if base == "nice":
            wrappers.append(base)
            i += 1
            if i < n and words[i].text in ("-n", "--adjustment"):
                i += 2
            elif i < n and words[i].text.startswith("-"):
                i += 1
            continue
        if base == "taskset":
            wrappers.append(base)
            i += 1
            while i < n and words[i].text.startswith("-"):
                i += 1
            i += 1  # cpu list/mask
            continue
        if base == "stdbuf":
            wrappers.append(base)
            i += 1
            while i < n and words[i].text.startswith("-"):
                i += 1
            continue
        if base == "env":
            wrappers.append(base)
            i += 1
            while i < n:
                wt = words[i].text
                if wt == "--":
                    i += 1
                    break
                if wt.startswith("-"):
                    if wt in ("-u", "-C", "-S"):
                        i += 2
                    else:
                        i += 1
                    continue
                if _ASSIGN_RE.match(wt):
                    if wt == "BOX_LEAD_ADMIN=1":
                        has_lead_admin = True
                    i += 1
                    continue
                break
            continue
        if base in ("command", "exec", "time", "sudo"):
            wrappers.append(base)
            i += 1
            while i < n and words[i].text.startswith("-"):
                if base == "sudo" and words[i].text in ("-u", "-g", "-C"):
                    i += 2
                else:
                    i += 1
            continue
        break

    if i >= n:
        return ParsedCommand(
            cw="",
            args=[],
            wrappers=wrappers,
            has_lead_admin=has_lead_admin,
            has_assignments=has_assignments,
        )

    raw_cw = words[i].text.rstrip("/")
    cw = raw_cw.rsplit("/", 1)[-1] if "/" in raw_cw else raw_cw
    return ParsedCommand(
        cw=cw,
        args=words[i + 1 :],
        wrappers=wrappers,
        has_lead_admin=has_lead_admin,
        has_assignments=has_assignments,
    )


def _owner_command_name(parsed: ParsedCommand, cfg: GuardConfig) -> str:
    """Return the owner command label if parsed invokes an owner tool, else ''."""
    cw = parsed.cw
    args = [tok.text for tok in parsed.args]
    if cw in cfg.owner_commands:
        return cw
    if cw == "box-mode":
        return "box-mode"
    if cw == "box-queue" and args:
        sub = args[0]
        if sub in ("bump", "move", "retarget"):
            return f"box-queue {sub}"
        if sub == "set":
            for arg in args[1:]:
                if arg == "--limit-free" or arg.startswith("--limit-free="):
                    return "box-queue set --limit-free"
    if cw == "box-config" and args and args[0] == "check":
        return "box-config check"
    return ""


def _shell_c_script(parsed: ParsedCommand) -> str | None:
    """If parsed invokes `sh/bash -c <script>`, return <script>, else None."""
    if parsed.cw not in _SHELL_NAMES:
        return None
    i = 0
    args = parsed.args
    while i < len(args):
        t = args[i].text
        if t == "--":
            return None
        if t == "-c" or (t.startswith("-") and not t.startswith("--") and "c" in t[1:]):
            if i + 1 < len(args):
                return args[i + 1].text
            return None
        if t.startswith("-"):
            i += 1
            continue
        return None
    return None


def _box_run_inner_cmd(parsed: ParsedCommand) -> str | None:
    """If parsed invokes `box-run ... -- <cmd>`, return the inner command text."""
    if parsed.cw != "box-run":
        return None
    for idx, tok in enumerate(parsed.args):
        if tok.text == "--":
            rest = [arg.text for arg in parsed.args[idx + 1 :]]
            return " ".join(rest) if rest else None
    return None


def _is_allowed_eval_exempt(parsed: ParsedCommand, cfg: GuardConfig) -> bool:
    """Allow `eval "$(<cmd> ...)"` when <cmd> is listed in local_guard_eval_exempt."""
    if not cfg.local_guard_eval_exempt or parsed.cw != "eval" or len(parsed.args) != 1:
        return False
    arg = parsed.args[0]
    if len(arg.substitutions) != 1:
        return False
    sub = arg.substitutions[0]
    # Ensure the eval argument is solely the substitution (no extra shell code).
    if arg.text.strip() != f"$({sub})":
        return False
    sub_segs = parse_commands(sub)
    if len(sub_segs) != 1:
        return False
    sub_parsed = _extract_command(sub_segs[0])
    return (
        sub_parsed.cw in cfg.local_guard_eval_exempt
        and not sub_parsed.wrappers
        and not sub_segs[0].substitutions
    )


def _segment_names_box_host(seg: Segment, host_re: re.Pattern[str] | None) -> bool:
    if host_re is None:
        return False
    return any(host_re.search(tok.text) is not None for tok in seg.tokens)


def check_command(
    cmd: str,
    cfg: GuardConfig,
    *,
    enforce_local: bool | None = None,
    _depth: int = 0,
    _from_subst: bool = False,
) -> GuardResult:
    """Validate cmd against owner, remote-host, and local-guard rules."""
    if not cmd or not cmd.strip():
        return GuardResult()
    if _depth > 8:
        return GuardResult(
            blocked=True,
            reason="shell command nesting exceeds guard depth limit",
        )

    local_mode = cfg.local_guard if enforce_local is None else (
        "enforce" if enforce_local else "off"
    )
    warnings: list[str] = []

    for seg in parse_commands(cmd):
        parsed = _extract_command(seg)

        # 1. Owner commands on this segment.
        owner_cmd = _owner_command_name(parsed, cfg)
        if owner_cmd:
            if not parsed.has_lead_admin:
                return GuardResult(
                    blocked=True,
                    reason=f"{owner_cmd} is for the owner and the lead only",
                )
            # An approved owner command still checks nested substitutions.
            for sub in seg.substitutions:
                sub_res = check_command(
                    sub,
                    cfg,
                    enforce_local=(local_mode == "enforce"),
                    _depth=_depth + 1,
                    _from_subst=True,
                )
                if sub_res.blocked:
                    return sub_res
                warnings.extend(sub_res.warnings)
            continue

        # 2. Direct ssh/scp/rsync/sftp/sshfs to any configured box.
        if (
            parsed.cw not in _BOX_COMMANDS
            and parsed.cw in _REMOTE_TOOLS
            and _segment_names_box_host(seg, cfg.host_re)
        ):
            return GuardResult(
                blocked=True,
                reason="a direct ssh, scp, or rsync to a compute box",
            )

        # 3. Inspect `bash -c '...'` for nested owner or direct-remote commands.
        shell_script = _shell_c_script(parsed)
        if shell_script is not None:
            inner_res = check_command(
                shell_script,
                cfg,
                enforce_local=False,
                _depth=_depth + 1,
            )
            if inner_res.blocked:
                return inner_res

        # 4. Inspect inner command of `box-run ... -- <cmd>` for owner or direct-remote bypasses.
        inner_box_cmd = _box_run_inner_cmd(parsed)
        if inner_box_cmd is not None:
            inner_res = check_command(
                inner_box_cmd,
                cfg,
                enforce_local=False,
                _depth=_depth + 1,
            )
            if inner_res.blocked:
                return inner_res

        # 5. Inspect all local $(...) and `...` substitutions in this segment.
        for sub in seg.substitutions:
            sub_res = check_command(
                sub,
                cfg,
                enforce_local=(local_mode == "enforce"),
                _depth=_depth + 1,
                _from_subst=True,
            )
            if sub_res.blocked:
                return sub_res
            warnings.extend(sub_res.warnings)

        # 6. Local default-deny rule (when local_guard is warn or enforce).
        if local_mode in ("warn", "enforce"):
            allowed = False
            if not parsed.cw and not parsed.has_assignments:
                allowed = True
            elif parsed.cw in _BOX_COMMANDS or parsed.cw in cfg.local_guard_exempt:
                allowed = all(w in _SAFE_LOCAL_WRAPPERS for w in parsed.wrappers)
            elif _is_allowed_eval_exempt(parsed, cfg):
                allowed = not parsed.wrappers

            if not allowed:
                label = parsed.cw or "shell assignment"
                local_target = cfg.local_box or "<local-box>"
                reason = (
                    f"direct local command '{label}' is not permitted; "
                    f"use box-run {local_target}"
                )
                hint = ""
                if _from_subst:
                    hint = (
                        "Put the command after -- in single quotes so $(...) "
                        "runs on the box, not in the local shell."
                    )
                if local_mode == "enforce":
                    return GuardResult(blocked=True, reason=reason, hint=hint)
                warnings.append(reason)

    return GuardResult(blocked=False, warnings=warnings)


def format_block_message(cfg: GuardConfig, result: GuardResult) -> str:
    """Format the stderr refusal text for a blocked command."""
    box_list = ", ".join(cfg.box_names) if cfg.box_names else "none"
    local_target = cfg.local_box or "<local-box>"
    local_prefix = f"  box-run {local_target} --light -- '<cmd>'"
    if len(local_prefix) < 50:
        local_line = f"{local_prefix}{' ' * (50 - len(local_prefix))}run a short local command (60 s limit)"
    else:
        local_line = f"{local_prefix}  run a short local command (60 s limit)"
    lines = [
        f"Blocked by box-guard: {result.reason}",
    ]
    if result.hint:
        lines.append(result.hint)
    lines.extend(
        [
            "Use only the box lock tools to run commands on compute boxes:",
            "  box-status [target]                             show box modes, slots, and queue",
            "  box-queue [target]                              show the full queue and ETAs",
            "  box-queue --what-if <target> --est DUR          get an ETA without a submit",
            local_line,
            "  box-run <box|@class> --est DUR [--wait DUR] -- '<cmd>'",
            "                                                  run a shared job; waits in the queue with --wait DUR",
            "  box-run <box|@class> --exclusive --est DUR [--wait DUR] -- '<cmd>'",
            "                                                  run an exclusive job (uses all slots of the box)",
            "  box-run <box> --light -- '<cmd>'                run a short check (60 s limit)",
            "  box-cp <box> -- rsync|scp <args>                copy files to or from a box",
            f"Boxes: {box_list}. The owner sets the mode with box-mode (off, hold, drain, shared, exclusive-only).",
            "If box-run refuses a job, do not use a different way to connect to the box.",
        ]
    )
    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None) -> int:
    """CLI entry point for hooks/box-guard.sh and hooks/box-guard-agy.sh."""
    args = sys.argv[1:] if argv is None else argv
    agy_mode = "--agy" in args

    raw = sys.stdin.read()
    if not raw.strip():
        if agy_mode:
            print("{}")
        return 0

    try:
        payload = json.loads(raw)
    except ValueError:
        if agy_mode:
            print("{}")
        return 0

    cmd = ""
    if isinstance(payload, dict):
        if agy_mode:
            tool_call = payload.get("toolCall")
            if isinstance(tool_call, dict):
                tc_args = tool_call.get("args")
                if isinstance(tc_args, dict):
                    val = tc_args.get("CommandLine") or tc_args.get("command")
                    if isinstance(val, str):
                        cmd = val
        else:
            tool_input = payload.get("tool_input")
            if isinstance(tool_input, dict):
                val = tool_input.get("command")
                if isinstance(val, str):
                    cmd = val

    if not cmd:
        if agy_mode:
            print("{}")
        return 0

    raw_conf = os.environ.get("BOX_CONF_DIR")
    if raw_conf:
        conf_dir = Path(raw_conf)
    else:
        home = os.environ.get("BOX_HOME") or os.environ.get("HOME") or ""
        conf_dir = Path(home) / ".config" / "box-locks"

    cfg = load_guard_config(conf_dir)
    res = check_command(cmd, cfg)

    if res.blocked:
        msg = format_block_message(cfg, res)
        if agy_mode:
            print(json.dumps({"decision": "deny", "reason": msg.rstrip("\n")}))
            return 0
        sys.stderr.write(msg)
        return 2

    if res.warnings and not agy_mode:
        for warn in res.warnings:
            sys.stderr.write(f"box-guard warning: {warn}\n")

    if agy_mode:
        print("{}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
