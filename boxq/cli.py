"""Command-line parsers and entry points for box queue tools."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta
import importlib
import json
import math
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import threading
import time
from types import FrameType
from typing import Any

from boxq import cleanup, config, copy, identity, liveness, runner, schedule, views
from boxq.clock import Clock, hhmm, iso, parse_iso
from boxq.duration import format_duration, parse_duration
from boxq.errors import BoxError, EX_CANCELLED, EX_USAGE
from boxq.history import History
from boxq.model import PlanEntry, QueueState, Request, Tombstone
from boxq.store import QueueStore

_FLAG_OPTIONS = frozenset({"--exclusive", "--light", "--allow-io", "--quiet", "-q"})
_VALUE_OPTIONS = frozenset(
    {
        "--any",
        "--tag",
        "--est",
        "--wait",
        "--label",
        "--prefer",
        "--settle",
        "--agent",
        "--push",
        "--pull",
        "--cwd",
        "-C",
    }
)
_VALID_MODES = frozenset({"shared", "exclusive-only", "drain", "off", "hold"})
_MODE_FLAG_OPTIONS = frozenset({"--cancel-queue", "--stop-running"})
_MODE_VALUE_OPTIONS = frozenset({"--until", "--note", "--slots"})
_HHMM_RE = re.compile(r"^(\d{1,2}):(\d{2})$")
_MODE_USAGE = (
    "usage: box-mode <box|@class> shared|exclusive-only|drain|off|hold|release "
    "[--until TIME] [--note TEXT] [--slots N] [--cancel-queue] [--stop-running]"
)
_MIN_EST_S = 60
_CEIL_EPS = 1e-9
_QUEUE_SUBCOMMANDS = frozenset({"cancel", "bump", "move", "retarget", "set"})
_HISTORY_HEADERS = ("id", "label", "box", "est", "real", "ratio", "rc")
_HISTORY_MIN_WIDTHS = (4, 5, 4, 4, 4, 5)
_QUEUE_USAGE = (
    "usage: box-queue [TARGET] [--json] | "
    "--what-if [TARGET] [--any LIST] [--tag TAG]... [--exclusive] --est DUR [--json] | "
    "--history [--label L] [--json] | "
    "cancel <id> [--reason TEXT] | "
    "bump <id> [--priority N] | "
    "move <id> --before <id2> | "
    "retarget <id> --box NAME|@class | "
    "set <id> (--limit-free | --est DUR)"
)
_STATUS_USAGE = "usage: box-status [TARGET ...] [--json]"
_CONFIG_USAGE = "usage: box-config check [--no-ssh] | show"
_QUEUE_VALUE_OPTIONS = frozenset(
    {
        "--any",
        "--tag",
        "--est",
        "--label",
        "--reason",
        "--priority",
        "--before",
        "--box",
    }
)
_RUN_HELP = """usage: box-run [TARGET] [OPTIONS] -- <command ...>

Run a command on a compute box through the queue.

Targets (give one box, @class, --any, or --tag):
  <box>                Run on this box only (box name or host alias).
  @<class>             Run on any box of this class.
  --any BOX1,BOX2,...  Run on any box in the list.
  --tag TAG            Require this box tag (can repeat; can combine with @class).

Options:
  --est DUR            Run-time estimate on the box (required).
                       DUR uses s, m, h, or 1h30m. A bare number is minutes.
  --wait DUR           Maximum queue wait time (default 0).
                       A bare number is seconds. Use inf for no limit.
  --exclusive          Take all slots on the box.
  --light              Run a short check on one box (no slot, 60s hard limit).
  --label TEXT         Short job name for status and history.
  --allow-io           Let light jobs and copies run during an exclusive job.
  --settle DUR         Require an idle box for DUR before the job starts.
  --prefer BOX         Prefer BOX to break a tie between candidate boxes.
  --push LOCAL:REMOTE  Copy LOCAL to REMOTE after the start, before the command.
  --pull REMOTE:LOCAL  Copy REMOTE to LOCAL after the command (also on failure).
  -C, --cwd DIR        Change to DIR before the command runs on the box.
  -q, --quiet          Write the job start line only to stderr, not stdout.
  --agent NAME         Set the agent name (needs BOX_LEAD_ADMIN=1 if changed).
  -h, --help           Show this help text and exit.

Hard limit:
  The queue stops a job at est + max(est * grace_factor, grace_min).
  With the defaults, this is est + max(25%, 10m).

Advice:
  Run box-run --wait DUR as a background task. Do not poll in a loop.
  Do not use nohup, setsid, disown, or a final '&'.

Exit codes:
  <code>  The exit code of the remote command.
  64      Usage error (bad option, unknown box, or invalid estimate).
  75      Refused for now (wait time ended, box mode, limit, or light busy).
  76      Stopped at the hard limit.
  77      Cancelled by the owner or the agent, or each target box drains."""
_CP_HELP = """usage: box-cp <box> -- rsync|scp <args ...>

Copy files to or from one compute box.

Rules:
  - The command after -- must be rsync or scp.
  - Each remote path must name <box> (box name, ssh name, or hosts entry).
  - The copy takes no job slot and has a 30m limit by default.
  - Copies are refused when the box is off or held.
  - Copies are also refused during or near an exclusive job without --allow-io.
  - For class targets or large transfers, use --push or --pull in box-run.

Options:
  -h, --help  Show this help text and exit.

Exit codes:
  <code>  The exit code of rsync or scp.
  64      Usage error (bad option, unknown box, or wrong remote host).
  75      Refused for now (box mode, exclusive job, or copy_max busy).
  76      Stopped at copy_timeout.
  77      Cancelled by SIGTERM."""
_STATUS_HELP = """usage: box-status [TARGET ...] [--json]

Show the mode, active slots, and queue of compute boxes.

Arguments:
  TARGET      Optional box name, host alias, or @class (default: all boxes).

Options:
  --json      Print the status and queue as JSON.
  -h, --help  Show this help text and exit."""
_MODE_HELP = """usage: box-mode <box|@class> shared|exclusive-only|drain|off|hold|release [OPTIONS]

Set the owner mode of one box or all boxes of a class.
Needs BOX_LEAD_ADMIN=1 when an agent calls it through the hook.

Modes:
  shared          Normal jobs share slots; exclusive jobs run alone.
  exclusive-only  Only exclusive jobs may start; shared requests stay queued.
  drain           Running jobs continue; new queue jobs are refused (exit 77);
                  light jobs and copies stay permitted.
  hold            Owner uses the box; no new job starts; queued requests stay.
  off             Box is down or paused; no new job starts; queued requests stay.
  release         Same as shared.

Options:
  --until TIME    Planned end time of the mode (HH:MM, +DUR, or ISO time).
  --note TEXT     Short reason text shown by box-status.
  --slots N       Change the slot count of the target box (N >= 1).
  --cancel-queue  Cancel queued requests pinned to the target box.
  --stop-running  Send SIGTERM to active box-run jobs on the target box.
  -h, --help      Show this help text and exit.

Maintenance:
  1. box-mode BOX drain --note TEXT    Refuse new jobs; let running jobs finish.
  2. box-status BOX                    Wait until it shows "drained (idle)".
  3. box-mode BOX off --note TEXT      Stop light jobs and copies too.
  4. Do the maintenance.
  5. box-mode BOX shared               Open the box again."""
_QUEUE_HELP = """usage:
  box-queue [TARGET] [--json]
  box-queue --what-if [TARGET] [--any LIST] [--tag TAG]... [--exclusive] --est DUR [--json]
  box-queue --history [--label L] [--json]
  box-queue cancel <id> [--reason TEXT]
  box-queue bump <id> [--priority N]
  box-queue move <id> --before <id2>
  box-queue retarget <id> --box <name>|@class
  box-queue set <id> [--limit-free] [--est DUR]

Show, test, or change the box queue.

Views:
  [TARGET] [--json]   Show active jobs and queued requests in scheduler order.
  --what-if           Calculate the probable box and ETA without a submit.
  --history           Show finished jobs and real/est ratios (filter with --label).

Actions:
  cancel <id>         Cancel own request, or any request with BOX_LEAD_ADMIN=1.
  bump <id>           Set priority (default 10; needs BOX_LEAD_ADMIN=1).
  move <id>           Place <id> before --before <id2> (needs BOX_LEAD_ADMIN=1).
  retarget <id>       Change the target to --box NAME|@class (needs BOX_LEAD_ADMIN=1).
  set <id>            Set --limit-free (owner) or --est DUR (owner, or own queued).

Options:
  -h, --help          Show this help text and exit."""
_CONFIG_HELP = """usage:
  box-config check [--no-ssh]
  box-config show

Check or show box and queue config files from BOX_CONF_DIR.

Subcommands:
  check [--no-ssh]  Check all <box>.conf files for duplicate host names,
                    an ssh value not in hosts, and agy ssh key access.
                    Also run ssh BatchMode checks unless --no-ssh is set.
  show              Print the loaded box configs and queue.conf values.

Options:
  -h, --help        Show this help text and exit."""


def _wants_help(
    argv: list[str],
    value_opts: frozenset[str] = frozenset(),
) -> bool:
    """Return True when argv contains -h or --help before -- and option values."""
    i = 0
    while i < len(argv):
        arg = argv[i]
        if arg == "--":
            return False
        if arg in ("-h", "--help"):
            return True
        if arg in value_opts:
            i += 2
            continue
        i += 1
    return False
_SSH_HOST_LINE_RE = re.compile(r"^host(?:\s*=\s*|\s+)(.*)$", re.IGNORECASE)
_HINT_RATIO_MIN = 1.2
_HINT_ROUND_S = 300
_SSH_CHECK_TIMEOUT_S = 20.0


@dataclass
class RunArgs:
    """Parsed command-line options for box-run."""

    positional: str | None
    any_list: list[str] | None
    tags: list[str]
    kind: str
    est_text: str | None
    wait_text: str | None
    label: str
    prefer: str | None
    allow_io: bool
    settle_text: str | None
    agent: str | None
    push: list[str]
    pull: list[str]
    cmd: str
    cwd: str | None = None
    quiet: bool = False


def parse_run_args(argv: list[str]) -> RunArgs:
    """Parse box-run arguments and validate basic option rules."""
    positional: str | None = None
    any_list: list[str] | None = None
    tags: list[str] = []
    seen_exclusive = False
    seen_light = False
    est_text: str | None = None
    wait_text: str | None = None
    label = ""
    prefer: str | None = None
    allow_io = False
    settle_text: str | None = None
    agent: str | None = None
    push: list[str] = []
    pull: list[str] = []
    cwd: str | None = None
    quiet = False

    i = 0
    if argv and not argv[0].startswith("-"):
        positional = argv[0]
        i = 1

    seen_sep = False
    cmd_words: list[str] = []

    while i < len(argv):
        arg = argv[i]
        if arg == "--":
            seen_sep = True
            cmd_words = argv[i + 1 :]
            break

        if arg.startswith("--") and "=" in arg:
            opt, eq_val = arg.split("=", 1)
            has_eq = True
        else:
            opt = arg
            eq_val = None
            has_eq = False

        if opt in _FLAG_OPTIONS:
            if has_eq:
                raise BoxError(EX_USAGE, f"option '{opt}' takes no value")
            if opt == "--exclusive":
                seen_exclusive = True
            elif opt == "--light":
                seen_light = True
            elif opt == "--allow-io":
                allow_io = True
            elif opt in ("--quiet", "-q"):
                quiet = True
            i += 1
            continue

        if opt in _VALUE_OPTIONS:
            if has_eq:
                assert eq_val is not None
                val = eq_val
                i += 1
            else:
                if i + 1 >= len(argv) or argv[i + 1] == "--":
                    raise BoxError(EX_USAGE, f"{opt} needs a value")
                val = argv[i + 1]
                i += 2

            if opt != "--label" and val == "":
                raise BoxError(EX_USAGE, f"{opt} needs a value")

            if opt == "--any":
                parts = [item.strip() for item in val.split(",")]
                if not parts or any(not item for item in parts):
                    raise BoxError(EX_USAGE, f"bad --any value '{val}'")
                if any_list is None:
                    any_list = []
                any_list.extend(parts)
            elif opt == "--tag":
                tags.append(val)
            elif opt == "--est":
                est_text = val
            elif opt == "--wait":
                wait_text = val
            elif opt == "--label":
                label = val
            elif opt == "--prefer":
                prefer = val
            elif opt == "--settle":
                settle_text = val
            elif opt == "--agent":
                agent = val
            elif opt == "--push":
                push.append(val)
            elif opt == "--pull":
                pull.append(val)
            elif opt in ("--cwd", "-C"):
                cwd = val
            continue

        raise BoxError(
            EX_USAGE,
            f"unknown option '{arg}' (put the command after --)",
        )

    if not seen_sep:
        raise BoxError(EX_USAGE, "no -- before the command")

    cmd = " ".join(cmd_words)
    if not cmd_words or not cmd.strip():
        raise BoxError(EX_USAGE, "no command after --")

    if seen_exclusive and seen_light:
        raise BoxError(EX_USAGE, "cannot use --exclusive and --light together")

    if seen_light:
        if est_text is not None:
            raise BoxError(EX_USAGE, "cannot use --est with --light")
        if any_list is not None:
            raise BoxError(EX_USAGE, "cannot use --any with --light")
        if tags:
            raise BoxError(EX_USAGE, "cannot use --tag with --light")
        if positional is not None and positional.startswith("@"):
            raise BoxError(EX_USAGE, "cannot use a class target with --light")
        if not positional:
            raise BoxError(EX_USAGE, "--light needs a box name")

    if seen_exclusive:
        kind = "exclusive"
    elif seen_light:
        kind = "light"
    else:
        kind = "shared"

    return RunArgs(
        positional=positional,
        any_list=any_list,
        tags=tags,
        kind=kind,
        est_text=est_text,
        wait_text=wait_text,
        label=label,
        prefer=prefer,
        allow_io=allow_io,
        settle_text=settle_text,
        agent=agent,
        push=push,
        pull=pull,
        cmd=cmd,
        cwd=cwd,
        quiet=quiet,
    )


@contextmanager
def _signal_handlers(
    handler: Callable[[int, FrameType | None], None],
) -> Iterator[None]:
    """Install SIGINT and SIGTERM handlers in the main thread and restore them."""
    if threading.current_thread() is not threading.main_thread():
        yield
        return
    prev_int = signal.signal(signal.SIGINT, handler)
    prev_term = signal.signal(signal.SIGTERM, handler)
    try:
        yield
    finally:
        signal.signal(signal.SIGINT, prev_int)
        signal.signal(signal.SIGTERM, prev_term)


def estimate_hint(label: str, est_s: int, state_dir: Path) -> str | None:
    """Return a hint line when the median ratio for label is above 1.2."""
    if not label:
        return None
    ratio = History(state_dir).ratio(label)
    if ratio is None or ratio <= _HINT_RATIO_MIN:
        return None
    suggested_s = (
        math.ceil((est_s * ratio - _CEIL_EPS) / _HINT_ROUND_S) * _HINT_ROUND_S
    )
    return (
        f"box: hint: jobs with label '{label}' ran {ratio:.1f}x their estimate; "
        f"consider --est {format_duration(suggested_s)}"
    )


def main_run(argv: list[str], env: Mapping[str, str] | None = None) -> int:
    """Run the box-run command and return its exit code."""
    if _wants_help(argv, _VALUE_OPTIONS):
        print(_RUN_HELP, flush=True)
        return 0
    env_map: Mapping[str, str] = os.environ if env is None else env
    try:
        args = parse_run_args(argv)
        if args.kind == "light":
            try:
                light_mod = importlib.import_module("boxq.light")
            except ModuleNotFoundError as err:
                if err.name == "boxq.light":
                    raise BoxError(EX_USAGE, "--light is not ready") from err
                raise
            main_light = getattr(light_mod, "main_light", None)
            if main_light is None:
                raise BoxError(EX_USAGE, "--light is not ready")
            return int(main_light(args, env_map))

        cdir = config.conf_dir(env_map)
        sdir = config.state_dir(env_map)
        boxes = config.load_boxes(cdir)
        qconf = config.load_queue_config(cdir)
        try:
            clock = Clock.from_env(env_map)
        except ValueError as err:
            raise BoxError(EX_USAGE, str(err)) from err

        pass_s: float | None = None
        raw_pass = env_map.get("BOX_PASS_S")
        if raw_pass:
            try:
                pass_s = float(raw_pass)
            except ValueError as err:
                raise BoxError(EX_USAGE, f"bad BOX_PASS_S: {raw_pass!r}") from err

        pid = os.getpid()
        agent = identity.resolve_agent(args.agent, env_map, pid)
        validated = runner.validate(args, boxes, qconf)
        for warning in validated.warnings:
            print(f"box: {warning}", file=sys.stderr, flush=True)
        hint = estimate_hint(args.label, validated.est_s, sdir)
        if hint is not None:
            print(hint, file=sys.stderr, flush=True)

        cancel = threading.Event()
        got_signal: list[int] = []
        signalled = False

        def _on_signal(signum: int, _frame: FrameType | None) -> None:
            nonlocal signalled
            if not got_signal:
                got_signal.append(signum)
            if not signalled:
                signalled = True
                cancel.set()

        with _signal_handlers(_on_signal):
            if got_signal:
                return 130 if got_signal[0] == signal.SIGINT else EX_CANCELLED

            pstart = liveness.pid_start(pid)
            pid_start_val = 0 if pstart is None else pstart
            store = QueueStore(sdir)
            req = runner.submit(
                store=store,
                boxes=boxes,
                qconf=qconf,
                v=validated,
                args=args,
                agent=agent,
                clock=clock,
                pid=pid,
                pid_start=pid_start_val,
                cwd=args.cwd if args.cwd is not None else os.getcwd(),
                state_dir=sdir,
            )

            waiter = runner.Waiter(
                store=store,
                conf_dir=cdir,
                state_dir=sdir,
                request=req,
                clock=clock,
                err=sys.stderr,
                pass_s=pass_s,
            )

            try:
                started = waiter.wait(stop=cancel)
            except BoxError:
                if got_signal:
                    waiter.withdraw()
                    return 130 if got_signal[0] == signal.SIGINT else EX_CANCELLED
                raise

            rc = EX_CANCELLED
            reason = "cancelled"
            try:
                rc, reason = runner.run_job(
                    started=started,
                    cmd=args.cmd,
                    clock=clock,
                    out=sys.stdout,
                    err=sys.stderr,
                    cancel=cancel,
                    push=args.push,
                    pull=args.pull,
                    cwd=args.cwd,
                    quiet=args.quiet,
                )
                if (
                    reason == "cancelled"
                    and got_signal
                    and got_signal[0] == signal.SIGINT
                ):
                    rc = 130
            finally:
                runner.finish(
                    store=store,
                    state_dir=sdir,
                    started=started,
                    rc=rc,
                    reason=reason,
                    clock=clock,
                )
            return rc
    except BoxError as err:
        print(f"box: {err.message}", file=sys.stderr, flush=True)
        return err.code


@dataclass
class ModeArgs:
    """Parsed command-line options for box-mode."""

    target: str
    mode: str
    until_text: str | None = None
    note: str | None = None
    slots: int | None = None
    cancel_queue: bool = False
    stop_running: bool = False


def parse_until(text: str, now: float) -> float:
    """Parse HH:MM, +DUR, or ISO text into queue epoch seconds."""
    raw = text.strip()
    if not raw:
        raise BoxError(EX_USAGE, f"bad --until value '{text}'")

    if raw.startswith("+"):
        rest = raw[1:]
        if not rest or rest[0].isspace():
            raise BoxError(EX_USAGE, f"bad --until value '{text}'")
        try:
            dur_s = parse_duration(rest, "m")
        except ValueError as err:
            raise BoxError(EX_USAGE, f"bad --until value '{text}'") from err
        assert dur_s is not None
        return now + dur_s

    match = _HHMM_RE.fullmatch(raw)
    if match is not None:
        hour = int(match.group(1))
        minute = int(match.group(2))
        if hour > 23 or minute > 59:
            raise BoxError(EX_USAGE, f"bad --until value '{text}'")
        now_dt = datetime.fromtimestamp(now).astimezone()
        day = now_dt.date()
        cand_ts = (
            datetime(day.year, day.month, day.day, hour, minute)
            .astimezone()
            .timestamp()
        )
        if cand_ts <= now:
            next_day = day + timedelta(days=1)
            cand_ts = (
                datetime(next_day.year, next_day.month, next_day.day, hour, minute)
                .astimezone()
                .timestamp()
            )
        return cand_ts

    try:
        ts = parse_iso(raw)
    except ValueError as err:
        raise BoxError(EX_USAGE, f"bad --until value '{text}'") from err
    if not math.isfinite(ts):
        raise BoxError(EX_USAGE, f"bad --until value '{text}'")
    return ts


def parse_mode_args(argv: list[str]) -> ModeArgs:
    """Parse box-mode arguments and validate mode and option syntax."""
    if len(argv) < 2:
        raise BoxError(EX_USAGE, _MODE_USAGE)

    target = argv[0]
    if target in ("-h", "--help"):
        raise BoxError(EX_USAGE, _MODE_USAGE)
    if target.startswith("-"):
        raise BoxError(EX_USAGE, f"unknown option '{target}'")

    raw_mode = argv[1]
    mode = "shared" if raw_mode == "release" else raw_mode
    if mode not in _VALID_MODES:
        raise BoxError(EX_USAGE, f"unknown mode '{raw_mode}'")

    until_text: str | None = None
    note: str | None = None
    slots: int | None = None
    cancel_queue = False
    stop_running = False

    i = 2
    while i < len(argv):
        arg = argv[i]
        if arg.startswith("--") and "=" in arg:
            opt, eq_val = arg.split("=", 1)
            has_eq = True
        else:
            opt = arg
            eq_val = None
            has_eq = False

        if opt in _MODE_FLAG_OPTIONS:
            if has_eq:
                raise BoxError(EX_USAGE, f"option '{opt}' takes no value")
            if opt == "--cancel-queue":
                cancel_queue = True
            elif opt == "--stop-running":
                stop_running = True
            i += 1
            continue

        if opt in _MODE_VALUE_OPTIONS:
            if has_eq:
                assert eq_val is not None
                val = eq_val
                i += 1
            else:
                if i + 1 >= len(argv):
                    raise BoxError(EX_USAGE, f"{opt} needs a value")
                val = argv[i + 1]
                i += 2

            if opt == "--until":
                if val == "":
                    raise BoxError(EX_USAGE, "--until needs a value")
                until_text = val
            elif opt == "--note":
                if "\n" in val or "\r" in val:
                    raise BoxError(EX_USAGE, "--note must not contain a newline")
                note = val
            elif opt == "--slots":
                if val == "":
                    raise BoxError(EX_USAGE, "--slots needs a value")
                try:
                    parsed_slots = int(val)
                except ValueError as err:
                    raise BoxError(EX_USAGE, f"bad --slots value '{val}'") from err
                if parsed_slots < 1:
                    raise BoxError(EX_USAGE, f"bad --slots value '{val}'")
                slots = parsed_slots
            continue

        raise BoxError(EX_USAGE, f"unknown option '{arg}'")

    return ModeArgs(
        target=target,
        mode=mode,
        until_text=until_text,
        note=note,
        slots=slots,
        cancel_queue=cancel_queue,
        stop_running=stop_running,
    )


def main_cp(argv: list[str], env: Mapping[str, str] | None = None) -> int:
    """Run the box-cp command and return its exit code."""
    if _wants_help(argv):
        print(_CP_HELP, flush=True)
        return 0
    return copy.main_cp(argv, env)


def main_mode(argv: list[str], env: Mapping[str, str] | None = None) -> int:
    """Run the box-mode command and return its exit code."""
    if _wants_help(argv, _MODE_VALUE_OPTIONS):
        print(_MODE_HELP, flush=True)
        return 0
    env_map: Mapping[str, str] = os.environ if env is None else env
    try:
        args = parse_mode_args(argv)
        cdir = config.conf_dir(env_map)
        sdir = config.state_dir(env_map)
        try:
            clock = Clock.from_env(env_map)
        except ValueError as err:
            raise BoxError(EX_USAGE, str(err)) from err

        boxes = config.load_boxes(cdir)
        target = config.resolve_target(args.target, None, [], boxes)
        target_boxes = config.candidates(target, boxes)

        until_ts: float | None = None
        if args.until_text is not None:
            until_ts = parse_until(args.until_text, clock.now())
        until_iso = iso(until_ts) if until_ts is not None else None
        note_val = args.note if args.note else None

        foreign_lines: list[str] = []
        drain_lines: list[str] = []
        store = QueueStore(sdir)
        with store.locked(exclusive=True):
            boxes = config.load_boxes(cdir)
            target = config.resolve_target(args.target, None, [], boxes)
            target_boxes = config.candidates(target, boxes)
            target_set = set(target_boxes)

            for box_name in target_boxes:
                updates: dict[str, str | None] = {
                    "mode": args.mode,
                    "mode_until": until_iso,
                    "mode_note": note_val,
                }
                if args.slots is not None:
                    updates["slots"] = str(args.slots)
                config.set_box_keys(cdir, box_name, **updates)

            if args.cancel_queue or args.stop_running:
                state = store.load()
                now = clock.now()

                if args.cancel_queue:
                    kept: list[Request] = []
                    cancelled = False
                    for req in state.requests:
                        if (
                            req.state == "waiting"
                            and req.target.pinned()
                            and req.target.boxes is not None
                            and req.target.boxes[0] in target_set
                        ):
                            bname = req.target.boxes[0]
                            reason = (
                                f"cancelled by the owner (box-mode {bname} {args.mode})"
                            )
                            if note_val is not None:
                                reason = f"{reason}: {note_val}"
                            state.tombstones.append(
                                Tombstone(
                                    id=req.id,
                                    reason=reason,
                                    at=now,
                                    code=EX_CANCELLED,
                                )
                            )
                            cancelled = True
                        else:
                            kept.append(req)
                    if cancelled:
                        state.requests = kept
                        store.save(state)

                if args.stop_running:
                    running_keys: set[tuple[str, str]] = set()
                    for req in state.running():
                        if req.box:
                            running_keys.add((req.box, req.id))
                        if req.box in target_set and liveness.pid_alive(
                            req.pid, req.pid_start
                        ):
                            try:
                                os.kill(req.pid, signal.SIGTERM)
                            except ProcessLookupError:
                                pass

                    for box_name in target_boxes:
                        cfg = boxes[box_name]
                        bdir = cleanup.box_dir(sdir, box_name)
                        seen_pids: set[str] = set()
                        for num in cleanup.slot_numbers(bdir, cfg.slots):
                            if not liveness.slot_busy(bdir, num):
                                continue
                            info = liveness.read_slot_info(bdir, num)
                            info_id = info.get("id", "").strip()
                            if info_id and (box_name, info_id) in running_keys:
                                continue
                            pid_key = info.get("pid", "").strip()
                            if pid_key:
                                if pid_key in seen_pids:
                                    continue
                                seen_pids.add(pid_key)
                                pid_text = pid_key
                            else:
                                pid_text = "unknown"
                            foreign_lines.append(
                                f"box: slot {num} runs a job of an older box-run "
                                f"(pid {pid_text}); stop it by hand if necessary"
                            )

            if args.mode == "drain":
                new_boxes = config.load_boxes(cdir)
                state = store.load()
                now = clock.now()
                kept_drain: list[Request] = []
                drained = False
                for req in state.requests:
                    if req.state == "waiting":
                        text = config.drain_refusal(req.target, new_boxes)
                        if text is not None:
                            state.tombstones.append(
                                Tombstone(
                                    id=req.id,
                                    reason=text,
                                    at=now,
                                    code=EX_CANCELLED,
                                )
                            )
                            drain_lines.append(
                                f"box: {req.id} (agent {req.agent}) left the queue: {text}"
                            )
                            drained = True
                            continue
                    kept_drain.append(req)
                if drained:
                    state.requests = kept_drain
                    store.save(state)

        for line in foreign_lines:
            print(line, file=sys.stderr, flush=True)
        for line in drain_lines:
            print(line, file=sys.stderr, flush=True)

        snap = views.take_snapshot(cdir, sdir, clock)
        print(views.status_text(snap, only=target_boxes), flush=True)
        return 0
    except BoxError as err:
        print(f"box: {err.message}", file=sys.stderr, flush=True)
        return err.code


@dataclass
class QueueArgs:
    """Parsed command-line options for box-queue."""

    action: str
    target: str | None = None
    as_json: bool = False
    any_list: list[str] | None = None
    tags: list[str] = field(default_factory=list)
    exclusive: bool = False
    est_text: str | None = None
    label: str | None = None
    req_id: str | None = None
    reason: str | None = None
    priority: int = 10
    before_id: str | None = None
    box_arg: str | None = None
    limit_free: bool = False


def _split_opt(arg: str) -> tuple[str, str | None, bool]:
    """Split a long option with '=' into (option, value, has_eq)."""
    if arg.startswith("--") and "=" in arg:
        opt, eq_val = arg.split("=", 1)
        return opt, eq_val, True
    return arg, None, False


def _take_opt_value(
    argv: list[str],
    index: int,
    opt: str,
    eq_val: str | None,
    has_eq: bool,
) -> tuple[str, int]:
    """Read one option value and return (value, next_index)."""
    if has_eq:
        assert eq_val is not None
        return eq_val, index + 1
    if index + 1 >= len(argv):
        raise BoxError(EX_USAGE, f"{opt} needs a value")
    return argv[index + 1], index + 2


def _parse_any_value(val: str) -> list[str]:
    """Parse a comma-separated box list for --any."""
    parts = [item.strip() for item in val.split(",")]
    if not parts or any(not item for item in parts):
        raise BoxError(EX_USAGE, f"bad --any value '{val}'")
    return parts


def _parse_queue_subcommand(subcmd: str, rest: list[str]) -> QueueArgs:
    """Parse one queue change subcommand and its options."""
    req_id: str | None = None
    reason: str | None = None
    priority = 10
    before_id: str | None = None
    box_arg: str | None = None
    limit_free = False
    est_text: str | None = None

    i = 0
    while i < len(rest):
        arg = rest[i]
        if arg in ("-h", "--help"):
            raise BoxError(EX_USAGE, _QUEUE_USAGE)
        if not arg.startswith("-"):
            if req_id is not None:
                raise BoxError(EX_USAGE, f"unexpected argument '{arg}'")
            req_id = arg
            i += 1
            continue

        opt, eq_val, has_eq = _split_opt(arg)

        if subcmd == "cancel" and opt == "--reason":
            val, i = _take_opt_value(rest, i, opt, eq_val, has_eq)
            cleaned = val.strip()
            reason = cleaned if cleaned else None
            continue

        if subcmd == "bump" and opt == "--priority":
            val, i = _take_opt_value(rest, i, opt, eq_val, has_eq)
            if val == "":
                raise BoxError(EX_USAGE, "--priority needs a value")
            try:
                priority = int(val)
            except ValueError as err:
                raise BoxError(EX_USAGE, f"bad --priority value '{val}'") from err
            continue

        if subcmd == "move" and opt == "--before":
            val, i = _take_opt_value(rest, i, opt, eq_val, has_eq)
            if val == "":
                raise BoxError(EX_USAGE, "--before needs a value")
            before_id = val
            continue

        if subcmd == "retarget" and opt == "--box":
            val, i = _take_opt_value(rest, i, opt, eq_val, has_eq)
            if val == "":
                raise BoxError(EX_USAGE, "--box needs a value")
            box_arg = val
            continue

        if subcmd == "set" and opt == "--limit-free":
            if has_eq:
                raise BoxError(EX_USAGE, f"option '{opt}' takes no value")
            limit_free = True
            i += 1
            continue

        if subcmd == "set" and opt == "--est":
            val, i = _take_opt_value(rest, i, opt, eq_val, has_eq)
            if val == "":
                raise BoxError(EX_USAGE, "--est needs a value")
            est_text = val
            continue

        raise BoxError(EX_USAGE, f"unknown option '{arg}'")

    if req_id is None:
        raise BoxError(EX_USAGE, f"{subcmd} needs a request id")
    if subcmd == "move" and before_id is None:
        raise BoxError(EX_USAGE, "move needs --before <id>")
    if subcmd == "retarget" and box_arg is None:
        raise BoxError(EX_USAGE, "retarget needs --box NAME|@class")
    if subcmd == "set" and not limit_free and est_text is None:
        raise BoxError(EX_USAGE, "set needs --limit-free or --est DUR")

    return QueueArgs(
        action=subcmd,
        req_id=req_id,
        reason=reason,
        priority=priority,
        before_id=before_id,
        box_arg=box_arg,
        limit_free=limit_free,
        est_text=est_text,
    )


def parse_queue_args(argv: list[str]) -> QueueArgs:
    """Parse box-queue arguments and validate subcommand and option syntax."""
    if argv and argv[0] in ("-h", "--help"):
        raise BoxError(EX_USAGE, _QUEUE_USAGE)
    if argv and argv[0] in _QUEUE_SUBCOMMANDS:
        return _parse_queue_subcommand(argv[0], argv[1:])

    target: str | None = None
    as_json = False
    seen_what_if = False
    seen_history = False
    exclusive = False
    any_list: list[str] | None = None
    tags: list[str] = []
    est_text: str | None = None
    label: str | None = None

    i = 0
    while i < len(argv):
        arg = argv[i]
        if arg in ("-h", "--help"):
            raise BoxError(EX_USAGE, _QUEUE_USAGE)
        if not arg.startswith("-"):
            if target is not None:
                raise BoxError(EX_USAGE, f"unexpected argument '{arg}'")
            target = arg
            i += 1
            continue

        opt, eq_val, has_eq = _split_opt(arg)

        if opt in ("--json", "--what-if", "--history", "--exclusive"):
            if has_eq:
                raise BoxError(EX_USAGE, f"option '{opt}' takes no value")
            if opt == "--json":
                as_json = True
            elif opt == "--what-if":
                seen_what_if = True
            elif opt == "--history":
                seen_history = True
            elif opt == "--exclusive":
                exclusive = True
            i += 1
            continue

        if opt in ("--any", "--tag", "--est", "--label"):
            val, i = _take_opt_value(argv, i, opt, eq_val, has_eq)
            if val == "":
                raise BoxError(EX_USAGE, f"{opt} needs a value")
            if opt == "--any":
                parts = _parse_any_value(val)
                if any_list is None:
                    any_list = []
                any_list.extend(parts)
            elif opt == "--tag":
                tags.append(val)
            elif opt == "--est":
                est_text = val
            elif opt == "--label":
                label = val
            continue

        raise BoxError(EX_USAGE, f"unknown option '{arg}'")

    if seen_what_if and seen_history:
        raise BoxError(EX_USAGE, "cannot use --what-if and --history together")

    if seen_history:
        if (
            target is not None
            or any_list is not None
            or tags
            or exclusive
            or est_text is not None
        ):
            raise BoxError(EX_USAGE, "option is not valid with --history")
        return QueueArgs(action="history", label=label, as_json=as_json)

    if seen_what_if:
        if label is not None:
            raise BoxError(EX_USAGE, "cannot use --label with --what-if")
        if est_text is None:
            raise BoxError(EX_USAGE, "--what-if needs --est DUR")
        return QueueArgs(
            action="what-if",
            target=target,
            as_json=as_json,
            any_list=any_list,
            tags=tags,
            exclusive=exclusive,
            est_text=est_text,
        )

    if label is not None:
        raise BoxError(EX_USAGE, "cannot use --label without --history")
    if any_list is not None:
        raise BoxError(EX_USAGE, "cannot use --any without --what-if")
    if tags:
        raise BoxError(EX_USAGE, "cannot use --tag without --what-if")
    if exclusive:
        raise BoxError(EX_USAGE, "cannot use --exclusive without --what-if")
    if est_text is not None:
        raise BoxError(EX_USAGE, "cannot use --est without --what-if")

    return QueueArgs(action="show", target=target, as_json=as_json)


def _parse_est_seconds(text: str) -> int:
    """Parse an --est duration text and enforce the 1m minimum."""
    try:
        parsed = parse_duration(text, "m")
    except ValueError as err:
        raise BoxError(EX_USAGE, f"bad --est value '{text}'") from err
    assert parsed is not None
    if parsed < _MIN_EST_S:
        raise BoxError(
            EX_USAGE,
            f"estimate {format_duration(parsed)} is too short (minimum 1m)",
        )
    return parsed


def _rel_duration(eta: float, now: float) -> str:
    """Format the queue time left until eta."""
    rem_s = max(0.0, eta - now)
    if rem_s < 60.0:
        return format_duration(rem_s)
    rounded_s = round(rem_s / 60.0) * 60
    return format_duration(rounded_s)


def _hhmm_ceil(value: float) -> str:
    """Format epoch seconds as local HH:MM and round partial minutes up."""
    rounded = math.ceil((value - _CEIL_EPS) / 60.0) * 60.0
    return hhmm(rounded)


def _filter_snapshot(snap: views.Snapshot, target_boxes: list[str]) -> views.Snapshot:
    """Return a snapshot view limited to target_boxes and their requests."""
    target_set = set(target_boxes)
    filtered_boxes = {
        name: cfg for name, cfg in snap.boxes.items() if name in target_set
    }
    filtered_running = [job for job in snap.running if job.box in target_set]
    filtered_slots = {
        name: sv for name, sv in snap.slots.items() if name in target_set
    }
    filtered_light = {
        name: cnt for name, cnt in snap.light.items() if name in target_set
    }

    filtered_requests: list[Request] = []
    for req in snap.state.requests:
        if req.state == "waiting":
            cands = config.candidates(req.target, snap.boxes)
            if any(box_name in target_set for box_name in cands):
                filtered_requests.append(req)
        elif req.state == "running" and req.box in target_set:
            filtered_requests.append(req)

    filtered_state = QueueState(
        version=snap.state.version,
        next_seq=snap.state.next_seq,
        reset_epoch=snap.state.reset_epoch,
        requests=filtered_requests,
        tombstones=list(snap.state.tombstones),
        extra=dict(snap.state.extra),
    )
    return views.Snapshot(
        now=snap.now,
        boxes=filtered_boxes,
        qconf=snap.qconf,
        state=filtered_state,
        running=filtered_running,
        plan=snap.plan,
        slots=filtered_slots,
        light=filtered_light,
    )


def _format_what_if_text(entry: PlanEntry, now: float) -> str:
    """Format one text summary line for a what-if plan entry."""
    if entry.box is not None and entry.eta is not None:
        tilde = "~" if entry.approximate else ""
        in_text = _rel_duration(entry.eta, now)
        eta_part = f"ETA {tilde}{hhmm(entry.eta)} (in {in_text})"
        if entry.eta_latest is not None:
            eta_part = f"{eta_part}, latest {_hhmm_ceil(entry.eta_latest)}"
        return f"what-if: probable box {entry.box}; position {entry.position}; {eta_part}"

    if entry.eta is not None:
        tilde = "~" if entry.approximate else ""
        in_text = _rel_duration(entry.eta, now)
        reason_part = f" ({entry.reason})" if entry.reason else ""
        return (
            f"what-if: no box; position {entry.position}; "
            f"ETA {tilde}{hhmm(entry.eta)} (in {in_text}){reason_part}"
        )

    reason_part = f" ({entry.reason})" if entry.reason else ""
    return f"what-if: no box; position {entry.position}; ETA unknown{reason_part}"


def _is_finite_number(value: Any) -> bool:
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(value)
    )


def _format_history_text(
    entries: list[dict[str, Any]],
    label: str | None,
    median_ratio: float | None,
) -> str:
    """Format history entries as an aligned table with an optional median ratio."""
    lines: list[str] = []
    if not entries:
        lines.append("history: (empty)")
    else:
        rows: list[tuple[str, ...]] = []
        for item in entries:
            req_id = str(item.get("id") or "-")
            raw_label = item.get("label")
            label_cell = str(raw_label) if raw_label else "-"
            box_cell = str(item.get("box") or "-")

            est_s = item.get("est_s")
            real_s = item.get("real_s")
            est_cell = (
                format_duration(float(est_s))
                if _is_finite_number(est_s) and float(est_s) >= 0.0
                else "-"
            )
            real_cell = (
                format_duration(float(real_s))
                if _is_finite_number(real_s) and float(real_s) >= 0.0
                else "-"
            )
            if (
                _is_finite_number(est_s)
                and float(est_s) > 0.0
                and _is_finite_number(real_s)
                and float(real_s) >= 0.0
            ):
                ratio_cell = f"{float(real_s) / float(est_s):.2f}x"
            else:
                ratio_cell = "-"

            raw_rc = item.get("rc")
            if isinstance(raw_rc, int) and not isinstance(raw_rc, bool):
                rc_cell = str(raw_rc)
            elif item.get("end") == "lost":
                rc_cell = "lost"
            else:
                rc_cell = "-"

            rows.append(
                (req_id, label_cell, box_cell, est_cell, real_cell, ratio_cell, rc_cell)
            )

        all_rows = [_HISTORY_HEADERS, *rows]
        widths = [
            max(_HISTORY_MIN_WIDTHS[col], *(len(row[col]) for row in all_rows))
            for col in range(len(_HISTORY_MIN_WIDTHS))
        ]
        for row in all_rows:
            padded = [f"{row[col]:<{widths[col]}}" for col in range(len(widths))]
            padded.append(row[-1])
            lines.append("  ".join(padded))

    if label is not None:
        if median_ratio is not None:
            lines.append(f"median ratio ({label}): {median_ratio:.2f}x")
        else:
            lines.append(f"median ratio ({label}): -")

    return "\n".join(lines)


def _require_admin(admin: bool, action: str) -> None:
    """Raise EX_USAGE when an owner-only queue action lacks admin permission."""
    if not admin:
        raise BoxError(EX_USAGE, f"{action} needs BOX_LEAD_ADMIN=1")


def main_queue(argv: list[str], env: Mapping[str, str] | None = None) -> int:
    """Run the box-queue command and return its exit code."""
    if _wants_help(argv, _QUEUE_VALUE_OPTIONS):
        print(_QUEUE_HELP, flush=True)
        return 0
    env_map: Mapping[str, str] = os.environ if env is None else env
    try:
        args = parse_queue_args(argv)
        cdir = config.conf_dir(env_map)
        sdir = config.state_dir(env_map)

        if args.action == "history":
            hist = History(sdir)
            all_entries = hist.entries()
            if args.label is not None:
                entries = [
                    item for item in all_entries if item.get("label") == args.label
                ]
                median_ratio = hist.ratio(args.label)
            else:
                entries = all_entries
                median_ratio = None
            if args.as_json:
                print(json.dumps(entries, indent=2), flush=True)
            else:
                print(
                    _format_history_text(entries, args.label, median_ratio),
                    flush=True,
                )
            return 0

        try:
            clock = Clock.from_env(env_map)
        except ValueError as err:
            raise BoxError(EX_USAGE, str(err)) from err

        if args.action == "show":
            if args.target is not None:
                boxes = config.load_boxes(cdir)
                config.resolve_target(args.target, None, [], boxes)
            snap = views.take_snapshot(cdir, sdir, clock)
            view_snap = snap
            if args.target is not None:
                target = config.resolve_target(args.target, None, [], snap.boxes)
                target_boxes = config.candidates(target, snap.boxes)
                view_snap = _filter_snapshot(snap, target_boxes)
            if args.as_json:
                print(json.dumps(views.queue_json(view_snap), indent=2), flush=True)
            else:
                print(views.queue_text(view_snap), flush=True)
            return 0

        if args.action == "what-if":
            assert args.est_text is not None
            est_s = _parse_est_seconds(args.est_text)
            me = identity.default_agent(env_map, os.getpid())
            kind = "exclusive" if args.exclusive else "shared"

            store = QueueStore(sdir)
            with store.locked(exclusive=False):
                now = clock.now()
                boxes = config.load_boxes(cdir)
                qconf = config.load_queue_config(cdir)
                target = config.resolve_target(
                    args.target, args.any_list, args.tags, boxes
                )
                state = store.load()
                running = cleanup.collect_running(state, boxes, sdir, now, qconf)

            hard_s = qconf.hard_s(est_s)
            agent_round = sum(
                1
                for req in state.requests
                if req.agent == me and req.state in ("waiting", "running")
            )
            temp_req = Request(
                id="what-if",
                seq=state.next_seq,
                agent=me,
                label="",
                kind=kind,
                slots=1 if kind == "shared" else 0,
                est_s=est_s,
                hard_s=hard_s,
                target=target,
                pid=os.getpid(),
                pid_start=0,
                cwd=os.getcwd(),
                cmd="",
                submitted=now,
                wait_until=None,
                heartbeat=time.time(),
                priority=0,
                round=agent_round,
                frozen=False,
                sub=0,
                reserved_box=None,
                state="waiting",
                box=None,
                started=None,
            )
            waiting_copy = list(state.waiting())
            waiting_copy.append(temp_req)
            plan = schedule.full_plan(now, boxes, running, waiting_copy, qconf)
            entry = plan.entries["what-if"]
            snap = views.Snapshot(
                now=now,
                boxes=boxes,
                qconf=qconf,
                state=state,
                running=running,
                plan=plan,
                slots={},
                light={},
            )
            if args.as_json:
                data = views.entry_json(snap, None, entry, target, kind, est_s, hard_s)
                print(json.dumps(data, indent=2), flush=True)
            else:
                print(_format_what_if_text(entry, now), flush=True)
            return 0

        me = identity.default_agent(env_map, os.getpid())
        admin = env_map.get("BOX_LEAD_ADMIN") == "1"
        assert args.req_id is not None
        store = QueueStore(sdir)

        if args.action == "cancel":
            with store.locked(exclusive=True):
                state = store.load()
                req = state.find(args.req_id)
                if req is None:
                    raise BoxError(EX_USAGE, f"unknown request '{args.req_id}'")
                if req.agent != me and not admin:
                    raise BoxError(
                        EX_USAGE,
                        f"{req.id} belongs to agent {req.agent}; "
                        "only the owner can cancel it (BOX_LEAD_ADMIN=1)",
                    )
                if req.state == "waiting":
                    base_reason = (
                        "cancelled by the owner"
                        if admin
                        else f"cancelled by agent {me}"
                    )
                    reason = (
                        f"{base_reason}: {args.reason}"
                        if args.reason is not None
                        else base_reason
                    )
                    state.requests = [
                        item for item in state.requests if item.id != req.id
                    ]
                    state.tombstones.append(
                        Tombstone(
                            id=req.id,
                            reason=reason,
                            at=clock.now(),
                            code=EX_CANCELLED,
                        )
                    )
                    store.save(state)
                    out_line = f"cancelled {req.id} ({reason})"
                else:
                    signalled = False
                    if liveness.pid_alive(req.pid, req.pid_start):
                        try:
                            os.kill(req.pid, signal.SIGTERM)
                        except ProcessLookupError:
                            signalled = False
                        else:
                            signalled = True
                    if signalled:
                        out_line = f"sent SIGTERM to {req.id} (pid {req.pid})"
                    else:
                        out_line = (
                            f"no signal sent to {req.id}: "
                            f"pid {req.pid} is not alive or was reused"
                        )
            print(out_line, flush=True)
            return 0

        if args.action == "bump":
            _require_admin(admin, "bump")
            with store.locked(exclusive=True):
                state = store.load()
                req = state.find(args.req_id)
                if req is None:
                    raise BoxError(EX_USAGE, f"unknown request '{args.req_id}'")
                if req.state != "waiting":
                    raise BoxError(
                        EX_USAGE, f"{req.id} is not in the waiting state ({req.state})"
                    )
                req.priority = args.priority
                store.save(state)
                out_line = f"bumped {req.id}: priority={req.priority}"
            print(out_line, flush=True)
            return 0

        if args.action == "move":
            _require_admin(admin, "move")
            assert args.before_id is not None
            if args.req_id == args.before_id:
                raise BoxError(EX_USAGE, f"cannot move {args.req_id} before itself")
            with store.locked(exclusive=True):
                state = store.load()
                req = state.find(args.req_id)
                if req is None:
                    raise BoxError(EX_USAGE, f"unknown request '{args.req_id}'")
                before_req = state.find(args.before_id)
                if before_req is None:
                    raise BoxError(EX_USAGE, f"unknown request '{args.before_id}'")
                if req.state != "waiting":
                    raise BoxError(
                        EX_USAGE, f"{req.id} is not in the waiting state ({req.state})"
                    )
                if before_req.state != "waiting":
                    raise BoxError(
                        EX_USAGE,
                        f"{before_req.id} is not in the waiting state ({before_req.state})",
                    )
                req.priority = before_req.priority
                req.sub = before_req.sub - 1
                store.save(state)
                out_line = (
                    f"moved {req.id} before {before_req.id} "
                    f"(priority={req.priority}, sub={req.sub})"
                )
            print(out_line, flush=True)
            return 0

        if args.action == "retarget":
            _require_admin(admin, "retarget")
            assert args.box_arg is not None
            with store.locked(exclusive=True):
                boxes = config.load_boxes(cdir)
                new_target = config.resolve_target(args.box_arg, None, [], boxes)
                state = store.load()
                req = state.find(args.req_id)
                if req is None:
                    raise BoxError(EX_USAGE, f"unknown request '{args.req_id}'")
                if req.state != "waiting":
                    raise BoxError(
                        EX_USAGE, f"{req.id} is not in the waiting state ({req.state})"
                    )
                req.target = new_target
                req.frozen = False
                req.reserved_box = None
                store.save(state)
                out_line = f"retargeted {req.id} to {new_target.text()}"
            print(out_line, flush=True)
            return 0

        if args.action == "set":
            if args.limit_free:
                _require_admin(admin, "set --limit-free")
            new_est_s = (
                _parse_est_seconds(args.est_text)
                if args.est_text is not None
                else None
            )
            with store.locked(exclusive=True):
                boxes = config.load_boxes(cdir)
                qconf = config.load_queue_config(cdir)
                state = store.load()
                req = state.find(args.req_id)
                if req is None:
                    raise BoxError(EX_USAGE, f"unknown request '{args.req_id}'")
                changes: list[str] = []
                if args.limit_free:
                    if req.state != "waiting":
                        raise BoxError(
                            EX_USAGE,
                            f"{req.id} is not in the waiting state ({req.state})",
                        )
                    req.limit_free = True
                    changes.append("limit_free=true")
                if new_est_s is not None:
                    if req.state == "waiting":
                        if req.agent != me and not admin:
                            raise BoxError(
                                EX_USAGE,
                                f"{req.id} belongs to agent {req.agent}; "
                                "only the owner can change it (BOX_LEAD_ADMIN=1)",
                            )
                        cand_names = config.candidates(req.target, boxes)
                        if not cand_names:
                            raise BoxError(
                                EX_USAGE, f"no box matches {req.target.text()}"
                            )
                        if not any(
                            new_est_s <= boxes[name].max_est(req.kind)
                            for name in cand_names
                        ):
                            max_limit = max(
                                boxes[name].max_est(req.kind) for name in cand_names
                            )
                            raise BoxError(
                                EX_USAGE,
                                f"estimate {format_duration(new_est_s)} is above "
                                f"max_est_{req.kind} ({format_duration(max_limit)}) "
                                f"for {req.target.text()}",
                            )
                        req.est_s = new_est_s
                        req.hard_s = qconf.hard_s(new_est_s)
                        changes.append(
                            f"est={format_duration(req.est_s)}, "
                            f"hard={format_duration(req.hard_s)}"
                        )
                    else:
                        if not admin:
                            raise BoxError(
                                EX_USAGE,
                                f"set --est on active job {req.id} needs BOX_LEAD_ADMIN=1",
                            )
                        req.est_s = new_est_s
                        changes.append(
                            f"est={format_duration(req.est_s)} "
                            f"(hard limit stays {format_duration(req.hard_s)})"
                        )
                store.save(state)
                out_line = f"updated {req.id}: {'; '.join(changes)}"
            print(out_line, flush=True)
            return 0

        raise BoxError(EX_USAGE, f"unknown action '{args.action}'")
    except BoxError as err:
        print(f"box: {err.message}", file=sys.stderr, flush=True)
        return err.code


@dataclass
class StatusArgs:
    """Parsed command-line options for box-status."""

    targets: list[str] = field(default_factory=list)
    as_json: bool = False


def parse_status_args(argv: list[str]) -> StatusArgs:
    """Parse box-status arguments and validate option syntax."""
    targets: list[str] = []
    as_json = False

    for arg in argv:
        if arg in ("-h", "--help"):
            raise BoxError(EX_USAGE, _STATUS_USAGE)
        if not arg.startswith("-"):
            targets.append(arg)
            continue
        opt, _eq_val, has_eq = _split_opt(arg)
        if opt == "--json":
            if has_eq:
                raise BoxError(EX_USAGE, "option '--json' takes no value")
            as_json = True
            continue
        raise BoxError(EX_USAGE, f"unknown option '{arg}'")

    return StatusArgs(targets=targets, as_json=as_json)


def _resolve_status_boxes(
    targets: list[str], boxes: dict[str, config.BoxConfig]
) -> list[str] | None:
    """Resolve zero or more box or @class targets into unique box names."""
    if not targets:
        return None
    selected: list[str] = []
    for spec in targets:
        target = config.resolve_target(spec, None, [], boxes)
        for box_name in config.candidates(target, boxes):
            if box_name not in selected:
                selected.append(box_name)
    return selected


def main_status(argv: list[str], env: Mapping[str, str] | None = None) -> int:
    """Run the box-status command and return its exit code."""
    if _wants_help(argv):
        print(_STATUS_HELP, flush=True)
        return 0
    env_map: Mapping[str, str] = os.environ if env is None else env
    try:
        args = parse_status_args(argv)
        cdir = config.conf_dir(env_map)
        sdir = config.state_dir(env_map)
        try:
            clock = Clock.from_env(env_map)
        except ValueError as err:
            raise BoxError(EX_USAGE, str(err)) from err

        if args.targets:
            boxes = config.load_boxes(cdir)
            _resolve_status_boxes(args.targets, boxes)

        snap = views.take_snapshot(cdir, sdir, clock)
        selected = _resolve_status_boxes(args.targets, snap.boxes)

        if args.as_json:
            data = views.queue_json(snap)
            if selected is not None:
                selected_set = set(selected)
                boxes_by_name = {item["name"]: item for item in data["boxes"]}
                data["boxes"] = [
                    boxes_by_name[name]
                    for name in selected
                    if name in boxes_by_name
                ]
                data["queue"] = [
                    entry
                    for entry in data["queue"]
                    if entry["probable_box"] in selected_set
                ]
            print(json.dumps(data, indent=2), flush=True)
        else:
            print(views.status_text(snap, only=selected), flush=True)
        return 0
    except BoxError as err:
        print(f"box: {err.message}", file=sys.stderr, flush=True)
        return err.code


@dataclass
class ConfigArgs:
    """Parsed command-line options for box-config."""

    action: str
    no_ssh: bool = False


def parse_config_args(argv: list[str]) -> ConfigArgs:
    """Parse box-config arguments and validate subcommand and option syntax."""
    if not argv or argv[0] in ("-h", "--help"):
        raise BoxError(EX_USAGE, _CONFIG_USAGE)

    action = argv[0]
    rest = argv[1:]

    if action == "show":
        for arg in rest:
            if arg in ("-h", "--help"):
                raise BoxError(EX_USAGE, _CONFIG_USAGE)
            if arg.startswith("-"):
                raise BoxError(EX_USAGE, f"unknown option '{arg}'")
            raise BoxError(EX_USAGE, f"unexpected argument '{arg}'")
        return ConfigArgs(action="show")

    if action == "check":
        no_ssh = False
        for arg in rest:
            if arg in ("-h", "--help"):
                raise BoxError(EX_USAGE, _CONFIG_USAGE)
            if not arg.startswith("-"):
                raise BoxError(EX_USAGE, f"unexpected argument '{arg}'")
            opt, _eq_val, has_eq = _split_opt(arg)
            if opt == "--no-ssh":
                if has_eq:
                    raise BoxError(EX_USAGE, "option '--no-ssh' takes no value")
                no_ssh = True
                continue
            raise BoxError(EX_USAGE, f"unknown option '{arg}'")
        return ConfigArgs(action="check", no_ssh=no_ssh)

    if action.startswith("-"):
        raise BoxError(EX_USAGE, f"unknown option '{action}'")
    raise BoxError(EX_USAGE, f"unknown subcommand '{action}' ({_CONFIG_USAGE})")


def _agy_ssh_hosts(home: Path) -> dict[str, bool]:
    """Return the Host pattern words of <home>/.agy-docker/ssh/config.

    The value is True when the Host block can use a key: an IdentityFile of
    the block (or a default key when the block has none) is in the folder
    that agy-docker mounts at ~/.ssh.
    """
    folder = home / ".agy-docker" / "ssh"
    path = folder / "config"
    if not path.is_file():
        return {}
    blocks: list[tuple[list[str], list[str]]] = []
    for raw_line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        match = _SSH_HOST_LINE_RE.match(line)
        if match is not None:
            words: list[str] = []
            for word in match.group(1).split():
                if word.startswith("#"):
                    break
                cleaned = word.strip("\"'")
                if cleaned and not cleaned.startswith("!"):
                    words.append(cleaned)
            blocks.append((words, []))
            continue
        parts = line.split(None, 1)
        if blocks and len(parts) == 2 and parts[0].lower() == "identityfile":
            blocks[-1][1].append(parts[1].strip().strip("\"'"))

    def key_present(files: list[str]) -> bool:
        if not files:
            files = ["~/.ssh/id_rsa", "~/.ssh/id_ecdsa", "~/.ssh/id_ed25519"]
        for item in files:
            name = item
            if name.startswith("~/.ssh/"):
                name = name[len("~/.ssh/"):]
            candidate = folder / Path(name).name
            if candidate.exists():
                return True
        return False

    result: dict[str, bool] = {}
    for words, files in blocks:
        usable = key_present(files)
        for word in words:
            result[word] = result.get(word, False) or usable
    return result


def _matcher_covers_run_command(matcher: object) -> bool:
    """Return True when a PreToolUse hook matcher covers run_command."""
    if not isinstance(matcher, str):
        return False
    if matcher in ("", "*", "run_command"):
        return True
    try:
        return re.search(matcher, "run_command") is not None
    except re.error:
        return False


def _agy_box_guard_enabled(home: Path) -> bool:
    """Return True when <home>/.gemini/config/hooks.json enables a box-guard PreToolUse hook."""
    hooks_path = home / ".gemini" / "config" / "hooks.json"
    if not hooks_path.is_file():
        return False
    try:
        data = json.loads(hooks_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return False
    if not isinstance(data, dict):
        return False
    for hook_cfg in data.values():
        if not isinstance(hook_cfg, dict) or hook_cfg.get("enabled") is False:
            continue
        pre_groups = hook_cfg.get("PreToolUse")
        if not isinstance(pre_groups, list):
            continue
        for group in pre_groups:
            if not isinstance(group, dict):
                continue
            if not _matcher_covers_run_command(group.get("matcher", "")):
                continue
            handlers = group.get("hooks")
            if not isinstance(handlers, list):
                continue
            for handler in handlers:
                if not isinstance(handler, dict):
                    continue
                cmd = handler.get("command")
                if isinstance(cmd, str) and "box-guard" in cmd:
                    return True
    return False


def _format_config_show(
    boxes: dict[str, config.BoxConfig], qconf: config.QueueConfig
) -> str:
    """Format all box configurations and queue configuration values."""
    lines: list[str] = []
    if not boxes:
        lines.append("boxes: (none)")
    else:
        for box_name in sorted(boxes):
            cfg = boxes[box_name]
            if lines:
                lines.append("")
            mode_until_text = (
                iso(cfg.mode_until) if cfg.mode_until is not None else ""
            )
            threads_text = "" if cfg.threads is None else str(cfg.threads)
            lines.extend(
                [
                    f"box {cfg.name}:",
                    f"  name={cfg.name}",
                    f"  ssh={cfg.ssh}",
                    f"  hosts={' '.join(cfg.hosts)}",
                    f"  class={cfg.cls}",
                    f"  tags={' '.join(cfg.tags)}",
                    f"  slots={cfg.slots}",
                    f"  mode={cfg.mode}",
                    f"  mode_until={mode_until_text}",
                    f"  mode_note={cfg.mode_note}",
                    f"  os={cfg.os}",
                    f"  threads={threads_text}",
                    f"  perf_epoch={cfg.perf_epoch}",
                    f"  light_max={cfg.light_max}",
                    f"  max_est_shared={format_duration(cfg.max_est_shared)}",
                    f"  max_est_exclusive={format_duration(cfg.max_est_exclusive)}",
                    f"  transport={cfg.transport}",
                    f"  copy_tool={cfg.copy_tool}",
                ]
            )
            if cfg.light_rate_disabled:
                lines.append("  light_rate=0")
            elif (
                cfg.light_rate_count is not None
                and cfg.light_rate_window is not None
            ):
                lines.append(
                    f"  light_rate={cfg.light_rate_count}/"
                    f"{format_duration(cfg.light_rate_window)}"
                )
            if cfg.max_slots_per_agent is not None:
                lines.append(f"  max_slots_per_agent={cfg.max_slots_per_agent}")
            if cfg.max_queued_per_agent is not None:
                lines.append(f"  max_queued_per_agent={cfg.max_queued_per_agent}")
            if cfg.max_exclusive_per_agent is not None:
                lines.append(
                    f"  max_exclusive_per_agent={cfg.max_exclusive_per_agent}"
                )
            if cfg.preserve_cwd:
                lines.append("  preserve_cwd=true")
            if cfg.cgroup_slice:
                lines.append(f"  cgroup_slice={cfg.cgroup_slice}")
            if cfg.slot_cpus:
                lines.append(f"  slot_cpus={';'.join(cfg.slot_cpus)}")
            if cfg.slot_cpu_quota:
                lines.append(f"  slot_cpu_quota={cfg.slot_cpu_quota}")
            if cfg.light_cpus:
                lines.append(f"  light_cpus={cfg.light_cpus}")
            if cfg.light_cpu_quota:
                lines.append(f"  light_cpu_quota={cfg.light_cpu_quota}")

    lines.append("")
    lines.extend(
        [
            "queue:",
            f"  grace_factor={qconf.grace_factor}",
            f"  grace_min={format_duration(qconf.grace_min)}",
            f"  freeze_window={format_duration(qconf.freeze_window)}",
            f"  overrun_step={qconf.overrun_step}",
            f"  overrun_min={format_duration(qconf.overrun_min)}",
            f"  stop_margin={format_duration(qconf.stop_margin)}",
            f"  require_est={qconf.require_est}",
            f"  local_guard={qconf.local_guard}",
            f"  default_est_shared={format_duration(qconf.default_est_shared)}",
            f"  default_est_exclusive={format_duration(qconf.default_est_exclusive)}",
            f"  max_slots_per_agent={qconf.max_slots_per_agent}",
            f"  max_queued_per_agent={qconf.max_queued_per_agent}",
            f"  max_exclusive_per_agent={qconf.max_exclusive_per_agent}",
            f"  heartbeat_timeout={format_duration(qconf.heartbeat_timeout)}",
            f"  light_timeout={format_duration(qconf.light_timeout)}",
            f"  light_rate={qconf.light_rate_count}/{format_duration(qconf.light_rate_window)}",
            f"  copy_timeout={format_duration(qconf.copy_timeout)}",
            f"  copy_max={qconf.copy_max}",
            f"  tombstone_keep={format_duration(qconf.tombstone_keep)}",
        ]
    )
    return "\n".join(lines)


def main_config(argv: list[str], env: Mapping[str, str] | None = None) -> int:
    """Run the box-config command and return its exit code."""
    if _wants_help(argv):
        print(_CONFIG_HELP, flush=True)
        return 0
    env_map: Mapping[str, str] = os.environ if env is None else env
    try:
        args = parse_config_args(argv)
        cdir = config.conf_dir(env_map)
        boxes = config.load_boxes(cdir)

        if args.action == "show":
            qconf = config.load_queue_config(cdir)
            print(_format_config_show(boxes, qconf), flush=True)
            return 0

        problems = config.check_boxes(boxes)
        home = config.home_dir(env_map)
        agy_hosts = _agy_ssh_hosts(home)
        agy_guarded = _agy_box_guard_enabled(home)
        for box_name in sorted(boxes):
            cfg = boxes[box_name]
            checked_names: list[str] = []
            for host in (*cfg.hosts, cfg.ssh):
                if host and host not in checked_names:
                    checked_names.append(host)
            for host in checked_names:
                if host not in agy_hosts:
                    continue
                if agy_hosts[host]:
                    if not agy_guarded:
                        problems.append(
                            f"box {box_name}: the agy container ssh config names "
                            f"'{host}' and has its key, but ~/.gemini/config/hooks.json "
                            "has no enabled box-guard PreToolUse hook"
                        )
                else:
                    print(
                        f"box-config: note: the agy container ssh config names "
                        f"'{host}', but its key is not there; agy cannot connect",
                        flush=True,
                    )

        if not args.no_ssh:
            for box_name in sorted(boxes):
                cfg = boxes[box_name]
                if cfg.transport != "ssh":
                    continue
                try:
                    proc = subprocess.run(
                        [
                            "ssh",
                            "-o",
                            "BatchMode=yes",
                            "-o",
                            "ConnectTimeout=10",
                            cfg.ssh,
                            "true",
                        ],
                        stdin=subprocess.DEVNULL,
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.DEVNULL,
                        timeout=_SSH_CHECK_TIMEOUT_S,
                        check=False,
                    )
                except subprocess.TimeoutExpired:
                    problems.append(f"box {box_name}: ssh check timed out (20s)")
                except FileNotFoundError:
                    problems.append(
                        f"box {box_name}: ssh check failed (ssh not found)"
                    )
                else:
                    if proc.returncode != 0:
                        problems.append(
                            f"box {box_name}: ssh check failed "
                            f"(exit {proc.returncode})"
                        )

        if problems:
            for problem in problems:
                print(problem, flush=True)
            return 1

        print(f"box-config: {len(boxes)} boxes, no problems", flush=True)
        return 0
    except BoxError as err:
        print(f"box: {err.message}", file=sys.stderr, flush=True)
        return err.code


def main(argv: list[str] | None = None) -> int:
    """Dispatch a box queue CLI command by name."""
    args = list(sys.argv[1:] if argv is None else argv)
    if not args:
        print("box: unknown command", file=sys.stderr, flush=True)
        return EX_USAGE
    cmd_name = args[0]
    rest = args[1:]
    if cmd_name == "box-run":
        return main_run(rest)
    if cmd_name == "box-cp":
        return main_cp(rest)
    if cmd_name == "box-status":
        return main_status(rest)
    if cmd_name == "box-mode":
        return main_mode(rest)
    if cmd_name == "box-queue":
        return main_queue(rest)
    if cmd_name == "box-config":
        return main_config(rest)
    print(f"box: unknown command '{cmd_name}'", file=sys.stderr, flush=True)
    return EX_USAGE


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
