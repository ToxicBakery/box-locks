"""Concurrency tests for box-run, box-mode, box-queue, light jobs, and box-cp."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unittest

from boxq.duration import parse_duration
from tests.fakebox.env import (
    FAKE_AGENT,
    FakeEnv,
    kill_children,
    make_fake_env,
    pid_exists,
    wait_for,
)

_REQ_ID_RE = re.compile(r"^box:\s+(q\d+)\b")
_ETA_RE = re.compile(r"ETA\s+(?:\d{2}:\d{2}\s+->\s+)?(\d{2}:\d{2})\s+\(in\s+([^)]+)\)")


@dataclass
class LogEvent:
    """One parsed start or end event from the shared fake job log."""

    event: str
    box: str
    req_id: str
    real_time: float
    fields: dict[str, str]


@dataclass
class AgentRecord:
    """Parsed contents of one <log>.agent-<n> file."""

    path: Path
    meta: dict[str, str]
    stderr_lines: list[tuple[float, str]]
    exit_code: int | None

    def req_id(self) -> str | None:
        """Return the request id printed by box-run, or None."""
        for _ts, line in self.stderr_lines:
            match = _REQ_ID_RE.match(line)
            if match is not None:
                return match.group(1)
        return None


def _parse_log_events(log_path: Path) -> list[LogEvent]:
    """Parse all complete start and end lines from log_path."""
    if not log_path.is_file():
        return []
    events: list[LogEvent] = []
    for raw_line in log_path.read_text(encoding="utf-8").splitlines():
        parts = raw_line.strip().split()
        if len(parts) < 4:
            continue
        event, box, req_id, raw_ts = parts[0], parts[1], parts[2], parts[3]
        if event not in ("start", "end"):
            continue
        try:
            real_time = float(raw_ts)
        except ValueError:
            continue
        fields: dict[str, str] = {}
        for token in parts[4:]:
            if "=" in token:
                key, val = token.split("=", 1)
                fields[key] = val
        events.append(
            LogEvent(
                event=event,
                box=box,
                req_id=req_id,
                real_time=real_time,
                fields=fields,
            )
        )
    return events


def _parse_agent_file(path: Path) -> AgentRecord:
    """Parse one <log>.agent-<n> file."""
    meta: dict[str, str] = {}
    stderr_lines: list[tuple[float, str]] = []
    exit_code: int | None = None
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        if raw_line.startswith("stderr "):
            parts = raw_line.split(" ", 2)
            if len(parts) == 3:
                try:
                    ts = float(parts[1])
                except ValueError:
                    continue
                stderr_lines.append((ts, parts[2]))
            continue
        if "=" in raw_line:
            key, val = raw_line.split("=", 1)
            if key == "exit_code":
                try:
                    exit_code = int(val)
                except ValueError:
                    pass
            else:
                meta[key] = val
    return AgentRecord(
        path=path,
        meta=meta,
        stderr_lines=stderr_lines,
        exit_code=exit_code,
    )


def _agent_files(log_path: Path) -> list[Path]:
    """Return all <log>.agent-<n> files sorted by numeric index."""
    prefix = f"{log_path.name}.agent-"
    found: list[tuple[int, Path]] = []
    for entry in log_path.parent.iterdir():
        if not entry.is_file() or not entry.name.startswith(prefix):
            continue
        suffix = entry.name[len(prefix) :]
        if suffix.isdigit():
            found.append((int(suffix), entry))
    found.sort(key=lambda item: item[0])
    return [path for _idx, path in found]


def _eta_real_from_line(
    line_real_ts: float,
    hhmm_text: str,
    in_text: str,
    epoch: float,
    scale: float,
) -> float:
    """Convert a printed ETA HH:MM and (in DUR) back to real epoch seconds."""
    in_s = parse_duration(in_text, "s")
    assert in_s is not None
    now_q = epoch + (line_real_ts - epoch) * scale
    approx_q = now_q + in_s

    hour, minute = (int(part) for part in hhmm_text.split(":"))
    approx_dt = datetime.fromtimestamp(approx_q).astimezone()
    base_day = approx_dt.replace(hour=hour, minute=minute, second=0, microsecond=0)
    best_q = base_day.timestamp()
    best_diff = abs(best_q - approx_q)
    for delta_days in (-1, 1):
        cand_q = (base_day + timedelta(days=delta_days)).timestamp()
        diff = abs(cand_q - approx_q)
        if diff < best_diff:
            best_diff = diff
            best_q = cand_q
    return epoch + (best_q - epoch) / scale


def _last_printed_eta_real(
    record: AgentRecord,
    epoch: float,
    scale: float,
) -> float | None:
    """Return the last printed ETA in real epoch seconds, or None if not printed."""
    last_eta: float | None = None
    for ts, line in record.stderr_lines:
        match = _ETA_RE.search(line)
        if match is not None:
            last_eta = _eta_real_from_line(
                ts, match.group(1), match.group(2), epoch, scale
            )
    return last_eta


def _read_pid_file(path: Path) -> int | None:
    """Read an integer pid from path, or return None if absent or invalid."""
    if not path.is_file():
        return None
    try:
        return int(path.read_text(encoding="utf-8").strip())
    except (OSError, ValueError):
        return None


class TestConcurrency(unittest.TestCase):
    """Real subprocess concurrency tests for the box queue."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="boxq-conc-")
        self.root = Path(self._tmp.name)
        self._procs: list[subprocess.Popen[bytes]] = []
        self._fenv: FakeEnv | None = None
        self._log_path: Path = self.root / "events.log"

    def tearDown(self) -> None:
        extra_pids: list[int] = []
        if self._fenv is not None:
            for req in self._fenv.queue_requests():
                raw_pid = req.get("pid")
                if isinstance(raw_pid, int) and raw_pid > 0:
                    extra_pids.append(raw_pid)

        for entry in self.root.glob("*.pid"):
            pid = _read_pid_file(entry)
            if pid is not None:
                extra_pids.append(pid)

        for agent_file in _agent_files(self._log_path):
            rec = _parse_agent_file(agent_file)
            raw_pid = rec.meta.get("box_run_pid")
            if raw_pid and raw_pid.isdigit():
                extra_pids.append(int(raw_pid))

        kill_children(self._procs, extra_pids=extra_pids)
        self._tmp.cleanup()

    def _spawn_agent(
        self,
        fenv: FakeEnv,
        *,
        agent: str,
        target: str,
        est: str,
        kind: str = "shared",
        run_s: float | None = None,
        wait: str = "inf",
        label: str = "",
        allow_io: bool = False,
        index: int | None = None,
    ) -> subprocess.Popen[bytes]:
        """Launch one fake_agent.py child process and register it for tearDown."""
        cmd: list[str] = [
            sys.executable,
            str(FAKE_AGENT),
            "--agent",
            agent,
            "--target",
            target,
            "--est",
            est,
            "--kind",
            kind,
            "--log",
            str(self._log_path),
            "--wait",
            wait,
        ]
        if run_s is not None:
            cmd.extend(["--run-s", f"{run_s:.4f}"])
        if label:
            cmd.extend(["--label", label])
        if allow_io:
            cmd.append("--allow-io")
        if index is not None:
            cmd.extend(["--index", str(index)])

        proc = subprocess.Popen(
            cmd,
            cwd=str(self.root),
            env=fenv.env(agent=agent),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
        self._procs.append(proc)
        return proc

    def _wait_all(
        self,
        procs: list[subprocess.Popen[bytes]],
        deadline: float,
    ) -> list[int]:
        """Wait for every process in procs until deadline and return exit codes."""
        codes: list[int] = []
        for idx, proc in enumerate(procs):
            rem = deadline - time.monotonic()
            if rem <= 0:
                self.fail(f"process {idx} (pid {proc.pid}) did not finish in time")
            try:
                codes.append(proc.wait(timeout=rem))
            except subprocess.TimeoutExpired:
                self.fail(f"process {idx} (pid {proc.pid}) timed out")
        return codes

    def _wait_req_state(
        self,
        fenv: FakeEnv,
        label: str,
        state: str,
        deadline: float,
    ) -> dict[str, object]:
        """Wait until a request with label reaches state in queue.json."""

        def _find() -> dict[str, object] | None:
            for req in fenv.queue_requests():
                if req.get("label") == label and req.get("state") == state:
                    return req
            return None

        rem = max(0.1, deadline - time.monotonic())
        return wait_for(_find, rem, desc=f"label {label} state {state}")

    def _wait_log_event(
        self,
        event_kind: str,
        *,
        req_id: str | None = None,
        label: str | None = None,
        deadline: float,
    ) -> LogEvent:
        """Wait until a start or end event that matches appears in the shared log."""

        def _find() -> LogEvent | None:
            for ev in _parse_log_events(self._log_path):
                if ev.event != event_kind:
                    continue
                if req_id is not None and ev.req_id != req_id:
                    continue
                if label is not None and ev.fields.get("label") != label:
                    continue
                return ev
            return None

        rem = max(0.1, deadline - time.monotonic())
        return wait_for(
            _find,
            rem,
            desc=f"log {event_kind} req_id={req_id} label={label}",
        )

    def test_a_forty_requests_capacity_exclusivity_and_eta(self) -> None:
        """Run 40 mixed requests from 10 agents on 3 boxes and check invariants."""
        deadline = time.monotonic() + 180.0
        fenv = make_fake_env(
            self.root,
            boxes={
                "fake1": {"cls": "fake", "slots": 2},
                "fake2": {"cls": "fake", "slots": 2},
                "other1": {"cls": "other", "slots": 2},
            },
            scale=600.0,
            pass_s=0.2,
        )
        self._fenv = fenv

        # Build 40 requests: 10 agents, 4 requests each, at most 1 exclusive each.
        # Targets balance across @fake (18), fake1 (10), and other1 (12).
        est_choices = ("30m", "35m", "40m", "45m", "50m", "60m")
        target_pool = [
            "@fake",
            "other1",
            "fake1",
            "@fake",
            "@fake",
            "other1",
            "@fake",
            "fake1",
            "other1",
            "@fake",
        ]
        specs: list[tuple[str, str, str, str, float, str]] = []
        for req_slot in range(4):
            for agent_num in range(10):
                idx = req_slot * 10 + agent_num
                agent = f"A{agent_num}"
                is_excl = req_slot == 0 and agent_num < 8
                kind = "exclusive" if is_excl else "shared"
                target = target_pool[(agent_num + req_slot * 3) % len(target_pool)]
                est = est_choices[idx % len(est_choices)]
                est_s = parse_duration(est, "m")
                assert est_s is not None
                est_real = est_s / fenv.scale
                # End comfortably before the estimate to verify the ETA bound.
                run_s = round(est_real * 0.65, 2)
                label = f"j{idx:02d}-{agent}"
                specs.append((agent, target, est, kind, run_s, label))

        self.assertEqual(len(specs), 40)

        procs: list[subprocess.Popen[bytes]] = []
        for idx, (agent, target, est, kind, run_s, label) in enumerate(specs, start=1):
            procs.append(
                self._spawn_agent(
                    fenv,
                    agent=agent,
                    target=target,
                    est=est,
                    kind=kind,
                    run_s=run_s,
                    wait="inf",
                    label=label,
                    index=idx,
                )
            )

        codes = self._wait_all(procs, deadline)
        self.assertEqual(
            codes,
            [0] * 40,
            f"non-zero exit codes in test (a): {codes}",
        )

        agent_records = [_parse_agent_file(p) for p in _agent_files(self._log_path)]
        self.assertEqual(len(agent_records), 40)
        for rec in agent_records:
            self.assertEqual(
                rec.exit_code,
                0,
                f"agent file {rec.path.name} had exit {rec.exit_code}",
            )

        events = _parse_log_events(self._log_path)
        starts: dict[str, LogEvent] = {}
        ends: dict[str, LogEvent] = {}
        for ev in events:
            if ev.event == "start":
                self.assertNotIn(ev.req_id, starts, f"duplicate start for {ev.req_id}")
                starts[ev.req_id] = ev
            else:
                self.assertNotIn(ev.req_id, ends, f"duplicate end for {ev.req_id}")
                ends[ev.req_id] = ev

        self.assertEqual(len(starts), 40)
        self.assertEqual(len(ends), 40)
        self.assertEqual(set(starts.keys()), set(ends.keys()))

        # Check capacity and exclusive isolation on every box at every event time.
        box_slots = {"fake1": 2, "fake2": 2, "other1": 2}
        for box_name, capacity in box_slots.items():
            box_events = [ev for ev in events if ev.box == box_name]
            box_events.sort(key=lambda ev: (ev.real_time, 0 if ev.event == "end" else 1))
            active: dict[str, tuple[str, int]] = {}
            used = 0
            for ev in box_events:
                if ev.event == "start":
                    kind = ev.fields.get("kind", "shared")
                    need = capacity if kind == "exclusive" else 1
                    if kind == "exclusive":
                        self.assertEqual(
                            active,
                            {},
                            f"exclusive {ev.req_id} overlapped {active} on {box_name}",
                        )
                    else:
                        for other_id, (other_kind, _slots) in active.items():
                            self.assertNotEqual(
                                other_kind,
                                "exclusive",
                                f"shared {ev.req_id} overlapped exclusive "
                                f"{other_id} on {box_name}",
                            )
                    used += need
                    self.assertLessEqual(
                        used,
                        capacity,
                        f"box {box_name} over capacity ({used}/{capacity}) at {ev.req_id}",
                    )
                    active[ev.req_id] = (kind, need)
                else:
                    self.assertIn(ev.req_id, active)
                    _kind, need = active.pop(ev.req_id)
                    used -= need
            self.assertEqual(active, {})
            self.assertEqual(used, 0)

        # Check that each waited job starts at most 1.5s real after its last printed ETA.
        for rec in agent_records:
            req_id = rec.req_id()
            self.assertIsNotNone(req_id, f"missing req id in {rec.path.name}")
            assert req_id is not None
            last_eta_real = _last_printed_eta_real(rec, fenv.epoch, fenv.scale)
            if last_eta_real is None:
                continue
            actual_start = starts[req_id].real_time
            delay_s = actual_start - last_eta_real
            self.assertLessEqual(
                delay_s,
                1.5,
                f"{req_id} ({rec.meta.get('label')}) started {delay_s:.3f}s "
                "after its last printed ETA",
            )

    def test_b_kill9_waiter_and_running_box_run(self) -> None:
        """SIGKILL of a waiter and of an active box-run both recover promptly."""
        deadline = time.monotonic() + 60.0
        fenv = make_fake_env(
            self.root,
            boxes={"fake1": {"cls": "fake", "slots": 1}},
            scale=600.0,
            pass_s=0.2,
        )
        self._fenv = fenv

        # Part 1: kill -9 of a waiter box-run.
        p1 = self._spawn_agent(
            fenv, agent="A", target="fake1", est="60m", run_s=2.5, label="hold1"
        )
        req1 = self._wait_req_state(fenv, "hold1", "running", deadline)
        self._wait_log_event("start", req_id=str(req1["id"]), deadline=deadline)

        p2 = self._spawn_agent(
            fenv, agent="B", target="fake1", est="30m", run_s=1.0, label="deadwaiter"
        )
        req2 = self._wait_req_state(fenv, "deadwaiter", "waiting", deadline)
        req2_id = str(req2["id"])
        req2_pid = int(req2["pid"])

        p3 = self._spawn_agent(
            fenv, agent="C", target="fake1", est="30m", run_s=0.3, label="afterwaiter"
        )
        req3 = self._wait_req_state(fenv, "afterwaiter", "waiting", deadline)
        req3_id = str(req3["id"])

        t_kill_waiter = time.monotonic()
        os.kill(req2_pid, signal.SIGKILL)
        p2.wait(timeout=max(1.0, deadline - time.monotonic()))

        wait_for(
            lambda: all(r.get("id") != req2_id for r in fenv.queue_requests()),
            timeout_s=max(1.0, deadline - time.monotonic()),
            desc="dead waiter removal from queue.json",
        )
        cleanup_delay = time.monotonic() - t_kill_waiter
        self.assertLessEqual(
            cleanup_delay,
            2 * fenv.pass_s + 0.5,
            f"dead waiter took {cleanup_delay:.3f}s to leave queue.json",
        )

        # Wait for hold1 to finish and afterwaiter to start and finish with 0.
        self._wait_log_event("start", req_id=req3_id, deadline=deadline)
        self.assertEqual(p1.wait(timeout=max(1.0, deadline - time.monotonic())), 0)
        self.assertEqual(p3.wait(timeout=max(1.0, deadline - time.monotonic())), 0)
        self.assertTrue(
            all(ev.req_id != req2_id for ev in _parse_log_events(self._log_path)),
            "killed waiter must not have started",
        )

        # Part 2: kill -9 of an active box-run.
        p4 = self._spawn_agent(
            fenv, agent="A", target="fake1", est="60m", run_s=30.0, label="killrun"
        )
        req4 = self._wait_req_state(fenv, "killrun", "running", deadline)
        req4_id = str(req4["id"])
        req4_pid = int(req4["pid"])
        self._wait_log_event("start", req_id=req4_id, deadline=deadline)

        remote_pid_path = Path(f"{self._log_path}.{req4_id}.pid")
        remote_pid = wait_for(
            lambda: _read_pid_file(remote_pid_path),
            timeout_s=max(1.0, deadline - time.monotonic()),
            desc="remote pid file",
        )
        self.assertTrue(pid_exists(remote_pid), "remote job pid should be alive")

        p5 = self._spawn_agent(
            fenv, agent="B", target="fake1", est="30m", run_s=0.3, label="afterrun"
        )
        req5 = self._wait_req_state(fenv, "afterrun", "waiting", deadline)
        req5_id = str(req5["id"])

        t_kill_run = time.monotonic()
        os.kill(req4_pid, signal.SIGKILL)
        p4.wait(timeout=max(1.0, deadline - time.monotonic()))

        wait_for(
            lambda: not pid_exists(remote_pid),
            timeout_s=min(5.0, max(1.0, deadline - time.monotonic())),
            desc="remote job stop after box-run SIGKILL",
        )
        stop_time = time.monotonic() - t_kill_run

        self._wait_log_event("start", req_id=req5_id, deadline=deadline)
        start_delay = time.monotonic() - t_kill_run
        self.assertLessEqual(
            start_delay,
            2 * fenv.pass_s + stop_time + 1.0,
            f"next request started {start_delay:.3f}s after SIGKILL "
            f"(stop_time={stop_time:.3f}s)",
        )
        self.assertEqual(p5.wait(timeout=max(1.0, deadline - time.monotonic())), 0)
        self.assertFalse(fenv.box_slot_busy("fake1", 1))

        lost = [
            entry
            for entry in fenv.read_history()
            if entry.get("id") == req4_id and entry.get("end") == "lost"
        ]
        self.assertEqual(len(lost), 1, "history must record the lost active job")

    def test_c_hold_off_shared_preserves_six_waiters(self) -> None:
        """Transitions hold -> off -> shared keep 6 queued requests and run all."""
        deadline = time.monotonic() + 60.0
        fenv = make_fake_env(
            self.root,
            boxes={"fake1": {"cls": "fake", "slots": 2}},
            scale=600.0,
            pass_s=0.2,
        )
        self._fenv = fenv

        blocker = self._spawn_agent(
            fenv,
            agent="blk",
            target="fake1",
            est="30m",
            kind="exclusive",
            run_s=1.2,
            label="blocker",
        )
        blk_req = self._wait_req_state(fenv, "blocker", "running", deadline)
        blk_id = str(blk_req["id"])
        self._wait_log_event("start", req_id=blk_id, deadline=deadline)

        wait_labels = [f"w{i}" for i in range(1, 7)]
        wait_procs: list[subprocess.Popen[bytes]] = []
        for idx, label in enumerate(wait_labels, start=1):
            wait_procs.append(
                self._spawn_agent(
                    fenv,
                    agent=f"W{idx}",
                    target="fake1",
                    est="10m",
                    kind="shared",
                    run_s=0.25,
                    label=label,
                    index=idx,
                )
            )

        wait_ids: list[str] = []
        for label in wait_labels:
            req = self._wait_req_state(fenv, label, "waiting", deadline)
            wait_ids.append(str(req["id"]))

        # Put fake1 in hold before blocker finishes.
        res_hold = fenv.run_cli(
            "box-mode",
            ["fake1", "hold", "--note", "owner hold test"],
            admin=True,
            timeout=15.0,
        )
        self.assertEqual(res_hold.returncode, 0, res_hold.stderr)

        # Blocker finishes while fake1 is in hold.
        self.assertEqual(blocker.wait(timeout=max(1.0, deadline - time.monotonic())), 0)
        self._wait_log_event("end", req_id=blk_id, deadline=deadline)

        # Confirm every waiter observes the mode text and stays queued.
        def _all_saw_mode(marker: str) -> bool:
            by_id = {str(r.get("id")): r for r in fenv.queue_requests()}
            if not all(
                rid in by_id and by_id[rid].get("state") == "waiting"
                for rid in wait_ids
            ):
                return False
            for idx in range(1, 7):
                agent_path = Path(f"{self._log_path}.agent-{idx}")
                if not agent_path.is_file():
                    return False
                rec = _parse_agent_file(agent_path)
                if not any(marker in line for _ts, line in rec.stderr_lines):
                    return False
            return True

        wait_for(
            lambda: _all_saw_mode("held by the owner"),
            timeout_s=max(1.0, deadline - time.monotonic()),
            desc="all 6 waiters observe hold mode",
        )
        started_ids = {ev.req_id for ev in _parse_log_events(self._log_path)}
        for rid in wait_ids:
            self.assertNotIn(rid, started_ids, f"{rid} started during hold")

        # Move fake1 to off.
        res_off = fenv.run_cli(
            "box-mode",
            ["fake1", "off", "--note", "owner off test"],
            admin=True,
            timeout=15.0,
        )
        self.assertEqual(res_off.returncode, 0, res_off.stderr)

        wait_for(
            lambda: _all_saw_mode("fake1 is off"),
            timeout_s=max(1.0, deadline - time.monotonic()),
            desc="all 6 waiters observe off mode",
        )
        started_ids = {ev.req_id for ev in _parse_log_events(self._log_path)}
        for rid in wait_ids:
            self.assertNotIn(rid, started_ids, f"{rid} started during off")

        # Release fake1 back to shared and confirm all 6 run and exit 0.
        t_shared = time.time()
        res_shared = fenv.run_cli(
            "box-mode",
            ["fake1", "shared"],
            admin=True,
            timeout=15.0,
        )
        self.assertEqual(res_shared.returncode, 0, res_shared.stderr)

        codes = self._wait_all(wait_procs, deadline)
        self.assertEqual(codes, [0] * 6)

        starts = {
            ev.req_id: ev
            for ev in _parse_log_events(self._log_path)
            if ev.event == "start"
        }
        ends = {
            ev.req_id: ev
            for ev in _parse_log_events(self._log_path)
            if ev.event == "end"
        }
        for rid in wait_ids:
            self.assertIn(rid, starts, f"{rid} never started after shared")
            self.assertIn(rid, ends, f"{rid} never ended after shared")
            self.assertGreaterEqual(starts[rid].real_time, t_shared - 0.05)

    def test_d_round_robin_start_order(self) -> None:
        """One agent with 4 requests and 3 other agents start in round-robin order."""
        deadline = time.monotonic() + 60.0
        fenv = make_fake_env(
            self.root,
            boxes={"fake1": {"cls": "fake", "slots": 1}},
            scale=600.0,
            pass_s=0.2,
        )
        self._fenv = fenv

        # First job holds the single slot with est=60m (> freeze_window=15m),
        # so no new request freezes before all 7 requests enter the queue.
        holder = self._spawn_agent(
            fenv,
            agent="holder",
            target="fake1",
            est="60m",
            run_s=20.0,
            label="holder",
        )
        holder_req = self._wait_req_state(fenv, "holder", "running", deadline)
        holder_id = str(holder_req["id"])
        self._wait_log_event("start", req_id=holder_id, deadline=deadline)

        # Submit A1..A4 first, then B1, C1, D1, and wait for each in queue.json.
        order_submit = [
            ("A", "A1"),
            ("A", "A2"),
            ("A", "A3"),
            ("A", "A4"),
            ("B", "B1"),
            ("C", "C1"),
            ("D", "D1"),
        ]
        procs: list[subprocess.Popen[bytes]] = []
        for agent, label in order_submit:
            procs.append(
                self._spawn_agent(
                    fenv,
                    agent=agent,
                    target="fake1",
                    est="30m",
                    run_s=0.25,
                    label=label,
                )
            )
            self._wait_req_state(fenv, label, "waiting", deadline)

        # Confirm holder is still active, then stop holder so the 7 queued jobs start.
        self.assertIsNone(holder.poll(), "holder ended before all 7 requests queued")
        cancel_res = fenv.run_cli(
            "box-queue",
            ["cancel", holder_id, "--reason", "release slot for test"],
            admin=True,
            timeout=15.0,
        )
        self.assertEqual(cancel_res.returncode, 0, cancel_res.stderr)
        holder.wait(timeout=max(1.0, deadline - time.monotonic()))

        codes = self._wait_all(procs, deadline)
        self.assertEqual(codes, [0] * 7)

        start_labels = [
            ev.fields.get("label", "")
            for ev in sorted(
                _parse_log_events(self._log_path),
                key=lambda item: item.real_time,
            )
            if ev.event == "start" and ev.req_id != holder_id
        ]
        self.assertEqual(
            start_labels,
            ["A1", "B1", "C1", "D1", "A2", "A3", "A4"],
        )

    def test_e_overrun_hard_limit_exit_76_and_slot_free(self) -> None:
        """A 1m job that runs 30s real stops at hard limit with exit 76 and frees slot."""
        deadline = time.monotonic() + 60.0
        fenv = make_fake_env(
            self.root,
            boxes={"fake1": {"cls": "fake", "slots": 1}},
            scale=600.0,
            pass_s=0.2,
        )
        self._fenv = fenv

        t0 = time.monotonic()
        proc = self._spawn_agent(
            fenv,
            agent="A",
            target="fake1",
            est="1m",
            run_s=30.0,
            label="overrun",
            index=1,
        )
        start_ev = self._wait_log_event("start", label="overrun", deadline=deadline)
        req_id = start_ev.req_id
        remote_pid = _read_pid_file(Path(f"{self._log_path}.{req_id}.pid"))
        self.assertIsNotNone(remote_pid)
        assert remote_pid is not None

        rc = proc.wait(timeout=max(1.0, deadline - time.monotonic()))
        elapsed = time.monotonic() - t0
        self.assertEqual(rc, 76, f"expected exit 76, got {rc}")
        self.assertLess(elapsed, 15.0, f"hard limit stop took too long ({elapsed:.2f}s)")

        agent_rec = _parse_agent_file(Path(f"{self._log_path}.agent-1"))
        self.assertEqual(agent_rec.exit_code, 76)

        wait_for(
            lambda: not pid_exists(remote_pid),
            timeout_s=5.0,
            desc="overrun remote job process exit",
        )

        hist = [entry for entry in fenv.read_history() if entry.get("id") == req_id]
        self.assertEqual(len(hist), 1)
        self.assertEqual(hist[0].get("rc"), 76)
        self.assertEqual(hist[0].get("reason"), "hard limit")

        self.assertFalse(fenv.box_slot_busy("fake1", 1))

        # Verify a follow-up job with --wait 0 takes the free slot immediately.
        followup = self._spawn_agent(
            fenv,
            agent="B",
            target="fake1",
            est="5m",
            run_s=0.1,
            wait="0",
            label="after-overrun",
            index=2,
        )
        self.assertEqual(followup.wait(timeout=max(1.0, deadline - time.monotonic())), 0)

    def test_f_e7_moves_to_box_freed_early(self) -> None:
        """E7: @fake waiter moves from fake1 forecast to fake2 when fake2 frees early."""
        deadline = time.monotonic() + 60.0
        fenv = make_fake_env(
            self.root,
            boxes={
                "fake1": {"cls": "fake", "slots": 2},
                "fake2": {"cls": "fake", "slots": 2},
            },
            scale=600.0,
            pass_s=0.2,
        )
        self._fenv = fenv

        # S1 holds slot 1 on fake1 (est 40m).
        s1 = self._spawn_agent(
            fenv,
            agent="A1",
            target="fake1",
            est="40m",
            kind="shared",
            run_s=15.0,
            label="S1",
        )
        s1_req = self._wait_req_state(fenv, "S1", "running", deadline)
        self._wait_log_event("start", req_id=str(s1_req["id"]), deadline=deadline)

        # T reserves both slots on fake1 after S1 (40m..70m).
        t_job = self._spawn_agent(
            fenv,
            agent="C",
            target="fake1",
            est="30m",
            kind="exclusive",
            run_s=2.0,
            label="T",
        )
        t_req = self._wait_req_state(fenv, "T", "waiting", deadline)
        t_id = str(t_req["id"])

        # F1 holds fake2 exclusive with long est (90m), but will end early.
        f1 = self._spawn_agent(
            fenv,
            agent="A2",
            target="fake2",
            est="90m",
            kind="exclusive",
            run_s=20.0,
            label="F1",
        )
        f1_req = self._wait_req_state(fenv, "F1", "running", deadline)
        f1_id = str(f1_req["id"])
        self._wait_log_event("start", req_id=f1_id, deadline=deadline)

        # F2 targets @fake with est 45m (hard 56.25m > 40m gap before T).
        # Probable box is fake1 (70m < 90m on fake2).
        f2 = self._spawn_agent(
            fenv,
            agent="B",
            target="@fake",
            est="45m",
            kind="shared",
            run_s=0.3,
            label="F2",
        )
        f2_req = self._wait_req_state(fenv, "F2", "waiting", deadline)
        f2_id = str(f2_req["id"])

        def _f2_probable_fake1() -> bool:
            snap = fenv.queue_json_cmd(timeout=15.0)
            for item in snap.get("queue", []):
                if item.get("id") == f2_id:
                    return item.get("probable_box") == "fake1"
            return False

        wait_for(
            _f2_probable_fake1,
            timeout_s=max(1.0, deadline - time.monotonic()),
            desc="F2 probable box is fake1",
        )

        # Stop F1 early on fake2.
        cancel_res = fenv.run_cli(
            "box-queue",
            ["cancel", f1_id, "--reason", "rows done early"],
            agent="A2",
            timeout=15.0,
        )
        self.assertEqual(cancel_res.returncode, 0, cancel_res.stderr)
        f1.wait(timeout=max(1.0, deadline - time.monotonic()))
        t_freed = time.monotonic()

        # F2 must start on fake2 at the next pass.
        f2_start = self._wait_log_event("start", req_id=f2_id, deadline=deadline)
        start_delay = time.monotonic() - t_freed
        self.assertEqual(
            f2_start.box,
            "fake2",
            f"expected F2 to move to fake2, started on {f2_start.box}",
        )
        self.assertLessEqual(
            start_delay,
            2 * fenv.pass_s + 0.6,
            f"F2 took {start_delay:.3f}s to start on fake2 after early finish",
        )
        self.assertEqual(f2.wait(timeout=max(1.0, deadline - time.monotonic())), 0)

        # Cancel T and S1 cleanly so their remote wrappers exit before tearDown.
        for rid in (t_id, str(s1_req["id"])):
            fenv.run_cli("box-queue", ["cancel", rid], admin=True, timeout=15.0)
        for proc in (t_job, s1):
            proc.wait(timeout=max(1.0, deadline - time.monotonic()))

    def test_g_light_and_copy_during_exclusive(self) -> None:
        """Exclusive without --allow-io refuses --light and box-cp (75); with it, both work."""
        deadline = time.monotonic() + 60.0
        fenv = make_fake_env(
            self.root,
            boxes={"fake1": {"cls": "fake", "slots": 2}},
            scale=600.0,
            pass_s=0.2,
        )
        self._fenv = fenv

        src_file = self.root / "copy-src.txt"
        src_file.write_text("box-cp payload\n", encoding="utf-8")
        dst_no_io = self.root / "copy-dst-no-io.txt"
        dst_allow_io = self.root / "copy-dst-allow-io.txt"
        has_rsync = shutil.which("rsync") is not None

        # Part 1: exclusive job without --allow-io.
        excl1 = self._spawn_agent(
            fenv,
            agent="excl1",
            target="fake1",
            est="30m",
            kind="exclusive",
            run_s=20.0,
            label="excl-no-io",
            allow_io=False,
        )
        req1 = self._wait_req_state(fenv, "excl-no-io", "running", deadline)
        req1_id = str(req1["id"])
        self._wait_log_event("start", req_id=req1_id, deadline=deadline)

        light_refused = fenv.run_cli(
            "box-run",
            ["fake1", "--light", "--", "echo should-not-run"],
            agent="io1",
            timeout=15.0,
        )
        self.assertEqual(
            light_refused.returncode,
            75,
            f"expected 75 for --light during exclusive, got {light_refused.returncode}: "
            f"{light_refused.stderr}",
        )

        with self.subTest("box-cp without --allow-io"):
            if not has_rsync:
                self.skipTest("rsync is not installed")
            cp_refused = fenv.run_cli(
                "box-cp",
                [
                    "fake1",
                    "--",
                    "rsync",
                    "-a",
                    str(src_file),
                    f"fake1:{dst_no_io}",
                ],
                agent="io1",
                timeout=15.0,
            )
            self.assertEqual(
                cp_refused.returncode,
                75,
                f"expected 75 for box-cp during exclusive, got {cp_refused.returncode}: "
                f"{cp_refused.stderr}",
            )
            self.assertFalse(dst_no_io.exists())

        cancel1 = fenv.run_cli(
            "box-queue",
            ["cancel", req1_id, "--reason", "end part 1"],
            admin=True,
            timeout=15.0,
        )
        self.assertEqual(cancel1.returncode, 0, cancel1.stderr)
        excl1.wait(timeout=max(1.0, deadline - time.monotonic()))
        wait_for(
            lambda: not fenv.box_slot_busy("fake1", 1)
            and not fenv.box_slot_busy("fake1", 2),
            timeout_s=max(1.0, deadline - time.monotonic()),
            desc="fake1 slots free after excl1",
        )

        # Part 2: exclusive job with --allow-io.
        excl2 = self._spawn_agent(
            fenv,
            agent="excl2",
            target="fake1",
            est="30m",
            kind="exclusive",
            run_s=20.0,
            label="excl-allow-io",
            allow_io=True,
        )
        req2 = self._wait_req_state(fenv, "excl-allow-io", "running", deadline)
        req2_id = str(req2["id"])
        self._wait_log_event("start", req_id=req2_id, deadline=deadline)

        light_ok = fenv.run_cli(
            "box-run",
            ["fake1", "--light", "--", "echo light-ok"],
            agent="io1",
            timeout=15.0,
        )
        self.assertEqual(
            light_ok.returncode,
            0,
            f"expected 0 for --light with --allow-io, got {light_ok.returncode}: "
            f"{light_ok.stderr}",
        )
        self.assertIn("light-ok", light_ok.stdout)

        with self.subTest("box-cp with --allow-io"):
            if not has_rsync:
                self.skipTest("rsync is not installed")
            cp_ok = fenv.run_cli(
                "box-cp",
                [
                    "fake1",
                    "--",
                    "rsync",
                    "-a",
                    str(src_file),
                    f"fake1:{dst_allow_io}",
                ],
                agent="io1",
                timeout=15.0,
            )
            self.assertEqual(
                cp_ok.returncode,
                0,
                f"expected 0 for box-cp with --allow-io, got {cp_ok.returncode}: "
                f"{cp_ok.stderr}",
            )
            self.assertEqual(
                dst_allow_io.read_text(encoding="utf-8"),
                "box-cp payload\n",
            )

        cancel2 = fenv.run_cli(
            "box-queue",
            ["cancel", req2_id, "--reason", "end part 2"],
            admin=True,
            timeout=15.0,
        )
        self.assertEqual(cancel2.returncode, 0, cancel2.stderr)
        excl2.wait(timeout=max(1.0, deadline - time.monotonic()))


if __name__ == "__main__":
    unittest.main()
