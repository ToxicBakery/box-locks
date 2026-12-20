"""Unit and subprocess tests for box-mode and parse_until."""

from __future__ import annotations

from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime, timedelta
import io
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
import unittest

from boxq import cli, config, liveness, runner
from boxq.clock import Clock, parse_iso
from boxq.errors import BoxError, EX_CANCELLED, EX_USAGE
from boxq.model import QueueState, Request, Target
from boxq.runner import Started, Waiter
from boxq.store import QueueStore

REPO_ROOT = Path(__file__).resolve().parent.parent

_SIGNAL_CHILD_CODE = """
import pathlib, signal, sys, time
ready_path = pathlib.Path(sys.argv[1])
sig_path = pathlib.Path(sys.argv[2])
got = []
def on_term(signum, _frame):
    got.append(signum)
    sig_path.write_text(str(signum), encoding="utf-8")
signal.signal(signal.SIGTERM, on_term)
ready_path.write_text("ready", encoding="utf-8")
deadline = time.monotonic() + 30.0
while time.monotonic() < deadline and not got:
    time.sleep(0.02)
"""

_FOREIGN_CHILD_CODE = """
import fcntl, os, pathlib, signal, sys, time
ready_path = pathlib.Path(sys.argv[1])
sig_path = pathlib.Path(sys.argv[2])
lock_paths = [pathlib.Path(p) for p in sys.argv[3:]]
fds = []
for lp in lock_paths:
    lp.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(lp, os.O_RDWR | os.O_CREAT, 0o664)
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    fds.append(fd)
def on_term(signum, _frame):
    sig_path.write_text(str(signum), encoding="utf-8")
signal.signal(signal.SIGTERM, on_term)
ready_path.write_text("ready", encoding="utf-8")
time.sleep(30.0)
"""


def _wait_until(predicate: object, timeout_s: float = 5.0, step_s: float = 0.02) -> bool:
    """Poll predicate until it returns True or timeout_s expires."""
    assert callable(predicate)
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(step_s)
    return bool(predicate())


class _ModeTestBase(unittest.TestCase):
    """Shared temporary folders and process helpers for box-mode tests."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.conf_dir = self.root / "conf"
        self.state_dir = self.root / "state"
        self.home_dir = self.root / "home"
        self.conf_dir.mkdir(parents=True)
        self.state_dir.mkdir(parents=True)
        self.home_dir.mkdir(parents=True)
        self.store = QueueStore(self.state_dir)
        self._procs: list[subprocess.Popen[str]] = []
        self._started: list[Started] = []
        self.addCleanup(self._cleanup_resources)

    def _cleanup_resources(self) -> None:
        for started in self._started:
            for fd in started.fds:
                liveness.release_lock(fd)
        self._started.clear()

        for proc in self._procs:
            if proc.poll() is None:
                proc.kill()
            try:
                proc.wait(timeout=5.0)
            except subprocess.TimeoutExpired:
                pass
        self._procs.clear()

    def _env(self, extra: dict[str, str] | None = None) -> dict[str, str]:
        env = {
            "HOME": str(self.home_dir),
            "BOX_HOME": str(self.home_dir),
            "BOX_CONF_DIR": str(self.conf_dir),
            "BOX_STATE_DIR": str(self.state_dir),
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        }
        if extra:
            env.update(extra)
        return env

    def _write_box(
        self,
        name: str,
        *,
        cls: str | None = None,
        slots: int = 2,
        mode: str = "shared",
        hosts: str | None = None,
        comment: str = "# keep this comment",
    ) -> Path:
        box_cls = cls or name
        hosts_line = hosts or name
        text = (
            f"{comment}\n"
            f"ssh={name}\n"
            f"hosts={hosts_line}\n"
            f"class={box_cls}\n"
            f"slots={slots}\n"
            f"mode={mode}\n"
            "transport=local\n"
        )
        path = self.conf_dir / f"{name}.conf"
        path.write_text(text, encoding="utf-8")
        return path

    def _run_mode(
        self, argv: list[str], env_extra: dict[str, str] | None = None
    ) -> tuple[int, str, str]:
        out_buf = io.StringIO()
        err_buf = io.StringIO()
        with redirect_stdout(out_buf), redirect_stderr(err_buf):
            rc = cli.main_mode(argv, env=self._env(env_extra))
        return rc, out_buf.getvalue(), err_buf.getvalue()

    def _spawn_signal_child(self, tag: str) -> tuple[subprocess.Popen[str], Path, int]:
        ready_path = self.root / f"{tag}.ready"
        sig_path = self.root / f"{tag}.sig"
        proc = subprocess.Popen(
            [sys.executable, "-c", _SIGNAL_CHILD_CODE, str(ready_path), str(sig_path)],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            text=True,
        )
        self._procs.append(proc)
        self.assertTrue(_wait_until(ready_path.exists, timeout_s=5.0))
        pstart = liveness.pid_start(proc.pid)
        self.assertIsNotNone(pstart)
        assert pstart is not None
        return proc, sig_path, pstart

    def _spawn_foreign_child(
        self, tag: str, box_name: str, slot_nums: list[int]
    ) -> tuple[subprocess.Popen[str], Path]:
        ready_path = self.root / f"{tag}.ready"
        sig_path = self.root / f"{tag}.sig"
        bdir = self.state_dir / box_name
        lock_paths = [str(liveness.slot_lock_path(bdir, num)) for num in slot_nums]
        proc = subprocess.Popen(
            [
                sys.executable,
                "-c",
                _FOREIGN_CHILD_CODE,
                str(ready_path),
                str(sig_path),
                *lock_paths,
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            text=True,
        )
        self._procs.append(proc)
        self.assertTrue(_wait_until(ready_path.exists, timeout_s=5.0))
        for num in slot_nums:
            liveness.write_slot_info(
                bdir,
                num,
                {
                    "pid": proc.pid,
                    "kind": "exclusive" if len(slot_nums) > 1 else "shared",
                    "label": "legacy-job",
                    "start": "2026-12-14 10:00:00",
                    "cwd": str(REPO_ROOT),
                    "cmd": "sleep 30",
                },
            )
        return proc, sig_path

    def _make_request(
        self,
        *,
        req_id: str,
        seq: int,
        target: Target,
        pid: int,
        pid_start: int,
        state: str = "waiting",
        box: str | None = None,
        now: float = 1_800_000_000.0,
    ) -> Request:
        return Request(
            id=req_id,
            seq=seq,
            agent="agent-a",
            label="work",
            kind="shared",
            slots=1,
            est_s=600,
            hard_s=1200,
            target=target,
            pid=pid,
            pid_start=pid_start,
            cwd=str(REPO_ROOT),
            cmd="sleep 30",
            submitted=now - 5.0,
            wait_until=now + 3600.0,
            heartbeat=time.time(),
            state=state,
            box=box,
            started=now if state == "running" else None,
        )


class TestParseUntilAndArgs(unittest.TestCase):
    """Unit tests for parse_until and parse_mode_args."""

    def test_parse_until_hhmm_today_and_tomorrow(self) -> None:
        base_dt = datetime(2026, 12, 14, 10, 30, 0).astimezone()
        now = base_dt.timestamp()

        later_ts = cli.parse_until("13:00", now)
        expected_today = datetime(2026, 12, 14, 13, 0, 0).astimezone().timestamp()
        self.assertEqual(later_ts, expected_today)

        earlier_ts = cli.parse_until("09:15", now)
        tomorrow = base_dt.date() + timedelta(days=1)
        expected_tomorrow = (
            datetime(tomorrow.year, tomorrow.month, tomorrow.day, 9, 15, 0)
            .astimezone()
            .timestamp()
        )
        self.assertEqual(earlier_ts, expected_tomorrow)

        same_ts = cli.parse_until("10:30", now)
        expected_same_next = (
            datetime(tomorrow.year, tomorrow.month, tomorrow.day, 10, 30, 0)
            .astimezone()
            .timestamp()
        )
        self.assertEqual(same_ts, expected_same_next)

    def test_parse_until_relative_and_iso(self) -> None:
        now = 1_800_000_000.0
        self.assertEqual(cli.parse_until("+45m", now), now + 2700.0)
        self.assertEqual(cli.parse_until("+1h30m", now), now + 5400.0)
        self.assertEqual(cli.parse_until("+20", now), now + 1200.0)

        iso_text = "2026-12-14T15:45:00-08:00"
        self.assertEqual(cli.parse_until(iso_text, now), parse_iso(iso_text))

        naive_iso = "2026-12-14T15:45:00"
        self.assertEqual(cli.parse_until(naive_iso, now), parse_iso(naive_iso))

    def test_parse_until_bad_text_raises_usage(self) -> None:
        now = 1_800_000_000.0
        bad_values = [
            "",
            "   ",
            "+",
            "+ 45m",
            "+-10m",
            "+inf",
            "+bad",
            "24:00",
            "13:60",
            "13:0",
            "not-a-time",
        ]
        for raw in bad_values:
            with self.subTest(raw=raw):
                with self.assertRaises(BoxError) as ctx:
                    cli.parse_until(raw, now)
                self.assertEqual(ctx.exception.code, EX_USAGE)

    def test_parse_mode_args_errors(self) -> None:
        cases: list[tuple[list[str], str]] = [
            ([], "usage: box-mode"),
            (["worker-01"], "usage: box-mode"),
            (["--help", "shared"], "usage: box-mode"),
            (["--bad", "shared"], "unknown option '--bad'"),
            (["worker-01", "bogus"], "unknown mode 'bogus'"),
            (["worker-01", "hold", "--bogus"], "unknown option '--bogus'"),
            (["worker-01", "hold", "extra"], "unknown option 'extra'"),
            (["worker-01", "hold", "--cancel-queue=1"], "takes no value"),
            (["worker-01", "hold", "--stop-running=1"], "takes no value"),
            (["worker-01", "hold", "--until"], "--until needs a value"),
            (["worker-01", "hold", "--note"], "--note needs a value"),
            (["worker-01", "hold", "--slots"], "--slots needs a value"),
            (["worker-01", "hold", "--slots", "0"], "bad --slots value"),
            (["worker-01", "hold", "--slots", "-2"], "bad --slots value"),
            (["worker-01", "hold", "--slots", "abc"], "bad --slots value"),
            (["worker-01", "hold", "--note", "line1\nline2"], "newline"),
        ]
        for argv, fragment in cases:
            with self.subTest(argv=argv):
                with self.assertRaises(BoxError) as ctx:
                    cli.parse_mode_args(argv)
                self.assertEqual(ctx.exception.code, EX_USAGE)
                self.assertIn(fragment, ctx.exception.message)

    def test_parse_mode_args_accepts_drain(self) -> None:
        parsed = cli.parse_mode_args(
            ["worker-01", "drain", "--note", "x", "--until", "+2h"]
        )
        self.assertEqual(parsed.target, "worker-01")
        self.assertEqual(parsed.mode, "drain")
        self.assertEqual(parsed.note, "x")
        self.assertEqual(parsed.until_text, "+2h")


class TestBoxMode(_ModeTestBase):
    """Tests for box-mode config edits, @class, cancel, stop, and E4."""

    def test_modes_release_slots_comments_until_note_and_clear(self) -> None:
        conf_path = self._write_box(
            "worker-01",
            cls="worker",
            slots=2,
            mode="off",
            hosts="worker-01 192.0.2.11",
            comment="# owner box config comment",
        )

        # Test each mode name and release alias.
        for raw_mode, expected_mode in [
            ("shared", "shared"),
            ("exclusive-only", "exclusive-only"),
            ("off", "off"),
            ("hold", "hold"),
            ("release", "shared"),
        ]:
            rc, out, err = self._run_mode(["worker-01", raw_mode])
            self.assertEqual(rc, 0, err)
            self.assertEqual(err, "")
            box = config.load_boxes(self.conf_dir)["worker-01"]
            self.assertEqual(box.mode, expected_mode)
            self.assertIn(f"worker-01: mode={expected_mode}", out)

        # Update slots, --until 13:00, and --note; verify comments remain.
        rc, out, err = self._run_mode(
            ["192.0.2.11", "hold", "--slots", "3", "--until", "13:00", "--note", "BIOS work"]
        )
        self.assertEqual(rc, 0, err)
        raw_text = conf_path.read_text(encoding="utf-8")
        self.assertIn("# owner box config comment", raw_text)
        box = config.load_boxes(self.conf_dir)["worker-01"]
        self.assertEqual(box.mode, "hold")
        self.assertEqual(box.slots, 3)
        self.assertEqual(box.mode_note, "BIOS work")
        self.assertIsNotNone(box.mode_until)
        assert box.mode_until is not None
        until_dt = datetime.fromtimestamp(box.mode_until).astimezone()
        self.assertEqual((until_dt.hour, until_dt.minute), (13, 0))
        self.assertIn("slots=3", out)
        self.assertIn("note='BIOS work'", out)

        # Test --until +45m.
        before = time.time()
        rc, _out, err = self._run_mode(["worker-01", "hold", "--until=+45m"])
        after = time.time()
        self.assertEqual(rc, 0, err)
        box = config.load_boxes(self.conf_dir)["worker-01"]
        self.assertIsNotNone(box.mode_until)
        assert box.mode_until is not None
        self.assertGreaterEqual(box.mode_until, int(before) + 2700 - 1)
        self.assertLessEqual(box.mode_until, int(after) + 2700 + 1)
        # Note was omitted, so mode_note was removed.
        self.assertEqual(box.mode_note, "")
        self.assertNotIn("mode_note=", conf_path.read_text(encoding="utf-8"))

        # Test ISO --until and --note.
        iso_text = "2026-12-20T14:30:00-08:00"
        rc, _out, err = self._run_mode(
            ["worker-01", "off", "--until", iso_text, "--note=maintenance"]
        )
        self.assertEqual(rc, 0, err)
        box = config.load_boxes(self.conf_dir)["worker-01"]
        self.assertEqual(box.mode, "off")
        self.assertEqual(box.mode_until, parse_iso(iso_text))
        self.assertEqual(box.mode_note, "maintenance")

        # A later mode change without --until or --note removes both keys and keeps slots.
        rc, _out, err = self._run_mode(["worker-01", "shared"])
        self.assertEqual(rc, 0, err)
        box = config.load_boxes(self.conf_dir)["worker-01"]
        self.assertEqual(box.mode, "shared")
        self.assertEqual(box.slots, 3)
        self.assertIsNone(box.mode_until)
        self.assertEqual(box.mode_note, "")
        raw_after = conf_path.read_text(encoding="utf-8")
        self.assertIn("# owner box config comment", raw_after)
        self.assertNotIn("mode_until=", raw_after)
        self.assertNotIn("mode_note=", raw_after)

    def test_class_target_changes_only_class_boxes(self) -> None:
        self._write_box("worker-01", cls="worker", slots=2, mode="shared")
        self._write_box("worker-02", cls="worker", slots=2, mode="shared")
        self._write_box("macos-01", cls="macos", slots=2, mode="shared")

        rc, out, err = self._run_mode(
            ["@worker", "hold", "--until", "+30m", "--note", "bios check"]
        )
        self.assertEqual(rc, 0, err)
        self.assertEqual(err, "")

        boxes = config.load_boxes(self.conf_dir)
        self.assertEqual(boxes["worker-01"].mode, "hold")
        self.assertEqual(boxes["worker-02"].mode, "hold")
        self.assertEqual(boxes["worker-01"].mode_note, "bios check")
        self.assertEqual(boxes["worker-02"].mode_note, "bios check")
        self.assertIsNotNone(boxes["worker-01"].mode_until)
        self.assertIsNotNone(boxes["worker-02"].mode_until)

        self.assertEqual(boxes["macos-01"].mode, "shared")
        self.assertIsNone(boxes["macos-01"].mode_until)
        self.assertEqual(boxes["macos-01"].mode_note, "")

        self.assertIn("worker-01: mode=hold", out)
        self.assertIn("worker-02: mode=hold", out)
        self.assertNotIn("macos-01: mode=", out)

    def test_mode_change_without_cancel_queue_keeps_waiting_requests(self) -> None:
        self._write_box("worker-01", cls="worker", slots=2, mode="shared")
        proc, _sig, pstart = self._spawn_signal_child("waiter-stay")
        now = time.time()
        req = self._make_request(
            req_id="q1",
            seq=1,
            target=Target(boxes=["worker-01"]),
            pid=proc.pid,
            pid_start=pstart,
            now=now,
        )
        with self.store.locked(exclusive=True):
            self.store.save(QueueState(next_seq=2, requests=[req]))

        rc, _out, err = self._run_mode(["worker-01", "off"])
        self.assertEqual(rc, 0, err)
        with self.store.locked(exclusive=False):
            state = self.store.load()
        self.assertEqual([r.id for r in state.requests], ["q1"])
        self.assertEqual(state.tombstones, [])

    def test_cancel_queue_removes_pinned_and_keeps_class_and_multi_box(self) -> None:
        self._write_box("worker-01", cls="worker", slots=2, mode="shared")
        self._write_box("worker-02", cls="worker", slots=2, mode="shared")
        proc, _sig, pstart = self._spawn_signal_child("waiters")
        now = time.time()

        pinned_1 = self._make_request(
            req_id="q1",
            seq=1,
            target=Target(boxes=["worker-01"]),
            pid=proc.pid,
            pid_start=pstart,
            now=now,
        )
        cls_req = self._make_request(
            req_id="q2",
            seq=2,
            target=Target(cls="worker"),
            pid=proc.pid,
            pid_start=pstart,
            now=now,
        )
        any_req = self._make_request(
            req_id="q3",
            seq=3,
            target=Target(boxes=["worker-01", "worker-02"]),
            pid=proc.pid,
            pid_start=pstart,
            now=now,
        )
        pinned_2 = self._make_request(
            req_id="q4",
            seq=4,
            target=Target(boxes=["worker-02"]),
            pid=proc.pid,
            pid_start=pstart,
            now=now,
        )
        with self.store.locked(exclusive=True):
            self.store.save(
                QueueState(next_seq=5, requests=[pinned_1, cls_req, any_req, pinned_2])
            )

        rc, _out, err = self._run_mode(
            ["worker-01", "off", "--note", "BIOS work", "--cancel-queue"]
        )
        self.assertEqual(rc, 0, err)

        with self.store.locked(exclusive=False):
            state = self.store.load()
        self.assertEqual([r.id for r in state.requests], ["q2", "q3", "q4"])
        self.assertEqual(len(state.tombstones), 1)
        tomb = state.tombstones[0]
        self.assertEqual(tomb.id, "q1")
        self.assertEqual(tomb.code, EX_CANCELLED)
        self.assertEqual(
            tomb.reason,
            "cancelled by the owner (box-mode worker-01 off): BIOS work",
        )

        # Cancel without a note on worker-02 has no ": <note>" suffix.
        rc, _out, err = self._run_mode(["worker-02", "hold", "--cancel-queue"])
        self.assertEqual(rc, 0, err)
        with self.store.locked(exclusive=False):
            state = self.store.load()
        self.assertEqual([r.id for r in state.requests], ["q2", "q3"])
        tomb_q4 = [t for t in state.tombstones if t.id == "q4"][0]
        self.assertEqual(tomb_q4.code, EX_CANCELLED)
        self.assertEqual(
            tomb_q4.reason, "cancelled by the owner (box-mode worker-02 hold)"
        )

    def test_class_cancel_queue_and_waiter_exit_77(self) -> None:
        self._write_box("worker-01", cls="worker", slots=2, mode="hold")
        self._write_box("worker-02", cls="worker", slots=2, mode="hold")
        self._write_box("macos-01", cls="macos", slots=2, mode="hold")

        proc, _sig, pstart = self._spawn_signal_child("cls-cancel")
        now = time.time()
        pinned_m1 = self._make_request(
            req_id="q20",
            seq=20,
            target=Target(boxes=["worker-01"]),
            pid=os.getpid(),
            pid_start=liveness.pid_start(os.getpid()) or 0,
            now=now,
        )
        pinned_m2 = self._make_request(
            req_id="q21",
            seq=21,
            target=Target(boxes=["worker-02"]),
            pid=proc.pid,
            pid_start=pstart,
            now=now,
        )
        cls_m = self._make_request(
            req_id="q22",
            seq=22,
            target=Target(cls="worker"),
            pid=proc.pid,
            pid_start=pstart,
            now=now,
        )
        pinned_mac = self._make_request(
            req_id="q23",
            seq=23,
            target=Target(boxes=["macos-01"]),
            pid=proc.pid,
            pid_start=pstart,
            now=now,
        )
        with self.store.locked(exclusive=True):
            self.store.save(
                QueueState(
                    next_seq=24,
                    requests=[pinned_m1, pinned_m2, cls_m, pinned_mac],
                )
            )

        waiter = Waiter(
            store=self.store,
            conf_dir=self.conf_dir,
            state_dir=self.state_dir,
            request=pinned_m1,
            clock=Clock(),
            err=io.StringIO(),
            pass_s=0.02,
        )

        rc, _out, err = self._run_mode(
            ["@worker", "off", "--note", "power work", "--cancel-queue"]
        )
        self.assertEqual(rc, 0, err)

        with self.store.locked(exclusive=False):
            state = self.store.load()
        self.assertEqual([r.id for r in state.requests], ["q22", "q23"])
        tombs = {t.id: t for t in state.tombstones}
        self.assertEqual(tombs["q20"].code, EX_CANCELLED)
        self.assertEqual(
            tombs["q20"].reason,
            "cancelled by the owner (box-mode worker-01 off): power work",
        )
        self.assertEqual(tombs["q21"].code, EX_CANCELLED)
        self.assertEqual(
            tombs["q21"].reason,
            "cancelled by the owner (box-mode worker-02 off): power work",
        )

        with self.assertRaises(BoxError) as ctx:
            waiter.pass_once()
        self.assertEqual(ctx.exception.code, EX_CANCELLED)
        self.assertIn("cancelled by the owner (box-mode worker-01 off): power work", ctx.exception.message)

    def test_stop_running_checks_pid_start_and_warns_for_foreign_jobs(self) -> None:
        self._write_box("worker-01", cls="worker", slots=3, mode="shared")
        self._write_box("worker-02", cls="worker", slots=2, mode="shared")

        live_proc, live_sig, live_start = self._spawn_signal_child("live-run")
        bad_proc, bad_sig, bad_start = self._spawn_signal_child("bad-start")
        other_proc, other_sig, other_start = self._spawn_signal_child("other-box")
        foreign_proc, foreign_sig = self._spawn_foreign_child(
            "foreign-job", "worker-01", [1, 2]
        )

        now = time.time()
        req_live = self._make_request(
            req_id="q10",
            seq=10,
            target=Target(boxes=["worker-01"]),
            pid=live_proc.pid,
            pid_start=live_start,
            state="running",
            box="worker-01",
            now=now,
        )
        req_bad_start = self._make_request(
            req_id="q11",
            seq=11,
            target=Target(boxes=["worker-01"]),
            pid=bad_proc.pid,
            pid_start=bad_start + 99999,
            state="running",
            box="worker-01",
            now=now,
        )
        req_other = self._make_request(
            req_id="q12",
            seq=12,
            target=Target(boxes=["worker-02"]),
            pid=other_proc.pid,
            pid_start=other_start,
            state="running",
            box="worker-02",
            now=now,
        )
        with self.store.locked(exclusive=True):
            self.store.save(
                QueueState(
                    next_seq=13, requests=[req_live, req_bad_start, req_other]
                )
            )

        rc, _out, err = self._run_mode(["worker-01", "off", "--stop-running"])
        self.assertEqual(rc, 0, err)

        self.assertTrue(_wait_until(live_sig.exists, timeout_s=5.0))
        self.assertEqual(live_sig.read_text(encoding="utf-8").strip(), "15")

        time.sleep(0.15)
        self.assertFalse(bad_sig.exists())
        self.assertIsNone(bad_proc.poll())
        self.assertFalse(other_sig.exists())
        self.assertIsNone(other_proc.poll())
        self.assertFalse(foreign_sig.exists())
        self.assertIsNone(foreign_proc.poll())

        expected_foreign = (
            f"box: slot 1 runs a job of an older box-run (pid {foreign_proc.pid}); "
            "stop it by hand if necessary"
        )
        self.assertEqual(err.strip().splitlines(), [expected_foreign])

    def test_e4_waiter_stays_queued_through_hold_off_then_starts_on_shared(self) -> None:
        self._write_box("worker-01", cls="worker", slots=2, mode="shared")
        rc, _out, err = self._run_mode(
            ["worker-01", "hold", "--until", "+1h", "--note", "BIOS work"]
        )
        self.assertEqual(rc, 0, err)

        clock = Clock()
        boxes = config.load_boxes(self.conf_dir)
        qconf = config.load_queue_config(self.conf_dir)
        run_args = cli.parse_run_args(
            ["worker-01", "--est", "10m", "--wait", "2h", "--", "true"]
        )
        validated = runner.validate(run_args, boxes, qconf)
        pstart = liveness.pid_start(os.getpid())
        assert pstart is not None
        req = runner.submit(
            store=self.store,
            boxes=boxes,
            qconf=qconf,
            v=validated,
            args=run_args,
            agent="agent-e4",
            clock=clock,
            pid=os.getpid(),
            pid_start=pstart,
            cwd=str(REPO_ROOT),
            state_dir=self.state_dir,
        )

        wait_err = io.StringIO()
        waiter = Waiter(
            store=self.store,
            conf_dir=self.conf_dir,
            state_dir=self.state_dir,
            request=req,
            clock=clock,
            err=wait_err,
            pass_s=0.02,
        )
        result: list[Started] = []
        errors: list[BaseException] = []

        def run_waiter() -> None:
            try:
                started = waiter.wait()
                self._started.append(started)
                result.append(started)
            except BaseException as exc:  # pragma: no cover
                errors.append(exc)

        thread = threading.Thread(target=run_waiter, daemon=True)
        thread.start()

        # Wait until the waiter prints the hold status line.
        self.assertTrue(
            _wait_until(
                lambda: "worker-01 is held by the owner" in wait_err.getvalue(),
                timeout_s=5.0,
            )
        )
        self.assertEqual(result, [])

        # The owner sets off with no --until; the waiter stays queued with an unknown ETA.
        rc, _out, err = self._run_mode(["worker-01", "off"])
        self.assertEqual(rc, 0, err)
        self.assertTrue(
            _wait_until(
                lambda: "ETA unknown (worker-01 is off)" in wait_err.getvalue(),
                timeout_s=5.0,
            )
        )
        self.assertEqual(result, [])

        # The owner sets shared; the waiter starts the request on worker-01.
        rc, _out, err = self._run_mode(["worker-01", "shared"])
        self.assertEqual(rc, 0, err)
        thread.join(timeout=5.0)
        self.assertFalse(thread.is_alive())
        self.assertEqual(errors, [])
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0].box.name, "worker-01")
        self.assertEqual(result[0].request.id, req.id)
        self.assertEqual(result[0].request.state, "running")

    def test_cli_dispatch_subprocess_and_usage_errors(self) -> None:
        from tests.fakebox.env import cli_argv

        self._write_box("worker-01", cls="worker", slots=2, mode="shared")
        env = self._env()

        ok = subprocess.run(
            cli_argv(
                "box-mode",
                "worker-01",
                "hold",
                "--note",
                "owner session",
            ),
            cwd=str(REPO_ROOT),
            env=env,
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
        self.assertEqual(ok.returncode, 0, ok.stderr)
        self.assertIn("worker-01: mode=hold", ok.stdout)
        self.assertIn("note='owner session'", ok.stdout)

        bad_mode = subprocess.run(
            cli_argv("box-mode", "worker-01", "invalid"),
            cwd=str(REPO_ROOT),
            env=env,
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
        self.assertEqual(bad_mode.returncode, EX_USAGE)
        self.assertIn("box: unknown mode 'invalid'", bad_mode.stderr)

        bad_box = subprocess.run(
            cli_argv("box-mode", "no-such-box", "off"),
            cwd=str(REPO_ROOT),
            env=env,
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
        self.assertEqual(bad_box.returncode, EX_USAGE)
        self.assertIn("box: unknown box 'no-such-box'", bad_box.stderr)

    def test_drain_removes_pinned_waiting_requests_with_77(self) -> None:
        self._write_box("worker-01", cls="worker", slots=2, mode="shared")
        self._write_box("worker-02", cls="worker", slots=2, mode="shared")
        self._write_box("macos-01", cls="macos", slots=2, mode="shared")
        proc, _sig, pstart = self._spawn_signal_child("drain-waiters")
        now = time.time()

        q1 = self._make_request(
            req_id="q1",
            seq=1,
            target=Target(boxes=["worker-01"]),
            pid=proc.pid,
            pid_start=pstart,
            now=now,
        )
        q2 = self._make_request(
            req_id="q2",
            seq=2,
            target=Target(boxes=["worker-01"]),
            pid=proc.pid,
            pid_start=pstart,
            now=now,
        )
        q3 = self._make_request(
            req_id="q3",
            seq=3,
            target=Target(cls="worker"),
            pid=proc.pid,
            pid_start=pstart,
            now=now,
        )
        q4 = self._make_request(
            req_id="q4",
            seq=4,
            target=Target(cls="macos"),
            pid=proc.pid,
            pid_start=pstart,
            now=now,
        )
        with self.store.locked(exclusive=True):
            self.store.save(QueueState(next_seq=5, requests=[q1, q2, q3, q4]))

        # Drain worker-01: q1 and q2 leave; q3 stays because worker-02 is open.
        rc, _out, err = self._run_mode(["worker-01", "drain", "--note", "BIOS"])
        self.assertEqual(rc, 0)
        expected_m1 = (
            "worker-01 is draining for maintenance (BIOS); "
            "it takes no new jobs; use a different box"
        )
        self.assertEqual(
            err.strip().splitlines(),
            [
                f"box: q1 (agent agent-a) left the queue: {expected_m1}",
                f"box: q2 (agent agent-a) left the queue: {expected_m1}",
            ],
        )
        with self.store.locked(exclusive=False):
            state = self.store.load()
        self.assertEqual([r.id for r in state.requests], ["q3", "q4"])
        tombs = {t.id: t for t in state.tombstones}
        for rid in ("q1", "q2"):
            self.assertEqual(tombs[rid].code, EX_CANCELLED)
            self.assertEqual(tombs[rid].reason, expected_m1)

        # Drain macos-01 (a class with one box): q4 leaves; q3 stays.
        rc2, _out2, err2 = self._run_mode(["macos-01", "drain", "--note", "BIOS"])
        self.assertEqual(rc2, 0)
        expected_mac = (
            "macos-01 is draining for maintenance (BIOS); "
            "it takes no new jobs; use a different box"
        )
        self.assertEqual(
            err2.strip().splitlines(),
            [f"box: q4 (agent agent-a) left the queue: {expected_mac}"],
        )
        with self.store.locked(exclusive=False):
            state2 = self.store.load()
        self.assertEqual([r.id for r in state2.requests], ["q3"])
        tombs2 = {t.id: t for t in state2.tombstones}
        self.assertEqual(tombs2["q4"].code, EX_CANCELLED)
        self.assertEqual(tombs2["q4"].reason, expected_mac)

    def test_drain_keeps_running_job(self) -> None:
        self._write_box("worker-01", cls="worker", slots=2, mode="shared")
        proc, sig_path = self._spawn_foreign_child("drain-run", "worker-01", [1])
        pstart = liveness.pid_start(proc.pid)
        self.assertIsNotNone(pstart)
        assert pstart is not None
        now = time.time()

        bdir = self.state_dir / "worker-01"
        liveness.write_slot_info(
            bdir,
            1,
            {
                "pid": proc.pid,
                "pid_start": pstart,
                "id": "q10",
                "seq": 10,
                "agent": "agent-a",
                "kind": "shared",
                "label": "work",
                "box": "worker-01",
                "est_s": 600,
                "hard_s": 1200,
                "allow_io": 0,
                "start": "2026-12-14 10:00:00",
                "start_ts": now,
                "cwd": str(REPO_ROOT),
                "cmd": "sleep 30",
            },
        )
        req_run = self._make_request(
            req_id="q10",
            seq=10,
            target=Target(boxes=["worker-01"]),
            pid=proc.pid,
            pid_start=pstart,
            state="running",
            box="worker-01",
            now=now,
        )
        with self.store.locked(exclusive=True):
            self.store.save(QueueState(next_seq=11, requests=[req_run]))

        rc, _out, err = self._run_mode(["worker-01", "drain", "--note", "BIOS"])
        self.assertEqual(rc, 0, err)
        self.assertEqual(err, "")

        time.sleep(0.15)
        self.assertFalse(sig_path.exists())
        self.assertIsNone(proc.poll())
        self.assertTrue(liveness.slot_busy(bdir, 1))

        with self.store.locked(exclusive=False):
            state = self.store.load()
        saved = state.find("q10")
        self.assertIsNotNone(saved)
        assert saved is not None
        self.assertEqual(saved.state, "running")
        self.assertEqual(state.tombstones, [])

    def test_drain_waiter_exits_77(self) -> None:
        self._write_box("worker-01", cls="worker", slots=2, mode="hold")
        clock = Clock()
        boxes = config.load_boxes(self.conf_dir)
        qconf = config.load_queue_config(self.conf_dir)
        run_args = cli.parse_run_args(
            ["worker-01", "--est", "10m", "--wait", "2h", "--", "true"]
        )
        validated = runner.validate(run_args, boxes, qconf)
        pstart = liveness.pid_start(os.getpid())
        assert pstart is not None
        req = runner.submit(
            store=self.store,
            boxes=boxes,
            qconf=qconf,
            v=validated,
            args=run_args,
            agent="agent-drain",
            clock=clock,
            pid=os.getpid(),
            pid_start=pstart,
            cwd=str(REPO_ROOT),
            state_dir=self.state_dir,
        )

        wait_err = io.StringIO()
        waiter = Waiter(
            store=self.store,
            conf_dir=self.conf_dir,
            state_dir=self.state_dir,
            request=req,
            clock=clock,
            err=wait_err,
            pass_s=0.02,
        )
        result: list[Started] = []
        errors: list[BaseException] = []

        def run_waiter() -> None:
            try:
                started = waiter.wait()
                self._started.append(started)
                result.append(started)
            except BaseException as exc:
                errors.append(exc)

        thread = threading.Thread(target=run_waiter, daemon=True)
        thread.start()

        self.assertTrue(
            _wait_until(
                lambda: "worker-01 is held by the owner" in wait_err.getvalue(),
                timeout_s=5.0,
            )
        )

        rc, _out, err = self._run_mode(["worker-01", "drain", "--note", "BIOS"])
        self.assertEqual(rc, 0)
        self.assertIn(f"box: {req.id} (agent agent-drain) left the queue:", err)

        thread.join(timeout=5.0)
        self.assertFalse(thread.is_alive())
        self.assertEqual(result, [])
        self.assertEqual(len(errors), 1)
        self.assertIsInstance(errors[0], BoxError)
        assert isinstance(errors[0], BoxError)
        self.assertEqual(errors[0].code, EX_CANCELLED)
        self.assertIn("is draining for maintenance (BIOS)", errors[0].message)

    def test_drain_then_shared_and_drain_then_off(self) -> None:
        conf_path = self._write_box("worker-01", cls="worker", slots=2, mode="shared")

        rc, _out, err = self._run_mode(["worker-01", "drain", "--note", "BIOS"])
        self.assertEqual(rc, 0, err)
        self.assertEqual(config.load_boxes(self.conf_dir)["worker-01"].mode, "drain")

        rc, _out, err = self._run_mode(["worker-01", "shared"])
        self.assertEqual(rc, 0, err)
        self.assertEqual(err, "")
        self.assertIn("mode=shared", conf_path.read_text(encoding="utf-8"))
        boxes = config.load_boxes(self.conf_dir)
        self.assertEqual(boxes["worker-01"].mode, "shared")

        clock = Clock()
        qconf = config.load_queue_config(self.conf_dir)
        run_args = cli.parse_run_args(["worker-01", "--est", "10m", "--", "true"])
        validated = runner.validate(run_args, boxes, qconf)
        pstart = liveness.pid_start(os.getpid())
        assert pstart is not None
        req = runner.submit(
            store=self.store,
            boxes=boxes,
            qconf=qconf,
            v=validated,
            args=run_args,
            agent="agent-a",
            clock=clock,
            pid=os.getpid(),
            pid_start=pstart,
            cwd=str(REPO_ROOT),
            state_dir=self.state_dir,
        )
        self.assertEqual(req.state, "waiting")

        # Drain, then off gives mode=off.
        rc, _out, _err = self._run_mode(["worker-01", "drain"])
        self.assertEqual(rc, 0)
        rc, _out, err = self._run_mode(["worker-01", "off"])
        self.assertEqual(rc, 0, err)
        self.assertIn("mode=off", conf_path.read_text(encoding="utf-8"))
        self.assertEqual(config.load_boxes(self.conf_dir)["worker-01"].mode, "off")

        # Release after drain gives shared.
        rc, _out, err = self._run_mode(["worker-01", "drain"])
        self.assertEqual(rc, 0, err)
        rc, _out, err = self._run_mode(["worker-01", "release"])
        self.assertEqual(rc, 0, err)
        self.assertIn("mode=shared", conf_path.read_text(encoding="utf-8"))
        self.assertEqual(config.load_boxes(self.conf_dir)["worker-01"].mode, "shared")

    def test_class_drain_changes_each_box(self) -> None:
        self._write_box("worker-01", cls="worker", slots=2, mode="shared")
        self._write_box("worker-02", cls="worker", slots=2, mode="shared")
        self._write_box("macos-01", cls="macos", slots=2, mode="shared")
        proc, _sig, pstart = self._spawn_signal_child("cls-drain")
        now = time.time()

        q1 = self._make_request(
            req_id="q1",
            seq=1,
            target=Target(cls="worker"),
            pid=proc.pid,
            pid_start=pstart,
            now=now,
        )
        q2 = self._make_request(
            req_id="q2",
            seq=2,
            target=Target(boxes=["macos-01"]),
            pid=proc.pid,
            pid_start=pstart,
            now=now,
        )
        with self.store.locked(exclusive=True):
            self.store.save(QueueState(next_seq=3, requests=[q1, q2]))

        rc, out, err = self._run_mode(["@worker", "drain", "--note", "rack work"])
        self.assertEqual(rc, 0)

        boxes = config.load_boxes(self.conf_dir)
        self.assertEqual(boxes["worker-01"].mode, "drain")
        self.assertEqual(boxes["worker-02"].mode, "drain")
        self.assertEqual(boxes["macos-01"].mode, "shared")
        self.assertIn("worker-01: mode=drain", out)
        self.assertIn("worker-02: mode=drain", out)

        expected = (
            "worker-01 (rack work), worker-02 (rack work) are draining for maintenance; "
            "they take no new jobs; use a different box"
        )
        self.assertEqual(
            err.strip().splitlines(),
            [f"box: q1 (agent agent-a) left the queue: {expected}"],
        )

        with self.store.locked(exclusive=False):
            state = self.store.load()
        self.assertEqual([r.id for r in state.requests], ["q2"])
        tombs = {t.id: t for t in state.tombstones}
        self.assertEqual(tombs["q1"].code, EX_CANCELLED)
        self.assertEqual(tombs["q1"].reason, expected)

    def test_mode_help_lists_drain_and_maintenance(self) -> None:
        rc, out, err = self._run_mode(["--help"])
        self.assertEqual(rc, 0)
        self.assertEqual(err, "")
        self.assertIn("drain", out)
        self.assertIn("Maintenance:", out)


if __name__ == "__main__":
    unittest.main()
