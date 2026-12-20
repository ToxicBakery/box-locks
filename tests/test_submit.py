"""Unit tests for box-run option parse, validation, and queue submit."""

from __future__ import annotations

import json
import os
from pathlib import Path
import tempfile
import time
import unittest

from boxq.cli import RunArgs, parse_run_args
from boxq.clock import FakeClock, parse_iso
from boxq.config import (
    BoxConfig,
    QueueConfig,
    load_boxes,
    load_queue_config,
    set_box_keys,
)
from boxq.errors import BoxError, EX_CANCELLED, EX_REFUSED, EX_USAGE
from boxq.liveness import pid_start, release_lock, slot_lock_path, take_lock, write_slot_info
from boxq.model import Request, Target
from boxq.runner import Validated, check_detached, submit, timeout_est, validate
from boxq.store import QueueStore


class TestParseRunArgs(unittest.TestCase):
    """Tests for boxq.cli.parse_run_args."""

    def test_legacy_timeout_form(self) -> None:
        argv = [
            "worker-01",
            "--exclusive",
            "--wait",
            "2h",
            "--label",
            "suite3",
            "--",
            "timeout 85m bash x.sh",
        ]
        parsed = parse_run_args(argv)
        self.assertEqual(
            parsed,
            RunArgs(
                positional="worker-01",
                any_list=None,
                tags=[],
                kind="exclusive",
                est_text=None,
                wait_text="2h",
                label="suite3",
                prefer=None,
                allow_io=False,
                settle_text=None,
                agent=None,
                push=[],
                pull=[],
                cmd="timeout 85m bash x.sh",
            ),
        )

    def test_opt_equals_value_and_flags(self) -> None:
        argv = [
            "@worker",
            "--exclusive",
            "--allow-io",
            "--est=45m",
            "--wait=inf",
            "--label=bench-1",
            "--prefer=worker-01",
            "--settle=5",
            "--agent=bot-1",
            "--tag=gpu",
            "--push=a:b",
            "--pull=c:d",
            "--",
            "echo",
            "hello",
            "world",
        ]
        parsed = parse_run_args(argv)
        self.assertEqual(parsed.positional, "@worker")
        self.assertIsNone(parsed.any_list)
        self.assertEqual(parsed.tags, ["gpu"])
        self.assertEqual(parsed.kind, "exclusive")
        self.assertEqual(parsed.est_text, "45m")
        self.assertEqual(parsed.wait_text, "inf")
        self.assertEqual(parsed.label, "bench-1")
        self.assertEqual(parsed.prefer, "worker-01")
        self.assertTrue(parsed.allow_io)
        self.assertEqual(parsed.settle_text, "5")
        self.assertEqual(parsed.agent, "bot-1")
        self.assertEqual(parsed.push, ["a:b"])
        self.assertEqual(parsed.pull, ["c:d"])
        self.assertEqual(parsed.cmd, "echo hello world")

    def test_any_without_positional_and_repeated_options(self) -> None:
        argv = [
            "--any",
            "a,b",
            "--tag",
            "t1",
            "--tag=t2",
            "--push",
            "src1:dst1",
            "--push=src2:dst2",
            "--pull",
            "r1:l1",
            "--pull=r2:l2",
            "--est",
            "10m",
            "--",
            "true",
        ]
        parsed = parse_run_args(argv)
        self.assertIsNone(parsed.positional)
        self.assertEqual(parsed.any_list, ["a", "b"])
        self.assertEqual(parsed.tags, ["t1", "t2"])
        self.assertEqual(parsed.kind, "shared")
        self.assertEqual(parsed.push, ["src1:dst1", "src2:dst2"])
        self.assertEqual(parsed.pull, ["r1:l1", "r2:l2"])
        self.assertEqual(parsed.cmd, "true")

    def test_light_valid(self) -> None:
        parsed = parse_run_args(["worker-01", "--light", "--", "ls", "-la"])
        self.assertEqual(parsed.positional, "worker-01")
        self.assertEqual(parsed.kind, "light")
        self.assertEqual(parsed.cmd, "ls -la")

    def test_empty_label_with_equals_allowed(self) -> None:
        parsed = parse_run_args(["worker-01", "--label=", "--", "true"])
        self.assertEqual(parsed.label, "")

    def test_error_cases(self) -> None:
        cases: list[tuple[list[str], str]] = [
            ([], "--"),
            (["worker-01", "--est", "10m"], "--"),
            (["worker-01", "--"], "no command"),
            (["worker-01", "--", "   "], "no command"),
            (
                ["worker-01", "--bogus", "--", "ls"],
                "unknown option '--bogus' (put the command after --)",
            ),
            (
                ["worker-01", "ls"],
                "unknown option 'ls' (put the command after --)",
            ),
            (
                ["-x", "--", "ls"],
                "unknown option '-x' (put the command after --)",
            ),
            (["worker-01", "--wait"], "--wait needs a value"),
            (["worker-01", "--est", "--", "ls"], "--est needs a value"),
            (["worker-01", "--est=", "--", "ls"], "--est needs a value"),
            (["--any=", "--", "ls"], "--any needs a value"),
            (["--any", "a,,b", "--", "ls"], "bad --any"),
            (["worker-01", "--exclusive=1", "--", "ls"], "takes no value"),
            (["worker-01", "--light=1", "--", "ls"], "takes no value"),
            (["worker-01", "--allow-io=true", "--", "ls"], "takes no value"),
            (["worker-01", "--exclusive", "--light", "--", "ls"], "--exclusive"),
            (["worker-01", "--light", "--est", "5m", "--", "ls"], "--est"),
            (["--light", "--any", "a,b", "--", "ls"], "--any"),
            (["worker-01", "--light", "--tag", "fast", "--", "ls"], "--tag"),
            (["@worker", "--light", "--", "ls"], "class"),
            (["--light", "--", "ls"], "--light"),
        ]
        for argv, snippet in cases:
            with self.subTest(argv=argv):
                with self.assertRaises(BoxError) as ctx:
                    parse_run_args(argv)
                self.assertEqual(ctx.exception.code, EX_USAGE)
                self.assertIn(snippet, ctx.exception.message)


class TestTimeoutEst(unittest.TestCase):
    """Tests for boxq.runner.timeout_est."""

    def test_timeout_forms(self) -> None:
        cases: list[tuple[str, int | None]] = [
            ("timeout 85m bash x", 5100),
            ("timeout -k 60 85m bash", 5100),
            ("timeout --kill-after=5 -s KILL 2h x", 7200),
            ("timeout --kill-after 5 --signal=TERM 2h x", 7200),
            ("timeout --signal KILL 90m x", 5400),
            ("timeout 300 x", 300),
            ("timeout --preserve-status 1h30m x", 5400),
            ("timeout --foreground -v --verbose 45m x", 2700),
            ("timeout -k60 -sKILL 10m x", 600),
            ("bash x.sh", None),
            ("", None),
            ("timeout", None),
            ("timeout -k 60", None),
            ("timeout badval bash x", None),
            ("timeout --unknown 30m x", None),
            ('timeout 85m "unterminated quote', None),
        ]
        for cmd, expected in cases:
            with self.subTest(cmd=cmd):
                self.assertEqual(timeout_est(cmd), expected)


class TestCheckDetached(unittest.TestCase):
    """Tests for boxq.runner.check_detached."""

    def test_refused_commands(self) -> None:
        word_cases = [
            "nohup x",
            "setsid x",
            "bash -c 'sleep 10; disown'",
        ]
        for cmd in word_cases:
            with self.subTest(cmd=cmd):
                with self.assertRaises(BoxError) as ctx:
                    check_detached(cmd)
                self.assertEqual(ctx.exception.code, EX_USAGE)
                self.assertEqual(
                    ctx.exception.message,
                    "detached remote jobs are not permitted (nohup, setsid, disown); "
                    "keep the job in the session",
                )

        amp_cases = [
            "x &",
            "x &   ",
            "sleep 10 &",
        ]
        for cmd in amp_cases:
            with self.subTest(cmd=cmd):
                with self.assertRaises(BoxError) as ctx:
                    check_detached(cmd)
                self.assertEqual(ctx.exception.code, EX_USAGE)
                self.assertEqual(
                    ctx.exception.message,
                    "a trailing '&' detaches the remote job; keep the job in the session",
                )

    def test_permitted_commands(self) -> None:
        allowed = [
            "a && b",
            "echo nohupx",
            "echo xsetsid",
            "echo disowned",
            "cmd > out 2>&1",
        ]
        for cmd in allowed:
            with self.subTest(cmd=cmd):
                check_detached(cmd)


class TestValidateAndSubmit(unittest.TestCase):
    """Tests for boxq.runner.validate and boxq.runner.submit."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.conf_dir = self.root / "conf"
        self.state_dir = self.root / "state"
        self.conf_dir.mkdir()
        self.state_dir.mkdir()

        (self.conf_dir / "box1.conf").write_text(
            "ssh=box1\n"
            "hosts=box1 box1-alias\n"
            "class=worker\n"
            "tags=gpu\n"
            "slots=2\n"
            "mode=shared\n"
            "max_est_shared=12h\n"
            "max_est_exclusive=3h\n"
            "transport=local\n",
            encoding="utf-8",
        )
        (self.conf_dir / "box2.conf").write_text(
            "ssh=box2\n"
            "hosts=box2\n"
            "class=worker\n"
            "tags=cpu\n"
            "slots=2\n"
            "mode=shared\n"
            "max_est_shared=12h\n"
            "max_est_exclusive=5h\n"
            "transport=local\n",
            encoding="utf-8",
        )
        self.boxes: dict[str, BoxConfig] = load_boxes(self.conf_dir)
        self.qconf: QueueConfig = load_queue_config(self.conf_dir)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_validate_est_bare_minutes(self) -> None:
        args = parse_run_args(["box1", "--est", "30", "--", "echo ok"])
        val = validate(args, self.boxes, self.qconf)
        self.assertIsInstance(val, Validated)
        self.assertEqual(val.target, Target(boxes=["box1"], cls=None, tags=[]))
        self.assertEqual(val.kind, "shared")
        self.assertEqual(val.est_s, 1800)
        self.assertEqual(val.hard_s, 2400)
        self.assertEqual(val.wait_s, 0)
        self.assertEqual(val.settle_s, 0)
        self.assertEqual(val.warnings, [])

    def test_validate_est_from_timeout_with_warning(self) -> None:
        args = parse_run_args(
            ["box1", "--exclusive", "--", "timeout 85m bash x.sh"]
        )
        val = validate(args, self.boxes, self.qconf)
        self.assertEqual(val.est_s, 5100)
        self.assertEqual(val.hard_s, 6375)
        self.assertEqual(len(val.warnings), 1)
        self.assertIn("--est not given", val.warnings[0])
        self.assertIn("from timeout", val.warnings[0])

    def test_validate_require_est_warn_and_error(self) -> None:
        args = parse_run_args(["box1", "--", "echo ok"])
        warn_conf = QueueConfig(require_est="warn", default_est_shared=3600)
        val = validate(args, self.boxes, warn_conf)
        self.assertEqual(val.est_s, 3600)
        self.assertEqual(len(val.warnings), 1)
        self.assertIn("--est not given; using the default", val.warnings[0])
        self.assertIn("give --est DUR (expected run time)", val.warnings[0])

        err_conf = QueueConfig(require_est="error")
        with self.assertRaises(BoxError) as ctx:
            validate(args, self.boxes, err_conf)
        self.assertEqual(ctx.exception.code, EX_USAGE)
        self.assertEqual(
            ctx.exception.message,
            "--est is required (expected run time), for example --est 30m",
        )

    def test_validate_min_and_max_est(self) -> None:
        short_args = parse_run_args(["box1", "--est", "30s", "--", "echo ok"])
        with self.assertRaises(BoxError) as ctx:
            validate(short_args, self.boxes, self.qconf)
        self.assertEqual(ctx.exception.code, EX_USAGE)

        long_args = parse_run_args(
            ["box1", "--exclusive", "--est", "4h", "--", "echo ok"]
        )
        with self.assertRaises(BoxError) as ctx2:
            validate(long_args, self.boxes, self.qconf)
        self.assertEqual(ctx2.exception.code, EX_USAGE)
        self.assertIn("3h", ctx2.exception.message)

        # Class target succeeds when at least one candidate box accepts est.
        class_args = parse_run_args(
            ["@worker", "--exclusive", "--est", "4h", "--", "echo ok"]
        )
        val = validate(class_args, self.boxes, self.qconf)
        self.assertEqual(val.est_s, 14400)

    def test_validate_timeout_longer_than_hard_warning(self) -> None:
        args = parse_run_args(
            ["box1", "--est", "2h", "--", "timeout 3h bash run.sh"]
        )
        val = validate(args, self.boxes, self.qconf)
        self.assertEqual(val.est_s, 7200)
        self.assertEqual(val.hard_s, 9000)
        self.assertEqual(
            val.warnings,
            [
                "timeout 3h is longer than the hard limit 2h30m; "
                "the queue stops the job first"
            ],
        )

    def test_validate_wait_inf_settle_and_prefer(self) -> None:
        args = parse_run_args(
            [
                "@worker",
                "--est",
                "30m",
                "--wait",
                "inf",
                "--settle",
                "5",
                "--prefer",
                "box1-alias",
                "--",
                "echo ok",
            ]
        )
        val = validate(args, self.boxes, self.qconf)
        self.assertIsNone(val.wait_s)
        self.assertEqual(val.settle_s, 300)

        bad_prefer = parse_run_args(
            ["@worker", "--est", "30m", "--prefer", "nope", "--", "echo ok"]
        )
        with self.assertRaises(BoxError) as ctx:
            validate(bad_prefer, self.boxes, self.qconf)
        self.assertEqual(ctx.exception.code, EX_USAGE)

    def test_validate_bad_durations_and_detached(self) -> None:
        bad_cases = [
            ["box1", "--est", "bad", "--", "echo ok"],
            ["box1", "--est", "inf", "--", "echo ok"],
            ["box1", "--est", "10m", "--wait", "-5", "--", "echo ok"],
            ["box1", "--est", "10m", "--settle", "bad", "--", "echo ok"],
            ["box1", "--est", "10m", "--", "nohup echo ok"],
            ["box1", "--light", "--", "ls"],
        ]
        for argv in bad_cases:
            with self.subTest(argv=argv):
                args = parse_run_args(argv)
                with self.assertRaises(BoxError) as ctx:
                    validate(args, self.boxes, self.qconf)
                self.assertEqual(ctx.exception.code, EX_USAGE)

    def test_submit_ids_rounds_limits_and_persistence(self) -> None:
        store = QueueStore(self.state_dir)
        clock = FakeClock(start=1_800_000_000.0)
        my_pid = os.getpid()
        my_start = pid_start(my_pid)
        assert my_start is not None

        def do_submit(argv: list[str], agent: str) -> Request:
            args = parse_run_args(argv)
            val = validate(args, self.boxes, self.qconf)
            return submit(
                store=store,
                boxes=self.boxes,
                qconf=self.qconf,
                v=val,
                args=args,
                agent=agent,
                clock=clock,
                pid=my_pid,
                pid_start=my_start,
                cwd="/tmp/work",
                state_dir=self.state_dir,
            )

        before_real = time.time()
        r1 = do_submit(
            [
                "@worker",
                "--est",
                "20m",
                "--wait",
                "1h",
                "--prefer",
                "box1-alias",
                "--label",
                "job1",
                "--settle",
                "5",
                "--",
                "echo 1",
            ],
            agent="agent-A",
        )
        after_real = time.time()

        self.assertEqual(r1.id, "q1")
        self.assertEqual(r1.seq, 1)
        self.assertEqual(r1.round, 0)
        self.assertEqual(r1.slots, 1)
        self.assertEqual(r1.state, "waiting")
        self.assertEqual(r1.prefer, "box1")
        self.assertEqual(r1.label, "job1")
        self.assertEqual(r1.settle_s, 300)
        self.assertEqual(r1.submitted, 1_800_000_000.0)
        self.assertEqual(r1.wait_until, 1_800_003_600.0)
        self.assertGreaterEqual(r1.heartbeat, before_real - 1.0)
        self.assertLessEqual(r1.heartbeat, after_real + 1.0)

        clock.advance(10.0)
        r2 = do_submit(
            ["box1", "--exclusive", "--est", "30m", "--wait", "inf", "--allow-io", "--", "echo 2"],
            agent="agent-A",
        )
        self.assertEqual(r2.id, "q2")
        self.assertEqual(r2.seq, 2)
        self.assertEqual(r2.round, 1)
        self.assertEqual(r2.slots, 0)
        self.assertTrue(r2.allow_io)
        self.assertIsNone(r2.wait_until)

        # Second exclusive request of agent-A on box1 is refused with EX_REFUSED (75).
        with self.assertRaises(BoxError) as excl_ctx:
            do_submit(["box1", "--exclusive", "--est", "30m", "--", "echo 3"], agent="agent-A")
        self.assertEqual(excl_ctx.exception.code, EX_REFUSED)
        self.assertIn("max_exclusive_per_agent=1", excl_ctx.exception.message)

        # Different agent has its own round (0) and exclusive limit.
        rb1 = do_submit(["box2", "--exclusive", "--est", "30m", "--", "echo b1"], agent="agent-B")
        self.assertEqual(rb1.id, "q3")
        self.assertEqual(rb1.round, 0)

        # Third and fourth waiting requests of agent-A succeed.
        r3 = do_submit(["box1", "--est", "10m", "--", "echo 4"], agent="agent-A")
        r4 = do_submit(["box1", "--est", "10m", "--", "echo 5"], agent="agent-A")
        self.assertEqual(r3.id, "q4")
        self.assertEqual(r3.round, 2)
        self.assertEqual(r4.id, "q5")
        self.assertEqual(r4.round, 3)

        # Fifth waiting request of agent-A is refused with EX_REFUSED (75).
        with self.assertRaises(BoxError) as q_ctx:
            do_submit(["box1", "--est", "10m", "--", "echo 6"], agent="agent-A")
        self.assertEqual(q_ctx.exception.code, EX_REFUSED)
        self.assertEqual(
            q_ctx.exception.message,
            "agent agent-A has 4 queued requests on box1 (max_queued_per_agent=4)",
        )

        # Verify queue.json holds all five persisted requests.
        raw_path = self.state_dir / "queue.json"
        self.assertTrue(raw_path.is_file())
        raw_data = json.loads(raw_path.read_text(encoding="utf-8"))
        self.assertEqual([item["id"] for item in raw_data["requests"]], ["q1", "q2", "q3", "q4", "q5"])
        self.assertEqual(parse_iso(raw_data["requests"][0]["submitted"]), 1_800_000_000.0)
        self.assertIsNone(raw_data["requests"][1]["wait_until"])

        with store.locked(exclusive=False):
            loaded = store.load()
        self.assertEqual(len(loaded.requests), 5)
        self.assertIsNotNone(loaded.find("q1"))
        self.assertIsNotNone(loaded.find("q5"))

    def test_submit_counts_running_exclusive_and_cleans_dead_waiter(self) -> None:
        store = QueueStore(self.state_dir)
        clock = FakeClock(start=1_800_000_000.0)
        my_pid = os.getpid()
        my_start = pid_start(my_pid)
        assert my_start is not None

        # Hold a real slot lock for an active exclusive job of agent-A.
        bdir = self.state_dir / "box1"
        fd1 = take_lock(slot_lock_path(bdir, 1))
        assert fd1 is not None
        self.addCleanup(release_lock, fd1)
        write_slot_info(bdir, 1, {"id": "q1", "agent": "agent-A", "kind": "exclusive"})

        with store.locked(exclusive=True):
            state = store.load()
            state.next_seq = 3
            state.requests = [
                Request(
                    id="q1",
                    seq=1,
                    agent="agent-A",
                    label="run-excl",
                    kind="exclusive",
                    slots=2,
                    est_s=1800,
                    hard_s=2400,
                    target=Target(boxes=["box1"]),
                    pid=my_pid,
                    pid_start=my_start,
                    cwd="/tmp",
                    cmd="sleep 10",
                    submitted=clock.now(),
                    heartbeat=time.time(),
                    state="running",
                    box="box1",
                    started=clock.now(),
                ),
                Request(
                    id="q2",
                    seq=2,
                    agent="agent-A",
                    label="dead-waiter",
                    kind="shared",
                    slots=1,
                    est_s=600,
                    hard_s=1200,
                    target=Target(boxes=["box1"]),
                    pid=my_pid,
                    pid_start=my_start + 999999,
                    cwd="/tmp",
                    cmd="sleep 10",
                    submitted=clock.now(),
                    heartbeat=time.time(),
                    state="waiting",
                ),
            ]
            store.save(state)

        # An active exclusive job on box1 blocks a second exclusive submit on box1.
        excl_args = parse_run_args(["box1", "--exclusive", "--est", "15m", "--", "echo x"])
        excl_val = validate(excl_args, self.boxes, self.qconf)
        with self.assertRaises(BoxError) as ctx:
            submit(
                store=store,
                boxes=self.boxes,
                qconf=self.qconf,
                v=excl_val,
                args=excl_args,
                agent="agent-A",
                clock=clock,
                pid=my_pid,
                pid_start=my_start,
                cwd="/tmp",
                state_dir=self.state_dir,
            )
        self.assertEqual(ctx.exception.code, EX_REFUSED)

        # Shared submit on box1 cleans the dead waiter (q2) and counts only q1 in round.
        shared_args = parse_run_args(["box1", "--est", "15m", "--", "echo s"])
        shared_val = validate(shared_args, self.boxes, self.qconf)
        req = submit(
            store=store,
            boxes=self.boxes,
            qconf=self.qconf,
            v=shared_val,
            args=shared_args,
            agent="agent-A",
            clock=clock,
            pid=my_pid,
            pid_start=my_start,
            cwd="/tmp",
            state_dir=self.state_dir,
        )
        self.assertEqual(req.id, "q3")
        self.assertEqual(req.round, 1)

        with store.locked(exclusive=False):
            loaded = store.load()
        self.assertEqual([r.id for r in loaded.requests], ["q1", "q3"])
        self.assertTrue(any(t.id == "q2" for t in loaded.tombstones))

    def test_submit_refuses_pinned_drain_box(self) -> None:
        set_box_keys(self.conf_dir, "box1", mode="drain", mode_note="BIOS update")
        boxes = load_boxes(self.conf_dir)
        store = QueueStore(self.state_dir)
        clock = FakeClock(start=1_800_000_000.0)
        my_pid = os.getpid()
        my_start = pid_start(my_pid)
        assert my_start is not None

        with store.locked(exclusive=False):
            initial_seq = store.load().next_seq

        cases = [
            ["box1", "--est", "15m", "--", "echo s"],
            ["box1", "--exclusive", "--est", "15m", "--", "echo x"],
            ["box1", "--est", "15m", "--wait", "3h", "--", "echo w"],
        ]
        expected_msg = (
            "box1 is draining for maintenance (BIOS update); "
            "it takes no new jobs; use a different box"
        )
        for argv in cases:
            with self.subTest(argv=argv):
                args = parse_run_args(argv)
                val = validate(args, boxes, self.qconf)
                with self.assertRaises(BoxError) as ctx:
                    submit(
                        store=store,
                        boxes=boxes,
                        qconf=self.qconf,
                        v=val,
                        args=args,
                        agent="agent-A",
                        clock=clock,
                        pid=my_pid,
                        pid_start=my_start,
                        cwd="/tmp/work",
                        state_dir=self.state_dir,
                    )
                self.assertEqual(ctx.exception.code, EX_CANCELLED)
                self.assertEqual(ctx.exception.message, expected_msg)

        with store.locked(exclusive=False):
            loaded = store.load()
        self.assertEqual(loaded.requests, [])
        self.assertEqual(loaded.next_seq, initial_seq)

    def test_submit_refuses_class_when_all_boxes_drain(self) -> None:
        set_box_keys(self.conf_dir, "box1", mode="drain", mode_note="fans")
        set_box_keys(self.conf_dir, "box2", mode="drain")
        boxes = load_boxes(self.conf_dir)
        store = QueueStore(self.state_dir)
        clock = FakeClock(start=1_800_000_000.0)
        my_pid = os.getpid()
        my_start = pid_start(my_pid)
        assert my_start is not None

        args = parse_run_args(["@worker", "--est", "15m", "--wait", "1h", "--", "echo ok"])
        val = validate(args, boxes, self.qconf)
        with self.assertRaises(BoxError) as ctx:
            submit(
                store=store,
                boxes=boxes,
                qconf=self.qconf,
                v=val,
                args=args,
                agent="agent-A",
                clock=clock,
                pid=my_pid,
                pid_start=my_start,
                cwd="/tmp/work",
                state_dir=self.state_dir,
            )
        self.assertEqual(ctx.exception.code, EX_CANCELLED)
        self.assertEqual(
            ctx.exception.message,
            "box1 (fans), box2 are draining for maintenance; "
            "they take no new jobs; use a different box",
        )

    def test_submit_accepts_class_with_one_open_box(self) -> None:
        set_box_keys(self.conf_dir, "box1", mode="drain", mode_note="fans")
        boxes = load_boxes(self.conf_dir)
        store = QueueStore(self.state_dir)
        clock = FakeClock(start=1_800_000_000.0)
        my_pid = os.getpid()
        my_start = pid_start(my_pid)
        assert my_start is not None

        args = parse_run_args(["@worker", "--est", "15m", "--", "echo ok"])
        val = validate(args, boxes, self.qconf)
        req = submit(
            store=store,
            boxes=boxes,
            qconf=self.qconf,
            v=val,
            args=args,
            agent="agent-A",
            clock=clock,
            pid=my_pid,
            pid_start=my_start,
            cwd="/tmp/work",
            state_dir=self.state_dir,
        )
        self.assertEqual(req.id, "q1")
        self.assertEqual(req.state, "waiting")
        with store.locked(exclusive=False):
            loaded = store.load()
        self.assertIsNotNone(loaded.find("q1"))

    def test_submit_drain_check_before_agent_limit(self) -> None:
        set_box_keys(self.conf_dir, "box1", mode="drain", mode_note="BIOS update")
        boxes = load_boxes(self.conf_dir)
        store = QueueStore(self.state_dir)
        clock = FakeClock(start=1_800_000_000.0)
        my_pid = os.getpid()
        my_start = pid_start(my_pid)
        assert my_start is not None

        # Fill agent-A up to max_queued_per_agent on box2.
        for idx in range(self.qconf.max_queued_per_agent):
            args = parse_run_args(["box2", "--est", "10m", "--", f"echo {idx}"])
            val = validate(args, boxes, self.qconf)
            submit(
                store=store,
                boxes=boxes,
                qconf=self.qconf,
                v=val,
                args=args,
                agent="agent-A",
                clock=clock,
                pid=my_pid,
                pid_start=my_start,
                cwd="/tmp/work",
                state_dir=self.state_dir,
            )

        # Next submit to drain box1 gets code 77 with the drain message.
        drain_args = parse_run_args(["box1", "--est", "10m", "--", "echo drain"])
        drain_val = validate(drain_args, boxes, self.qconf)
        with self.assertRaises(BoxError) as ctx:
            submit(
                store=store,
                boxes=boxes,
                qconf=self.qconf,
                v=drain_val,
                args=drain_args,
                agent="agent-A",
                clock=clock,
                pid=my_pid,
                pid_start=my_start,
                cwd="/tmp/work",
                state_dir=self.state_dir,
            )
        self.assertEqual(ctx.exception.code, EX_CANCELLED)
        self.assertEqual(
            ctx.exception.message,
            "box1 is draining for maintenance (BIOS update); "
            "it takes no new jobs; use a different box",
        )


if __name__ == "__main__":
    unittest.main()
