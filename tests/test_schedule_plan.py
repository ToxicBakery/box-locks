"""Unit and property tests for boxq.schedule.plan and starts_now."""

from __future__ import annotations

import copy
from datetime import datetime
import os
import random
import time
import unittest

from boxq.config import BoxConfig, QueueConfig
from boxq.model import Plan, Request, RunningJob, Target
from boxq.schedule import (
    Interval,
    max_used,
    plan,
    planned_end,
    starts_now,
)


class TestSchedulePlan(unittest.TestCase):
    """Tests for boxq.schedule.plan and boxq.schedule.starts_now."""

    def setUp(self) -> None:
        self._old_tz = os.environ.get("TZ")
        os.environ["TZ"] = "America/Los_Angeles"
        time.tzset()
        self.qconf = QueueConfig()

    def tearDown(self) -> None:
        if self._old_tz is None:
            os.environ.pop("TZ", None)
        else:
            os.environ["TZ"] = self._old_tz
        time.tzset()

    def _at(self, hour: int, minute: int, second: int = 0) -> float:
        return datetime(2026, 12, 14, hour, minute, second).timestamp()

    def _make_box(
        self,
        name: str,
        *,
        cls: str | None = None,
        tags: list[str] | None = None,
        slots: int = 2,
        mode: str = "shared",
        mode_until: float | None = None,
        max_est_shared: int = 12 * 3600,
        max_est_exclusive: int = 3 * 3600,
    ) -> BoxConfig:
        return BoxConfig(
            name=name,
            ssh=name,
            hosts=[name],
            cls=name if cls is None else cls,
            tags=[] if tags is None else list(tags),
            slots=slots,
            mode=mode,
            mode_until=mode_until,
            max_est_shared=max_est_shared,
            max_est_exclusive=max_est_exclusive,
            transport="local",
        )

    def _three_boxes(self) -> dict[str, BoxConfig]:
        return {
            "worker-01": self._make_box(
                "worker-01", cls="worker", tags=["gpu"], slots=2
            ),
            "worker-02": self._make_box(
                "worker-02", cls="worker", tags=["cpu"], slots=2
            ),
            "macos-01": self._make_box("macos-01", cls="macos", tags=[], slots=2),
        }

    def _make_job(
        self,
        job_id: str,
        agent: str | None,
        box: str,
        start: float,
        est_min: int,
        *,
        kind: str = "shared",
        slots: int = 1,
        hard_s: int | None = None,
        foreign: bool = False,
        approximate: bool = False,
    ) -> RunningJob:
        est_s = est_min * 60
        return RunningJob(
            id=job_id,
            agent=agent,
            kind=kind,
            label=job_id,
            box=box,
            slots=slots,
            start=start,
            est_s=est_s,
            hard_s=self.qconf.hard_s(est_s) if hard_s is None else hard_s,
            foreign=foreign,
            approximate=approximate,
        )

    def _make_req(
        self,
        req_id: str,
        seq: int,
        agent: str,
        target: Target,
        est_min: int,
        *,
        kind: str = "shared",
        slots: int | None = None,
        hard_s: int | None = None,
        prefer: str | None = None,
        limit_free: bool = False,
        settle_s: int = 0,
        priority: int = 0,
        sub: int = 0,
        round_num: int = 0,
        frozen: bool = False,
        reserved_box: str | None = None,
    ) -> Request:
        est_s = est_min * 60
        t0 = self._at(10, 0)
        req_slots = (1 if kind == "shared" else 2) if slots is None else slots
        return Request(
            id=req_id,
            seq=seq,
            agent=agent,
            label=req_id,
            kind=kind,
            slots=req_slots,
            est_s=est_s,
            hard_s=self.qconf.hard_s(est_s) if hard_s is None else hard_s,
            target=target,
            prefer=prefer,
            limit_free=limit_free,
            settle_s=settle_s,
            pid=1000 + seq,
            pid_start=50000,
            cwd="/tmp",
            cmd="true",
            submitted=t0,
            heartbeat=t0,
            priority=priority,
            sub=sub,
            round=round_num,
            frozen=frozen,
            reserved_box=reserved_box,
        )

    def test_e1_exclusive_with_backfill(self) -> None:
        now = self._at(10, 0)
        boxes = {"worker-01": self._make_box("worker-01", cls="worker", slots=2)}
        running = [
            self._make_job("s1", "A", "worker-01", self._at(9, 40), 40),
            self._make_job("s2", "B", "worker-01", self._at(9, 50), 60),
        ]
        target = Target(boxes=["worker-01"])
        waiting = [
            self._make_req(
                "x1", 1, "C", target, 30, kind="exclusive", round_num=0
            ),
            self._make_req("s3", 2, "A", target, 15, kind="shared", round_num=1),
            self._make_req("s4", 3, "B", target, 60, kind="shared", round_num=1),
        ]

        res = plan(now, boxes, running, waiting, self.qconf)

        self.assertEqual(res.order, ["x1", "s3", "s4"])
        self.assertEqual(res.entries["x1"].box, "worker-01")
        self.assertEqual(res.entries["x1"].eta, self._at(10, 50))
        self.assertEqual(res.entries["x1"].eta_end, self._at(11, 20))
        self.assertEqual(res.entries["x1"].position, 1)
        self.assertEqual(res.entries["x1"].position_on_box, 1)

        self.assertEqual(res.entries["s3"].box, "worker-01")
        self.assertEqual(res.entries["s3"].eta, self._at(10, 20))
        self.assertEqual(res.entries["s3"].eta_end, self._at(10, 35))
        self.assertEqual(res.entries["s3"].position, 2)
        self.assertEqual(res.entries["s3"].position_on_box, 2)

        self.assertEqual(res.entries["s4"].box, "worker-01")
        self.assertEqual(res.entries["s4"].eta, self._at(11, 20))
        self.assertEqual(res.entries["s4"].eta_end, self._at(12, 20))
        self.assertEqual(res.entries["s4"].position, 3)
        self.assertEqual(res.entries["s4"].position_on_box, 3)

        self.assertFalse(starts_now(res, "x1", now))
        self.assertFalse(starts_now(res, "s3", now))
        self.assertFalse(starts_now(res, "s4", now))

    def test_e2_two_exclusive_requests(self) -> None:
        now = self._at(10, 0)
        boxes = {"worker-01": self._make_box("worker-01", cls="worker", slots=2)}
        running = [
            self._make_job("s1", "A", "worker-01", self._at(10, 0), 40),
            self._make_job("s2", "B", "worker-01", self._at(9, 50), 80),
        ]
        target = Target(boxes=["worker-01"])
        waiting = [
            self._make_req("x1", 1, "C", target, 30, kind="exclusive"),
            self._make_req("x2", 2, "D", target, 90, kind="exclusive"),
        ]

        res = plan(now, boxes, running, waiting, self.qconf)

        self.assertEqual(res.order, ["x1", "x2"])
        self.assertEqual(res.entries["x1"].eta, self._at(11, 10))
        self.assertEqual(res.entries["x1"].eta_end, self._at(11, 40))
        self.assertEqual(res.entries["x1"].position, 1)
        self.assertEqual(res.entries["x1"].position_on_box, 1)

        self.assertEqual(res.entries["x2"].eta, self._at(11, 40))
        self.assertEqual(res.entries["x2"].eta_end, self._at(13, 10))
        self.assertEqual(res.entries["x2"].position, 2)
        self.assertEqual(res.entries["x2"].position_on_box, 2)

    def test_e3_overrun_steps(self) -> None:
        boxes = {"worker-01": self._make_box("worker-01", cls="worker", slots=2)}
        s2 = self._make_job("s2", "B", "worker-01", self._at(9, 50), 60)
        target = Target(boxes=["worker-01"])
        waiting = [
            self._make_req("x1", 1, "C", target, 30, kind="exclusive"),
            self._make_req("s4", 2, "B", target, 60, kind="shared", round_num=1),
        ]

        cases = [
            (self._at(10, 50), self._at(10, 56), self._at(11, 26)),
            (self._at(10, 56), self._at(11, 2), self._at(11, 32)),
            (self._at(11, 2), self._at(11, 6, 35), self._at(11, 36, 35)),
        ]
        for now, x1_eta, s4_eta in cases:
            with self.subTest(now=now):
                res = plan(now, boxes, [s2], waiting, self.qconf)
                self.assertEqual(res.entries["x1"].eta, x1_eta)
                self.assertEqual(res.entries["x1"].eta_end, x1_eta + 30 * 60)
                self.assertEqual(res.entries["s4"].eta, s4_eta)
                self.assertEqual(res.entries["s4"].eta_end, s4_eta + 60 * 60)

    def test_e4_hold_off_and_shared_again(self) -> None:
        target = Target(boxes=["worker-01"])
        x1 = self._make_req("x1", 1, "C", target, 30, kind="exclusive")

        # Hold until 11:30 with active job that ends at 10:50: ETA is 11:30.
        box_hold = self._make_box(
            "worker-01", cls="worker", mode="hold", mode_until=self._at(11, 30)
        )
        short_job = self._make_job("s1", "A", "worker-01", self._at(10, 0), 50)
        res1 = plan(
            self._at(10, 30), {"worker-01": box_hold}, [short_job], [x1], self.qconf
        )
        self.assertEqual(res1.entries["x1"].box, "worker-01")
        self.assertEqual(res1.entries["x1"].eta, self._at(11, 30))
        self.assertEqual(res1.entries["x1"].position, 1)
        self.assertIsNone(res1.entries["x1"].reason)

        # Hold until 11:30 with active job that ends at 11:45: ETA is 11:45.
        long_job = self._make_job("s2", "A", "worker-01", self._at(10, 15), 90)
        res2 = plan(
            self._at(10, 30), {"worker-01": box_hold}, [long_job], [x1], self.qconf
        )
        self.assertEqual(res2.entries["x1"].box, "worker-01")
        self.assertEqual(res2.entries["x1"].eta, self._at(11, 45))

        # Off with no time: ETA is None and a reason names the box.
        box_off = self._make_box("worker-01", cls="worker", mode="off")
        res3 = plan(self._at(10, 45), {"worker-01": box_off}, [], [x1], self.qconf)
        self.assertIsNone(res3.entries["x1"].box)
        self.assertIsNone(res3.entries["x1"].eta)
        self.assertEqual(res3.entries["x1"].reason, "worker-01 is off")
        self.assertEqual(res3.entries["x1"].position, 1)
        self.assertEqual(res3.entries["x1"].position_on_box, 0)

        # Shared again: X1 keeps position 1 and starts now.
        box_shared = self._make_box("worker-01", cls="worker", mode="shared")
        now_back = self._at(11, 10)
        res4 = plan(now_back, {"worker-01": box_shared}, [], [x1], self.qconf)
        self.assertEqual(res4.entries["x1"].box, "worker-01")
        self.assertEqual(res4.entries["x1"].eta, now_back)
        self.assertEqual(res4.entries["x1"].position, 1)
        self.assertEqual(res4.entries["x1"].position_on_box, 1)
        self.assertTrue(starts_now(res4, "x1", now_back))

    def test_e6_placement_across_boxes(self) -> None:
        now = self._at(10, 0)
        boxes = self._three_boxes()
        running = [self._make_job("s1", "A", "worker-01", self._at(10, 0), 40)]
        waiting = [
            self._make_req(
                "T", 1, "C", Target(boxes=["worker-01"]), 30, kind="exclusive"
            ),
            self._make_req(
                "F1", 2, "A", Target(cls="worker"), 90, kind="exclusive"
            ),
            self._make_req("F2", 3, "B", Target(cls="worker"), 45, kind="shared"),
            self._make_req(
                "M1",
                4,
                "B",
                Target(boxes=["macos-01"]),
                20,
                kind="shared",
                round_num=1,
            ),
        ]

        res = plan(now, boxes, running, waiting, self.qconf)

        self.assertEqual(res.order, ["T", "F1", "F2", "M1"])
        self.assertEqual(res.entries["T"].box, "worker-01")
        self.assertEqual(res.entries["T"].eta, self._at(10, 40))
        self.assertEqual(res.entries["T"].eta_end, self._at(11, 10))
        self.assertEqual(res.entries["T"].position_on_box, 1)
        self.assertFalse(starts_now(res, "T", now))

        self.assertEqual(res.entries["F1"].box, "worker-02")
        self.assertEqual(res.entries["F1"].eta, now)
        self.assertEqual(res.entries["F1"].eta_end, self._at(11, 30))
        self.assertEqual(res.entries["F1"].position_on_box, 1)
        self.assertTrue(starts_now(res, "F1", now))

        self.assertEqual(res.entries["F2"].box, "worker-01")
        self.assertEqual(res.entries["F2"].eta, self._at(11, 10))
        self.assertEqual(res.entries["F2"].eta_end, self._at(11, 55))
        self.assertEqual(res.entries["F2"].position_on_box, 2)
        self.assertFalse(starts_now(res, "F2", now))

        self.assertEqual(res.entries["M1"].box, "macos-01")
        self.assertEqual(res.entries["M1"].eta, now)
        self.assertEqual(res.entries["M1"].eta_end, self._at(10, 20))
        self.assertEqual(res.entries["M1"].position_on_box, 1)
        self.assertTrue(starts_now(res, "M1", now))

        # With F2 at est 30m (hard 40m), F2 fits on worker-01 now before T.
        waiting_short = [
            waiting[0],
            waiting[1],
            self._make_req("F2", 3, "B", Target(cls="worker"), 30, kind="shared"),
            waiting[3],
        ]
        res_short = plan(now, boxes, running, waiting_short, self.qconf)
        self.assertEqual(res_short.entries["F2"].box, "worker-01")
        self.assertEqual(res_short.entries["F2"].eta, now)
        self.assertEqual(res_short.entries["F2"].eta_end, self._at(10, 30))
        self.assertTrue(starts_now(res_short, "F2", now))

    def test_e7_probable_box_changes_when_f1_ends_early(self) -> None:
        now = self._at(10, 20)
        boxes = self._three_boxes()
        # S1 stays active on worker-01 until 10:40; F1 left worker-02.
        running = [self._make_job("s1", "A", "worker-01", self._at(10, 0), 40)]
        waiting = [
            self._make_req(
                "T", 1, "C", Target(boxes=["worker-01"]), 30, kind="exclusive"
            ),
            self._make_req("F2", 2, "B", Target(cls="worker"), 45, kind="shared"),
        ]

        res = plan(now, boxes, running, waiting, self.qconf)

        self.assertEqual(res.entries["T"].box, "worker-01")
        self.assertEqual(res.entries["T"].eta, self._at(10, 40))
        self.assertEqual(res.entries["F2"].box, "worker-02")
        self.assertEqual(res.entries["F2"].eta, now)
        self.assertTrue(starts_now(res, "F2", now))

    def test_e8_box_off_reroutes_class_and_blocks_pinned(self) -> None:
        now = self._at(10, 0)
        boxes = self._three_boxes()
        boxes["worker-02"].mode = "off"
        waiting = [
            self._make_req("r_cls", 1, "A", Target(cls="worker"), 30),
            self._make_req("r_pin", 2, "B", Target(boxes=["worker-02"]), 30),
            self._make_req("r_mac", 3, "C", Target(boxes=["macos-01"]), 20),
        ]

        res = plan(now, boxes, [], waiting, self.qconf)

        self.assertEqual(res.entries["r_cls"].box, "worker-01")
        self.assertEqual(res.entries["r_cls"].eta, now)
        self.assertIsNone(res.entries["r_pin"].box)
        self.assertIsNone(res.entries["r_pin"].eta)
        self.assertEqual(res.entries["r_pin"].reason, "worker-02 is off")
        self.assertEqual(res.entries["r_mac"].box, "macos-01")
        self.assertEqual(res.entries["r_mac"].eta, now)

    def test_e9_class_hold_keeps_mac_free(self) -> None:
        now = self._at(10, 0)
        until = self._at(13, 0)
        boxes = self._three_boxes()
        boxes["worker-01"].mode = "hold"
        boxes["worker-01"].mode_until = until
        boxes["worker-02"].mode = "hold"
        boxes["worker-02"].mode_until = until

        waiting = [
            self._make_req("r1", 1, "A", Target(cls="worker"), 30),
            self._make_req("r2", 2, "B", Target(boxes=["worker-01"]), 30),
            self._make_req("r3", 3, "C", Target(boxes=["macos-01"]), 20),
        ]

        res = plan(now, boxes, [], waiting, self.qconf)

        self.assertGreaterEqual(res.entries["r1"].eta, until)
        self.assertGreaterEqual(res.entries["r2"].eta, until)
        self.assertEqual(res.entries["r3"].box, "macos-01")
        self.assertEqual(res.entries["r3"].eta, now)
        self.assertTrue(starts_now(res, "r3", now))

    def test_e10_agent_limit_and_limit_free(self) -> None:
        now = self._at(10, 0)
        boxes = self._three_boxes()
        boxes["worker-01"].slots = 3
        running = [
            self._make_job("a1", "A", "worker-01", self._at(9, 40), 40),
            self._make_job("a2", "A", "worker-01", self._at(9, 50), 50),
        ]
        waiting = [
            self._make_req("a3", 1, "A", Target(boxes=["worker-01"]), 30, kind="shared"),
            self._make_req("b1", 2, "B", Target(cls="worker"), 30, kind="shared"),
        ]

        res = plan(now, boxes, running, waiting, self.qconf)

        self.assertIsNone(res.entries["a3"].box)
        self.assertEqual(res.entries["a3"].eta, self._at(10, 20))
        self.assertTrue(res.entries["a3"].approximate)
        self.assertEqual(
            res.entries["a3"].reason, "agent limit: 2 slots in use"
        )
        self.assertFalse(starts_now(res, "a3", now))

        self.assertEqual(res.entries["b1"].box, "worker-01")
        self.assertEqual(res.entries["b1"].eta, now)
        self.assertTrue(starts_now(res, "b1", now))

        # With limit_free=True, A3 gets the free slot on worker-01 now.
        waiting_free = [
            self._make_req(
                "a3",
                1,
                "A",
                Target(boxes=["worker-01"]),
                30,
                kind="shared",
                limit_free=True,
            ),
            waiting[1],
        ]
        res_free = plan(now, boxes, running, waiting_free, self.qconf)
        self.assertEqual(res_free.entries["a3"].box, "worker-01")
        self.assertEqual(res_free.entries["a3"].eta, now)
        self.assertFalse(res_free.entries["a3"].approximate)
        self.assertTrue(starts_now(res_free, "a3", now))

    def test_agent_limit_counts_same_pass_now_starts(self) -> None:
        now = self._at(10, 0)
        boxes = self._three_boxes()
        boxes["worker-01"].slots = 4
        waiting = [
            self._make_req("a1", 1, "A", Target(boxes=["worker-01"]), 30, round_num=0),
            self._make_req("a2", 2, "A", Target(boxes=["worker-01"]), 30, round_num=1),
            self._make_req("a3", 3, "A", Target(boxes=["worker-01"]), 30, round_num=2),
        ]

        res = plan(now, boxes, [], waiting, self.qconf)

        self.assertTrue(starts_now(res, "a1", now))
        self.assertTrue(starts_now(res, "a2", now))
        self.assertIsNone(res.entries["a3"].box)
        self.assertEqual(res.entries["a3"].eta, self._at(10, 30))
        self.assertTrue(res.entries["a3"].approximate)
        self.assertEqual(
            res.entries["a3"].reason, "agent limit: 2 slots in use"
        )

    def test_sticky_box_stays_when_earlier_but_moves_when_now(self) -> None:
        now = self._at(10, 0)
        boxes = self._three_boxes()
        req = self._make_req(
            "r1",
            1,
            "A",
            Target(cls="worker"),
            30,
            kind="exclusive",
            frozen=True,
            reserved_box="worker-01",
        )

        # worker-02 is free 5 min earlier (10:05 vs 10:10), not now: stay.
        running_wait = [
            self._make_job(
                "j1", "B", "worker-01", self._at(9, 50), 20, kind="exclusive", slots=2
            ),
            self._make_job(
                "j2", "C", "worker-02", self._at(9, 55), 10, kind="exclusive", slots=2
            ),
        ]
        res_stay = plan(now, boxes, running_wait, [req], self.qconf)
        self.assertEqual(res_stay.entries["r1"].box, "worker-01")
        self.assertEqual(res_stay.entries["r1"].eta, self._at(10, 10))
        self.assertNotIn("r1", res_stay.freeze)

        # worker-02 is free now: move to worker-02.
        running_free = [running_wait[0]]
        res_move = plan(now, boxes, running_free, [req], self.qconf)
        self.assertEqual(res_move.entries["r1"].box, "worker-02")
        self.assertEqual(res_move.entries["r1"].eta, now)
        self.assertTrue(starts_now(res_move, "r1", now))
        self.assertNotIn("r1", res_move.freeze)

    def test_sticky_box_released_when_reserved_box_closes(self) -> None:
        now = self._at(10, 0)
        boxes = self._three_boxes()
        boxes["worker-01"].mode = "off"
        req = self._make_req(
            "r1",
            1,
            "A",
            Target(cls="worker"),
            30,
            kind="exclusive",
            frozen=True,
            reserved_box="worker-01",
        )
        running = [
            self._make_job(
                "j2", "C", "worker-02", self._at(9, 55), 10, kind="exclusive", slots=2
            ),
        ]
        res = plan(now, boxes, running, [req], self.qconf)
        self.assertEqual(res.entries["r1"].box, "worker-02")
        self.assertEqual(res.entries["r1"].eta, self._at(10, 5))

    def test_backfill_does_not_freeze_before_earlier_unfrozen(self) -> None:
        now = self._at(10, 0)
        boxes = {"b": self._make_box("b", slots=2)}
        running = [
            self._make_job("j1", "J", "b", self._at(9, 5), 60),
            self._make_job("j2", "K", "b", self._at(10, 0), 40),
        ]
        r1 = self._make_req("r1", 1, "A", Target(boxes=["b"]), 30, kind="exclusive")
        r2 = self._make_req("r2", 2, "B", Target(boxes=["b"]), 25)
        res = plan(now, boxes, running, [r1, r2], self.qconf)
        self.assertEqual(res.entries["r1"].eta, self._at(10, 40))
        self.assertEqual(res.entries["r2"].eta, self._at(10, 5))
        self.assertNotIn("r1", res.freeze)
        self.assertNotIn("r2", res.freeze)

    def test_sticky_move_does_not_delay_non_frozen_reservation(self) -> None:
        now = self._at(10, 5)
        boxes = {
            "worker-01": self._make_box("worker-01", cls="worker", slots=2),
            "worker-02": self._make_box("worker-02", cls="worker", slots=2),
        }
        running = [
            self._make_job("s1", "A", "worker-01", self._at(9, 40), 40),
            self._make_job(
                "s2", "B", "worker-02", self._at(9, 42), 30, kind="exclusive", slots=2
            ),
        ]
        waiting = [
            self._make_req(
                "x1", 1, "C", Target(boxes=["worker-01"]), 30, kind="exclusive"
            ),
            self._make_req(
                "s3",
                2,
                "D",
                Target(cls="worker"),
                20,
                kind="shared",
                frozen=True,
                reserved_box="worker-02",
            ),
        ]

        res = plan(now, boxes, running, waiting, self.qconf)

        self.assertEqual(res.entries["x1"].box, "worker-01")
        self.assertEqual(res.entries["x1"].eta, self._at(10, 20))
        self.assertEqual(res.entries["s3"].box, "worker-02")
        self.assertEqual(res.entries["s3"].eta, self._at(10, 12))

    def test_mode_until_in_past(self) -> None:
        now = self._at(10, 0)
        boxes = {
            "worker-01": self._make_box(
                "worker-01",
                cls="worker",
                mode="hold",
                mode_until=self._at(9, 30),
            )
        }
        req = self._make_req("r1", 1, "A", Target(boxes=["worker-01"]), 30)

        res = plan(now, boxes, [], [req], self.qconf)

        self.assertIsNone(res.entries["r1"].box)
        self.assertIsNone(res.entries["r1"].eta)
        self.assertEqual(
            res.entries["r1"].reason, "worker-01: owner time passed (mode hold)"
        )

    def test_exclusive_only_box(self) -> None:
        now = self._at(10, 0)
        boxes = self._three_boxes()
        boxes["macos-01"].mode = "exclusive-only"

        # Shared request pinned to mac gets no box.
        r_mac = self._make_req("r_mac", 1, "A", Target(boxes=["macos-01"]), 20)
        res1 = plan(now, boxes, [], [r_mac], self.qconf)
        self.assertIsNone(res1.entries["r_mac"].box)
        self.assertIsNone(res1.entries["r_mac"].eta)
        self.assertEqual(
            res1.entries["r_mac"].reason, "macos-01 takes only exclusive jobs"
        )

        # A shared request with a second candidate goes to the other box.
        r_any = self._make_req(
            "r_any", 2, "B", Target(boxes=["macos-01", "worker-01"]), 20
        )
        res2 = plan(now, boxes, [], [r_any], self.qconf)
        self.assertEqual(res2.entries["r_any"].box, "worker-01")
        self.assertEqual(res2.entries["r_any"].eta, now)

        # Exclusive request on mac still starts on mac.
        r_excl = self._make_req(
            "r_excl", 3, "C", Target(boxes=["macos-01"]), 20, kind="exclusive"
        )
        res3 = plan(now, boxes, [], [r_excl], self.qconf)
        self.assertEqual(res3.entries["r_excl"].box, "macos-01")
        self.assertEqual(res3.entries["r_excl"].eta, now)

    def test_max_est_rejects_long_request(self) -> None:
        now = self._at(10, 0)
        boxes = {
            "worker-01": self._make_box(
                "worker-01", cls="worker", max_est_exclusive=3 * 3600
            )
        }
        req = self._make_req(
            "r1",
            1,
            "A",
            Target(boxes=["worker-01"]),
            4 * 60,
            kind="exclusive",
        )

        res = plan(now, boxes, [], [req], self.qconf)

        self.assertIsNone(res.entries["r1"].box)
        self.assertIsNone(res.entries["r1"].eta)
        self.assertEqual(
            res.entries["r1"].reason,
            "est 4h is above max_est_exclusive 3h on worker-01",
        )

    def test_settle_s_moves_start_after_last_job(self) -> None:
        now = self._at(10, 0)
        boxes = {"worker-01": self._make_box("worker-01", cls="worker", slots=2)}
        running = [
            self._make_job("s1", "A", "worker-01", self._at(9, 40), 40),
        ]
        target = Target(boxes=["worker-01"])
        waiting = [
            self._make_req(
                "x1",
                1,
                "B",
                target,
                30,
                kind="exclusive",
                settle_s=300,
            ),
            # Backfill job with hard_s 25m must not enter the 10:20-10:25 settle gap.
            self._make_req("s2", 2, "C", target, 15, kind="shared"),
            # Short backfill job with hard_s 20m ends at 10:20 and fits.
            self._make_req("s3", 3, "D", target, 10, kind="shared"),
        ]

        res = plan(now, boxes, running, waiting, self.qconf)

        self.assertEqual(res.entries["x1"].eta, self._at(10, 25))
        self.assertEqual(res.entries["x1"].eta_end, self._at(10, 55))
        self.assertEqual(res.entries["s2"].eta, self._at(10, 55))
        self.assertEqual(res.entries["s3"].eta, self._at(10, 0))

    def test_prefer_breaks_tie(self) -> None:
        now = self._at(10, 0)
        boxes = self._three_boxes()
        req = self._make_req(
            "r1",
            1,
            "A",
            Target(cls="worker"),
            30,
            prefer="worker-02",
        )

        res = plan(now, boxes, [], [req], self.qconf)

        self.assertEqual(res.entries["r1"].box, "worker-02")
        self.assertEqual(res.entries["r1"].eta, now)

    def test_freeze_window_boundary(self) -> None:
        now = self._at(10, 0)
        boxes = {"worker-01": self._make_box("worker-01", cls="worker", slots=2)}
        running = [
            self._make_job(
                "j1", "A", "worker-01", self._at(9, 45), 30, kind="exclusive", slots=2
            ),
        ]
        target = Target(boxes=["worker-01"])
        # r_in starts at 10:15 (within 15 min), r_out starts at 10:20 (20 min).
        waiting = [
            self._make_req("r_in", 1, "B", target, 5, kind="exclusive"),
            self._make_req("r_out", 2, "C", target, 10, kind="exclusive"),
        ]

        res = plan(now, boxes, running, waiting, self.qconf)

        self.assertEqual(res.entries["r_in"].eta, self._at(10, 15))
        self.assertEqual(res.entries["r_out"].eta, self._at(10, 20))
        self.assertEqual(res.freeze, {"r_in": "worker-01"})

        # An already frozen request does not appear in plan.freeze.
        waiting_frozen = [
            self._make_req(
                "r_in",
                1,
                "B",
                target,
                5,
                kind="exclusive",
                frozen=True,
                reserved_box="worker-01",
            ),
            waiting[1],
        ]
        res2 = plan(now, boxes, running, waiting_frozen, self.qconf)
        self.assertEqual(res2.freeze, {})

    def test_no_match_joined_reasons_and_immutability(self) -> None:
        now = self._at(10, 0)
        boxes = self._three_boxes()
        boxes["worker-01"].mode = "off"
        boxes["worker-02"].mode = "exclusive-only"
        running = [self._make_job("j1", "A", "macos-01", self._at(9, 50), 30)]
        waiting = [
            self._make_req("r_none", 1, "B", Target(tags=["missing-tag"]), 20),
            self._make_req("r_join", 2, "C", Target(cls="worker"), 20),
        ]

        boxes_snap = copy.deepcopy(boxes)
        running_snap = copy.deepcopy(running)
        waiting_snap = copy.deepcopy(waiting)
        qconf_snap = copy.deepcopy(self.qconf)

        res = plan(now, boxes, running, waiting, self.qconf)

        self.assertEqual(
            res.entries["r_none"].reason, "no box matches the target"
        )
        self.assertEqual(
            res.entries["r_join"].reason,
            "worker-01 is off; worker-02 takes only exclusive jobs",
        )
        self.assertFalse(starts_now(res, "missing-id", now))
        self.assertFalse(starts_now(res, "r_none", now))
        self.assertEqual(boxes, boxes_snap)
        self.assertEqual(running, running_snap)
        self.assertEqual(waiting, waiting_snap)
        self.assertEqual(self.qconf, qconf_snap)

    def test_drain_box_takes_no_new_request(self) -> None:
        now = self._at(10, 0)
        boxes = {
            "worker-01": self._make_box("worker-01", cls="worker", slots=2, mode="drain")
        }
        target = Target(boxes=["worker-01"])
        waiting = [
            self._make_req("s1", 1, "A", target, 20, kind="shared"),
            self._make_req("x1", 2, "B", target, 30, kind="exclusive"),
        ]

        res = plan(now, boxes, [], waiting, self.qconf)

        for rid in ("s1", "x1"):
            entry = res.entries[rid]
            self.assertIsNone(entry.box)
            self.assertIsNone(entry.eta)
            self.assertIsNotNone(entry.reason)
            assert entry.reason is not None
            self.assertIn("is draining", entry.reason)
            self.assertFalse(starts_now(res, rid, now))

    def test_drain_box_with_future_mode_until_stays_closed(self) -> None:
        now = self._at(10, 0)
        boxes = {
            "worker-01": self._make_box(
                "worker-01",
                cls="worker",
                slots=2,
                mode="drain",
                mode_until=self._at(11, 0),
            )
        }
        target = Target(boxes=["worker-01"])
        waiting = [
            self._make_req("s1", 1, "A", target, 20, kind="shared"),
            self._make_req("x1", 2, "B", target, 30, kind="exclusive"),
        ]

        res = plan(now, boxes, [], waiting, self.qconf)

        for rid in ("s1", "x1"):
            entry = res.entries[rid]
            self.assertIsNone(entry.box)
            self.assertIsNone(entry.eta)
            self.assertIsNotNone(entry.reason)
            assert entry.reason is not None
            self.assertIn("is draining", entry.reason)

    def test_class_request_skips_drain_box(self) -> None:
        now = self._at(10, 0)
        boxes = {
            "worker-01": self._make_box("worker-01", cls="worker", slots=2, mode="drain"),
            "worker-02": self._make_box("worker-02", cls="worker", slots=2, mode="shared"),
        }
        running = [
            self._make_job(
                "j1", "A", "worker-02", self._at(9, 40), 50, kind="exclusive", slots=2
            ),
        ]
        waiting = [
            self._make_req("r1", 1, "B", Target(cls="worker"), 20, kind="shared"),
        ]

        res = plan(now, boxes, running, waiting, self.qconf)

        self.assertEqual(res.entries["r1"].box, "worker-02")
        self.assertEqual(res.entries["r1"].eta, self._at(10, 30))
        self.assertFalse(starts_now(res, "r1", now))

    def test_reserved_box_in_drain_moves_to_other_box(self) -> None:
        now = self._at(10, 0)
        boxes = self._three_boxes()
        boxes["worker-01"].mode = "drain"
        req = self._make_req(
            "r1",
            1,
            "A",
            Target(cls="worker"),
            30,
            kind="exclusive",
            frozen=True,
            reserved_box="worker-01",
        )
        running = [
            self._make_job(
                "j2", "C", "worker-02", self._at(9, 55), 10, kind="exclusive", slots=2
            ),
        ]

        res = plan(now, boxes, running, [req], self.qconf)

        self.assertEqual(res.entries["r1"].box, "worker-02")
        self.assertEqual(res.entries["r1"].eta, self._at(10, 5))

    def test_running_job_on_drain_box_stays_in_timeline(self) -> None:
        now = self._at(10, 0)
        boxes = self._three_boxes()
        boxes["worker-01"].mode = "drain"
        running = [
            self._make_job(
                "j1", "A", "worker-01", self._at(9, 50), 40, kind="shared", slots=1
            ),
        ]
        running_snap = copy.deepcopy(running)
        waiting = [
            self._make_req("r_drain", 1, "B", Target(boxes=["worker-01"]), 20),
            self._make_req("r_other", 2, "C", Target(boxes=["worker-02"]), 20),
        ]

        res = plan(now, boxes, running, waiting, self.qconf)

        self.assertEqual(running, running_snap)
        self.assertEqual(res.entries["r_other"].box, "worker-02")
        self.assertEqual(res.entries["r_other"].eta, now)
        self.assertTrue(starts_now(res, "r_other", now))
        self.assertIsNone(res.entries["r_drain"].box)
        self.assertIsNone(res.entries["r_drain"].eta)
        self.assertFalse(starts_now(res, "r_drain", now))

    def _assert_box_capacity(
        self,
        now: float,
        boxes: dict[str, BoxConfig],
        running: list[RunningJob],
        waiting: list[Request],
        res: Plan,
    ) -> None:
        req_by_id = {req.id: req for req in waiting}
        timelines: dict[str, list[Interval]] = {name: [] for name in boxes}
        for job in running:
            end = max(planned_end(job, now, self.qconf), now + 60.0)
            timelines[job.box].append((float(job.start), end, job.slots))
        for req_id, entry in res.entries.items():
            if entry.box is None or entry.eta is None:
                continue
            req = req_by_id[req_id]
            box = boxes[entry.box]
            need = 1 if req.kind == "shared" else box.slots
            timelines[entry.box].append(
                (entry.eta, entry.eta + req.est_s, need)
            )

        for name, box in boxes.items():
            tl = timelines[name]
            if not tl:
                continue
            t_min = min(start for start, _end, _used in tl)
            t_max = max(end for _start, end, _used in tl)
            peak = max_used(tl, t_min, t_max)
            self.assertLessEqual(
                peak,
                box.slots,
                f"box {name} exceeded slots ({peak} > {box.slots}) at {now}",
            )

    def test_property_random_capacity_and_simulation(self) -> None:
        base_now = self._at(10, 0)
        for seed in range(200):
            rng = random.Random(1000 + seed)
            num_boxes = rng.randint(1, 3)
            boxes: dict[str, BoxConfig] = {}
            box_names: list[str] = []
            for idx in range(num_boxes):
                name = f"box-{idx + 1}"
                box_names.append(name)
                boxes[name] = self._make_box(
                    name,
                    cls="pool",
                    slots=rng.randint(1, 3),
                )

            # Build valid active jobs that respect box.slots at base_now.
            running: list[RunningJob] = []
            job_idx = 0
            for name in box_names:
                box = boxes[name]
                if rng.random() < 0.3:
                    continue
                if rng.random() < 0.25:
                    job_idx += 1
                    est_min = rng.randint(5, 45)
                    elapsed_min = rng.randint(0, est_min - 1)
                    running.append(
                        self._make_job(
                            f"run{job_idx}",
                            f"R{job_idx}",
                            name,
                            base_now - elapsed_min * 60,
                            est_min,
                            kind="exclusive",
                            slots=box.slots,
                        )
                    )
                else:
                    count = rng.randint(1, box.slots)
                    for _ in range(count):
                        job_idx += 1
                        est_min = rng.randint(5, 45)
                        elapsed_min = rng.randint(0, est_min - 1)
                        running.append(
                            self._make_job(
                                f"run{job_idx}",
                                f"R{job_idx}",
                                name,
                                base_now - elapsed_min * 60,
                                est_min,
                                kind="shared",
                                slots=1,
                            )
                        )

            num_waiting = rng.randint(1, 12)
            waiting: list[Request] = []
            for i in range(1, num_waiting + 1):
                kind = "exclusive" if rng.random() < 0.35 else "shared"
                est_min = rng.randint(2, 40)
                target_choice = rng.random()
                if target_choice < 0.45:
                    target = Target(boxes=[rng.choice(box_names)])
                elif target_choice < 0.85:
                    target = Target(cls="pool")
                else:
                    sample_n = rng.randint(1, num_boxes)
                    target = Target(boxes=sorted(rng.sample(box_names, sample_n)))
                prefer = rng.choice(box_names) if rng.random() < 0.25 else None
                waiting.append(
                    self._make_req(
                        f"q{i}",
                        i,
                        f"A{i}",
                        target,
                        est_min,
                        kind=kind,
                        prefer=prefer,
                        round_num=rng.randint(0, 2),
                    )
                )

            now = base_now
            first_eta: dict[str, float] = {}
            prev_eta: dict[str, float] = {}
            started_at: dict[str, float] = {}
            steps = 0

            while waiting:
                steps += 1
                self.assertLess(steps, 500, f"seed {seed} did not finish")
                res = plan(now, boxes, running, waiting, self.qconf)
                self._assert_box_capacity(now, boxes, running, waiting, res)

                for req in waiting:
                    entry = res.entries[req.id]
                    self.assertIsNotNone(entry.box, f"seed {seed} {req.id} no box")
                    self.assertIsNotNone(entry.eta, f"seed {seed} {req.id} no eta")
                    assert entry.eta is not None
                    if req.id not in first_eta:
                        first_eta[req.id] = entry.eta
                    if req.id in prev_eta:
                        self.assertLessEqual(
                            entry.eta,
                            prev_eta[req.id] + 1e-6,
                            f"seed {seed} {req.id} ETA moved later "
                            f"({prev_eta[req.id]} -> {entry.eta})",
                        )
                    prev_eta[req.id] = entry.eta

                next_waiting: list[Request] = []
                for req in waiting:
                    entry = res.entries[req.id]
                    if starts_now(res, req.id, now):
                        assert entry.box is not None
                        box = boxes[entry.box]
                        need = 1 if req.kind == "shared" else box.slots
                        started_at[req.id] = now
                        self.assertLessEqual(
                            now,
                            first_eta[req.id] + 1e-6,
                            f"seed {seed} {req.id} started after first ETA",
                        )
                        running.append(
                            RunningJob(
                                id=req.id,
                                agent=req.agent,
                                kind=req.kind,
                                label=req.label,
                                box=entry.box,
                                slots=need,
                                start=now,
                                est_s=req.est_s,
                                hard_s=req.hard_s,
                            )
                        )
                    else:
                        if req.id in res.freeze:
                            req.frozen = True
                            req.reserved_box = res.freeze[req.id]
                        next_waiting.append(req)

                waiting = next_waiting
                if not waiting:
                    break

                events: list[float] = []
                for job in running:
                    end = job.start + job.est_s
                    if end > now + 1e-6:
                        events.append(end)
                for req in waiting:
                    eta = res.entries[req.id].eta
                    if eta is not None and eta > now + 1e-6:
                        events.append(eta)

                self.assertTrue(events, f"seed {seed} has no next event")
                now = min(events)
                running = [
                    job for job in running if job.start + job.est_s > now + 1e-6
                ]

            self.assertEqual(len(started_at), num_waiting)


if __name__ == "__main__":
    unittest.main()
