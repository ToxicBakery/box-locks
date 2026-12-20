"""Unit tests for queue order and scheduler time helpers."""

from __future__ import annotations

from datetime import datetime
import os
import time
import unittest

from boxq.config import QueueConfig
from boxq.model import Request, RunningJob, Target
from boxq.schedule import (
    Interval,
    earliest_fit,
    latest_end,
    max_used,
    planned_end,
    poll_after,
    queue_order,
)


class TestScheduleParts(unittest.TestCase):
    """Tests for boxq.schedule order and time functions."""

    def setUp(self) -> None:
        self._old_tz = os.environ.get("TZ")
        os.environ["TZ"] = "America/Los_Angeles"
        time.tzset()

    def tearDown(self) -> None:
        if self._old_tz is None:
            os.environ.pop("TZ", None)
        else:
            os.environ["TZ"] = self._old_tz
        time.tzset()

    def _at(self, hour: int, minute: int, second: int = 0) -> float:
        return datetime(2026, 12, 14, hour, minute, second).timestamp()

    def _make_req(
        self,
        req_id: str,
        seq: int,
        agent: str,
        *,
        priority: int = 0,
        sub: int = 0,
        frozen: bool = False,
        round_num: int = 0,
    ) -> Request:
        t0 = self._at(10, 0)
        return Request(
            id=req_id,
            seq=seq,
            agent=agent,
            label=req_id,
            kind="shared",
            slots=1,
            est_s=1800,
            hard_s=2400,
            target=Target(boxes=["worker-01"]),
            pid=1000 + seq,
            pid_start=50000,
            cwd="/tmp",
            cmd="true",
            submitted=t0,
            heartbeat=t0,
            priority=priority,
            sub=sub,
            frozen=frozen,
            round=round_num,
        )

    def test_queue_order_e5_round_robin(self) -> None:
        a1 = self._make_req("a1", 1, "A", round_num=0)
        a2 = self._make_req("a2", 2, "A", round_num=1)
        a3 = self._make_req("a3", 3, "A", round_num=2)
        a4 = self._make_req("a4", 4, "A", round_num=3)
        b1 = self._make_req("b1", 5, "B", round_num=0)
        c1 = self._make_req("c1", 6, "C", round_num=0)

        original = [a1, a2, a3, a4, b1, c1]
        ordered = queue_order(original)

        self.assertEqual(
            [req.id for req in ordered],
            ["a1", "b1", "c1", "a2", "a3", "a4"],
        )
        # Check that queue_order does not change the input list.
        self.assertEqual(
            [req.id for req in original],
            ["a1", "a2", "a3", "a4", "b1", "c1"],
        )
        self.assertEqual(queue_order([]), [])

    def test_queue_order_priority_sub_frozen(self) -> None:
        r_prio_hi = self._make_req("p_hi", 10, "A", priority=5, round_num=3)
        r_prio_lo = self._make_req("p_lo", 1, "B", priority=-1, round_num=0)
        r_sub_neg = self._make_req("sub_neg", 9, "C", sub=-1, round_num=2)
        r_sub_pos = self._make_req(
            "sub_pos", 2, "D", sub=1, frozen=True, round_num=0
        )
        r_frozen = self._make_req(
            "frozen_r1", 8, "E", frozen=True, round_num=1
        )
        r_new = self._make_req("new_r0", 7, "F", frozen=False, round_num=0)
        r_tie_early = self._make_req("tie_3", 3, "G", round_num=0)
        r_tie_late = self._make_req("tie_4", 4, "H", round_num=0)

        items = [
            r_prio_lo,
            r_sub_pos,
            r_new,
            r_tie_late,
            r_frozen,
            r_sub_neg,
            r_prio_hi,
            r_tie_early,
        ]
        ordered = queue_order(items)

        self.assertEqual(
            [req.id for req in ordered],
            [
                "p_hi",
                "sub_neg",
                "frozen_r1",
                "tie_3",
                "tie_4",
                "new_r0",
                "sub_pos",
                "p_lo",
            ],
        )

    def test_max_used_and_earliest_fit_e1(self) -> None:
        t1000 = self._at(10, 0)
        t1020 = self._at(10, 20)
        t1045 = self._at(10, 45)
        t1050 = self._at(10, 50)
        t1051 = self._at(10, 51)
        t1120 = self._at(11, 20)
        t1150 = self._at(11, 50)

        s1: Interval = (t1000, t1020, 1)
        s2: Interval = (t1000, t1050, 1)
        x1: Interval = (t1050, t1120, 2)

        running_only = [s1, s2]
        e1_timeline = [s1, s2, x1]

        # Check max_used on half-open intervals and empty ranges.
        self.assertEqual(max_used([], t1000, t1050), 0)
        self.assertEqual(max_used(e1_timeline, t1000, t1020), 2)
        self.assertEqual(max_used(e1_timeline, t1020, t1045), 1)
        self.assertEqual(max_used(e1_timeline, t1020, t1050), 1)
        self.assertEqual(max_used(e1_timeline, t1020, t1051), 2)
        self.assertEqual(max_used(e1_timeline, t1050, t1120), 2)
        self.assertEqual(max_used(e1_timeline, t1120, t1150), 0)
        self.assertEqual(max_used(e1_timeline, t1000, t1000), 2)
        self.assertEqual(max_used(e1_timeline, t1020, t1020), 1)
        self.assertEqual(max_used(e1_timeline, t1050, t1020), 2)
        self.assertEqual(max_used(e1_timeline, t1120, t1120), 0)

        # Before X1 takes a reservation, need 2 for 30 min fits at 10:50.
        self.assertEqual(
            earliest_fit(running_only, t1000, 30 * 60, 2, 2),
            t1050,
        )

        # With X1 reserved on 10:50 to 11:20:
        # A 25-min hard job with need 1 fits at 10:20.
        self.assertEqual(
            earliest_fit(e1_timeline, t1000, 25 * 60, 1, 2),
            t1020,
        )
        # A 30-min job with need 1 touches 10:50 and still fits at 10:20.
        self.assertEqual(
            earliest_fit(e1_timeline, t1000, 30 * 60, 1, 2),
            t1020,
        )
        # A 30-min + 1 s job hits X1 and moves to 11:20.
        self.assertEqual(
            earliest_fit(e1_timeline, t1000, 30 * 60 + 1, 1, 2),
            t1120,
        )
        # A 75-min job with need 1 fits at 11:20.
        self.assertEqual(
            earliest_fit(e1_timeline, t1000, 75 * 60, 1, 2),
            t1120,
        )
        # Need 2 for 30 min fits after X1 at 11:20.
        self.assertEqual(
            earliest_fit(e1_timeline, t1000, 30 * 60, 2, 2),
            t1120,
        )
        # Need 3 on a 2-slot box returns None.
        self.assertIsNone(earliest_fit(e1_timeline, t1000, 30 * 60, 3, 2))
        self.assertIsNone(earliest_fit([], t1000, 60, 3, 2))
        self.assertEqual(earliest_fit([], t1000, 60, 1, 2), t1000)

    def test_planned_end_and_latest_end_e3(self) -> None:
        qconf = QueueConfig()
        s2 = RunningJob(
            id="q2",
            agent="B",
            kind="shared",
            label="s2",
            box="worker-01",
            slots=1,
            start=self._at(9, 50),
            est_s=60 * 60,
            hard_s=75 * 60,
        )

        self.assertEqual(latest_end(s2, qconf), self._at(11, 6, 35))
        self.assertEqual(
            planned_end(s2, self._at(10, 40), qconf),
            self._at(10, 50),
        )
        self.assertEqual(
            planned_end(s2, self._at(10, 49, 59), qconf),
            self._at(10, 50),
        )
        self.assertEqual(
            planned_end(s2, self._at(10, 50), qconf),
            self._at(10, 56),
        )
        self.assertEqual(
            planned_end(s2, self._at(10, 55, 59), qconf),
            self._at(10, 56),
        )
        self.assertEqual(
            planned_end(s2, self._at(10, 56), qconf),
            self._at(11, 2),
        )
        self.assertEqual(
            planned_end(s2, self._at(11, 2), qconf),
            self._at(11, 6, 35),
        )
        self.assertEqual(
            planned_end(s2, self._at(11, 30), qconf),
            self._at(11, 6, 35),
        )

    def test_planned_end_uses_overrun_min(self) -> None:
        qconf = QueueConfig()
        short_job = RunningJob(
            id="q3",
            agent="A",
            kind="shared",
            label="short",
            box="worker-01",
            slots=1,
            start=self._at(10, 0),
            est_s=10 * 60,
            hard_s=20 * 60,
        )
        # 10% of 600 s is 60 s, which is less than overrun_min (120 s).
        self.assertEqual(
            planned_end(short_job, self._at(10, 10), qconf),
            self._at(10, 12),
        )
        self.assertEqual(
            planned_end(short_job, self._at(10, 12), qconf),
            self._at(10, 14),
        )

    def test_poll_after(self) -> None:
        now = self._at(10, 0)
        self.assertEqual(poll_after(now + 2 * 3600, now), 900)
        self.assertEqual(poll_after(now + 20 * 60, now), 300)
        self.assertEqual(poll_after(now + 60, now), 30)
        self.assertEqual(poll_after(None, now), 600)
        self.assertEqual(poll_after(now + 2395, now), 598)
        self.assertEqual(poll_after(now + 120, now), 30)
        self.assertEqual(poll_after(now, now), 30)
        self.assertEqual(poll_after(now - 30, now), 30)
        self.assertEqual(poll_after(now + 3600, now), 900)


if __name__ == "__main__":
    unittest.main()
