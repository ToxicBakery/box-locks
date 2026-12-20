"""Unit and simulation tests for boxq.schedule.plan_latest and full_plan."""

from __future__ import annotations

import copy
from datetime import datetime
import os
import random
import time
import unittest

from boxq.config import BoxConfig, QueueConfig
from boxq.model import Request, RunningJob, Target
from boxq.schedule import (
    full_plan,
    plan,
    plan_latest,
    planned_end,
    starts_now,
)


class TestScheduleLatest(unittest.TestCase):
    """Tests for boxq.schedule.plan_latest and full_plan."""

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
            transport="local",
        )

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
        settle_s: int = 0,
        round_num: int = 0,
        submitted: float | None = None,
    ) -> Request:
        est_s = est_min * 60
        now_ts = self._at(10, 0) if submitted is None else submitted
        return Request(
            id=req_id,
            seq=seq,
            agent=agent,
            label=req_id,
            kind=kind,
            slots=(1 if kind == "shared" else 2) if slots is None else slots,
            est_s=est_s,
            hard_s=self.qconf.hard_s(est_s) if hard_s is None else hard_s,
            target=target,
            settle_s=settle_s,
            pid=1000 + seq,
            pid_start=5000 + seq,
            cwd="/tmp",
            cmd="true",
            submitted=now_ts,
            heartbeat=now_ts,
            round=round_num,
        )

    def test_e2_two_exclusive_requests(self) -> None:
        now = self._at(10, 0)
        boxes = {"worker-01": self._make_box("worker-01", cls="worker", slots=2)}
        running = [
            self._make_job("s1", "A", "worker-01", self._at(10, 0), 40, hard_s=50 * 60),
            self._make_job("s2", "B", "worker-01", self._at(9, 50), 80, hard_s=100 * 60),
        ]
        target = Target(boxes=["worker-01"])
        waiting = [
            self._make_req(
                "x1", 1, "C", target, 30, kind="exclusive", hard_s=40 * 60
            ),
            self._make_req("x2", 2, "D", target, 90, kind="exclusive"),
        ]

        main = plan(now, boxes, running, waiting, self.qconf)
        latest = plan_latest(now, boxes, running, waiting, self.qconf, main)

        self.assertEqual(latest["x1"], self._at(11, 31, 35))
        self.assertEqual(latest["x2"], self._at(12, 11, 35))

        full = full_plan(now, boxes, running, waiting, self.qconf)
        self.assertEqual(full.entries["x1"].eta, self._at(11, 10))
        self.assertEqual(full.entries["x2"].eta, self._at(11, 40))
        self.assertEqual(full.entries["x1"].eta_latest, self._at(11, 31, 35))
        self.assertEqual(full.entries["x2"].eta_latest, self._at(12, 11, 35))

    def test_review_counter_example(self) -> None:
        now = self._at(10, 0)
        boxes = {"worker-01": self._make_box("worker-01", cls="worker", slots=2)}
        running = [
            self._make_job("j1", "A", "worker-01", self._at(9, 20), 60, hard_s=75 * 60),
            self._make_job("j2", "B", "worker-01", self._at(9, 50), 60, hard_s=75 * 60),
        ]
        target = Target(boxes=["worker-01"])
        waiting = [
            self._make_req("r1", 1, "C", target, 44, kind="shared", hard_s=55 * 60),
            self._make_req("r2", 2, "D", target, 30, kind="exclusive", hard_s=40 * 60),
            self._make_req("r3", 3, "E", target, 15, kind="shared", hard_s=25 * 60),
        ]

        res = full_plan(now, boxes, running, waiting, self.qconf)
        r3_latest = res.entries["r3"].eta_latest

        self.assertIsNotNone(r3_latest)
        assert r3_latest is not None
        self.assertGreaterEqual(r3_latest, self._at(11, 55))
        self.assertEqual(res.entries["r1"].eta_latest, self._at(10, 36, 35))
        self.assertEqual(res.entries["r2"].eta_latest, self._at(11, 31, 35))
        self.assertEqual(r3_latest, self._at(12, 11, 35))

        # Check the real start of r3 when j1 ends at 10:20 and j2, r1, r2 run to hard_s.
        actual_end: dict[str, float] = {
            "j1": self._at(10, 20),
            "j2": self._at(11, 5),
        }
        req_run: dict[str, int] = {
            "r1": 55 * 60,
            "r2": 40 * 60,
            "r3": 25 * 60,
        }
        started = self._simulate(
            now, boxes, list(running), copy.deepcopy(waiting), actual_end, req_run
        )
        self.assertEqual(started["r3"], self._at(11, 55))
        self.assertLessEqual(started["r3"], r3_latest)

    def test_request_with_no_box_or_closed_box_gets_none(self) -> None:
        now = self._at(10, 0)
        boxes = {
            "b1": self._make_box("b1", slots=2, mode="shared"),
            "b2": self._make_box("b2", slots=2, mode="off"),
            "b3": self._make_box("b3", slots=2, mode="hold", mode_until=self._at(9, 30)),
        }
        running = [
            self._make_job("j1", "A", "b1", self._at(9, 50), 30),
            self._make_job("j2", "A", "b1", self._at(9, 55), 30),
        ]
        waiting = [
            self._make_req("r_none", 1, "B", Target(tags=["absent"]), 10),
            self._make_req("r_off", 2, "C", Target(boxes=["b2"]), 10),
            self._make_req("r_past", 3, "D", Target(boxes=["b3"]), 10),
            self._make_req("r_limit", 4, "A", Target(boxes=["b1"]), 10),
            self._make_req("r_ok", 5, "E", Target(boxes=["b1"]), 10),
        ]

        res = full_plan(now, boxes, running, waiting, self.qconf)

        self.assertIsNone(res.entries["r_none"].eta_latest)
        self.assertIsNone(res.entries["r_off"].eta_latest)
        self.assertIsNone(res.entries["r_past"].eta_latest)
        self.assertIsNone(res.entries["r_limit"].eta_latest)
        self.assertIsNotNone(res.entries["r_ok"].eta_latest)

        # If a box closes after main, plan_latest gives None for that box.
        closed_boxes = copy.deepcopy(boxes)
        closed_boxes["b1"].mode = "hold"
        closed_boxes["b1"].mode_until = None
        latest_closed = plan_latest(now, closed_boxes, running, waiting, self.qconf, res)
        self.assertIsNone(latest_closed["r_ok"])

    def test_latest_none_on_drain_box(self) -> None:
        now = self._at(10, 0)
        boxes = {
            "worker-01": self._make_box(
                "worker-01",
                cls="worker",
                slots=2,
                mode="drain",
                mode_until=self._at(11, 0),
            ),
            "worker-02": self._make_box("worker-02", cls="worker", slots=2, mode="shared"),
        }
        waiting = [
            self._make_req("r_cls", 1, "A", Target(cls="worker"), 20),
            self._make_req("r_pin", 2, "B", Target(boxes=["worker-01"]), 20),
        ]

        res = full_plan(now, boxes, [], waiting, self.qconf)

        self.assertEqual(res.entries["r_cls"].box, "worker-02")
        self.assertIsNotNone(res.entries["r_cls"].eta_latest)
        self.assertEqual(res.entries["r_cls"].eta_latest, now)
        self.assertIsNone(res.entries["r_pin"].box)
        self.assertIsNone(res.entries["r_pin"].eta_latest)

        # If the chosen box enters drain after main, plan_latest gives None.
        drained_boxes = copy.deepcopy(boxes)
        drained_boxes["worker-02"].mode = "drain"
        drained_boxes["worker-02"].mode_until = self._at(11, 0)
        latest_drained = plan_latest(
            now, drained_boxes, [], waiting, self.qconf, res
        )
        self.assertIsNone(latest_drained["r_cls"])
        self.assertIsNone(latest_drained["r_pin"])

    def test_hold_mode_until_and_overrun_floor(self) -> None:
        now = self._at(10, 0)
        boxes = {
            "b1": self._make_box(
                "b1", slots=2, mode="hold", mode_until=self._at(11, 0)
            ),
            "b2": self._make_box("b2", slots=2, mode="shared"),
        }
        # Job j_late passed its hard limit plus stop_margin before now.
        running = [
            self._make_job(
                "j_late", "A", "b2", self._at(8, 0), 40, kind="exclusive", slots=2
            ),
        ]
        waiting = [
            self._make_req("r_hold", 1, "B", Target(boxes=["b1"]), 20),
            self._make_req("r_floor", 2, "C", Target(boxes=["b2"]), 20),
        ]

        res = full_plan(now, boxes, running, waiting, self.qconf)

        self.assertEqual(res.entries["r_hold"].eta_latest, self._at(11, 0))
        self.assertEqual(res.entries["r_floor"].eta_latest, self._at(10, 1))

    def test_settle_s_and_no_backfill(self) -> None:
        now = self._at(10, 0)
        boxes = {"b1": self._make_box("b1", slots=2, mode="shared")}
        running = [
            self._make_job("s1", "A", "b1", self._at(9, 40), 40, hard_s=50 * 60),
        ]
        target = Target(boxes=["b1"])
        waiting = [
            self._make_req(
                "x1",
                1,
                "B",
                target,
                30,
                kind="exclusive",
                hard_s=40 * 60,
                settle_s=300,
            ),
            # s2 has a short hard limit, but plan_latest does not backfill before x1.
            self._make_req("s2", 2, "C", target, 10, kind="shared", hard_s=20 * 60),
        ]

        res = full_plan(now, boxes, running, waiting, self.qconf)

        # s1 latest_end is 10:31:35; x1 needs 5 min idle, so x1 starts at 10:36:35.
        self.assertEqual(res.entries["x1"].eta_latest, self._at(10, 36, 35))
        self.assertEqual(res.entries["s2"].eta_latest, self._at(11, 16, 35))

        # Two shared requests with settle_s keep eta_latest >= eta.
        waiting_shared = [
            self._make_req("q1", 1, "B", target, 10, kind="shared", settle_s=300),
            self._make_req("q2", 2, "C", target, 10, kind="shared", settle_s=300),
        ]
        res_shared = full_plan(now, boxes, running, waiting_shared, self.qconf)
        for rid in ("q1", "q2"):
            entry = res_shared.entries[rid]
            assert entry.eta is not None and entry.eta_latest is not None
            self.assertGreaterEqual(entry.eta_latest, entry.eta)

    def test_multi_box_independent_and_inputs_unchanged(self) -> None:
        now = self._at(10, 0)
        boxes = {
            "worker-01": self._make_box("worker-01", cls="worker", slots=2),
            "worker-02": self._make_box("worker-02", cls="worker", slots=2),
        }
        running = [
            self._make_job(
                "s1", "A", "worker-01", self._at(10, 0), 40, kind="exclusive", slots=2
            ),
        ]
        waiting = [
            self._make_req("q1", 1, "B", Target(boxes=["worker-01"]), 20),
            self._make_req("q2", 2, "C", Target(cls="worker"), 20),
            self._make_req("q3", 3, "D", Target(boxes=["worker-01"]), 20),
        ]

        main = plan(now, boxes, running, waiting, self.qconf)
        boxes_snap = copy.deepcopy(boxes)
        running_snap = copy.deepcopy(running)
        waiting_snap = copy.deepcopy(waiting)
        qconf_snap = copy.deepcopy(self.qconf)
        main_snap = copy.deepcopy(main)

        latest = plan_latest(now, boxes, running, waiting, self.qconf, main)

        # q2 runs on worker-02 at now and does not wait for q1 on worker-01.
        self.assertEqual(main.entries["q2"].box, "worker-02")
        self.assertEqual(latest["q2"], now)
        self.assertEqual(latest["q1"], self._at(10, 51, 35))
        self.assertEqual(latest["q3"], self._at(10, 51, 35))

        self.assertEqual(boxes, boxes_snap)
        self.assertEqual(running, running_snap)
        self.assertEqual(waiting, waiting_snap)
        self.assertEqual(self.qconf, qconf_snap)
        self.assertEqual(main, main_snap)

    def _simulate(
        self,
        base_now: float,
        boxes: dict[str, BoxConfig],
        running: list[RunningJob],
        waiting: list[Request],
        actual_end: dict[str, float],
        req_run_s: dict[str, int],
    ) -> dict[str, float]:
        now = base_now
        started: dict[str, float] = {}
        steps = 0

        while waiting:
            steps += 1
            self.assertLess(steps, 1000, "simulation did not finish")
            res = plan(now, boxes, running, waiting, self.qconf)
            next_waiting: list[Request] = []

            for req in waiting:
                entry = res.entries[req.id]
                if starts_now(res, req.id, now):
                    assert entry.box is not None
                    box = boxes[entry.box]
                    need = 1 if req.kind == "shared" else box.slots
                    started[req.id] = now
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
                    actual_end[req.id] = now + req_run_s[req.id]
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
                assert job.id is not None
                if actual_end[job.id] > now + 1e-6:
                    events.append(actual_end[job.id])
                pe = planned_end(job, now, self.qconf)
                if pe > now + 1e-6:
                    events.append(pe)
            for req in waiting:
                eta = res.entries[req.id].eta
                if eta is not None:
                    if eta > now + 1e-6:
                        events.append(eta)
                    freeze_at = eta - self.qconf.freeze_window
                    if not req.frozen and freeze_at > now + 1e-6:
                        events.append(freeze_at)

            self.assertTrue(events, "simulation has no next event")
            now = min(events)
            running = [
                job
                for job in running
                if job.id is not None and actual_end[job.id] > now + 1e-6
            ]

        return started

    def test_random_simulation_starts_by_eta_latest(self) -> None:
        base_now = self._at(10, 0)
        for seed in range(200):
            rng = random.Random(2000 + seed)
            slots = rng.choice([2, 3])
            boxes = {"b1": self._make_box("b1", slots=slots, mode="shared")}

            running: list[RunningJob] = []
            actual_end: dict[str, float] = {}
            job_idx = 0
            if rng.random() >= 0.2:
                if rng.random() < 0.25:
                    job_idx += 1
                    est_min = rng.randint(5, 60)
                    est_s = est_min * 60
                    hard_s = self.qconf.hard_s(est_s)
                    elapsed_s = rng.randint(0, hard_s - 60)
                    start = base_now - elapsed_s
                    run_s = rng.randint(max(60, elapsed_s + 1), hard_s)
                    job = self._make_job(
                        f"run{job_idx}",
                        f"R{job_idx}",
                        "b1",
                        start,
                        est_min,
                        kind="exclusive",
                        slots=slots,
                        hard_s=hard_s,
                    )
                    running.append(job)
                    actual_end[f"run{job_idx}"] = start + run_s
                else:
                    count = rng.randint(1, slots)
                    for _ in range(count):
                        job_idx += 1
                        est_min = rng.randint(5, 60)
                        est_s = est_min * 60
                        hard_s = self.qconf.hard_s(est_s)
                        elapsed_s = rng.randint(0, hard_s - 60)
                        start = base_now - elapsed_s
                        run_s = rng.randint(max(60, elapsed_s + 1), hard_s)
                        job = self._make_job(
                            f"run{job_idx}",
                            f"R{job_idx}",
                            "b1",
                            start,
                            est_min,
                            kind="shared",
                            slots=1,
                            hard_s=hard_s,
                        )
                        running.append(job)
                        actual_end[f"run{job_idx}"] = start + run_s

            num_waiting = rng.randint(1, 12)
            waiting: list[Request] = []
            req_run_s: dict[str, int] = {}
            target = Target(boxes=["b1"])
            for i in range(1, num_waiting + 1):
                kind = "exclusive" if rng.random() < 0.35 else "shared"
                est_min = rng.randint(2, 45)
                est_s = est_min * 60
                hard_s = self.qconf.hard_s(est_s)
                req_run_s[f"q{i}"] = rng.randint(60, hard_s)
                waiting.append(
                    self._make_req(
                        f"q{i}",
                        i,
                        f"A{i}",
                        target,
                        est_min,
                        kind=kind,
                        slots=1 if kind == "shared" else slots,
                        hard_s=hard_s,
                        round_num=rng.randint(0, 2),
                        submitted=base_now,
                    )
                )

            first = full_plan(base_now, boxes, running, waiting, self.qconf)
            started = self._simulate(
                base_now, boxes, running, waiting, actual_end, req_run_s
            )

            self.assertEqual(len(started), num_waiting)
            for rid, start_ts in started.items():
                latest_ts = first.entries[rid].eta_latest
                self.assertIsNotNone(latest_ts, f"seed {seed} {rid} has None eta_latest")
                assert latest_ts is not None
                self.assertLessEqual(
                    start_ts,
                    latest_ts + 1.0,
                    f"seed {seed} {rid} started at {start_ts - base_now:.1f}s "
                    f"after eta_latest {latest_ts - base_now:.1f}s",
                )


if __name__ == "__main__":
    unittest.main()
