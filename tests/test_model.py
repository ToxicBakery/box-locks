"""Unit tests for boxq.model."""

from __future__ import annotations

import json
import os
import time
import unittest

from boxq.clock import parse_iso
from boxq.model import (
    Plan,
    PlanEntry,
    QueueState,
    Request,
    RunningJob,
    Target,
    Tombstone,
)


class TestModel(unittest.TestCase):
    """Tests for boxq.model dataclasses and JSON conversion."""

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

    def _sample_state(self) -> QueueState:
        t_sub1 = parse_iso("2026-12-14T09:10:02-08:00")
        t_wait1 = parse_iso("2026-12-14T12:10:02-08:00")
        t_hb1 = parse_iso("2026-12-14T09:31:40-08:00")

        t_sub2 = parse_iso("2026-12-14T09:00:00-08:00")
        t_hb2 = parse_iso("2026-12-14T09:31:35-08:00")
        t_start2 = parse_iso("2026-12-14T09:00:05-08:00")

        t_tomb = parse_iso("2026-12-14T09:20:00-08:00")

        req_waiting = Request(
            id="q142",
            seq=142,
            agent="bench-7c1e",
            label="suite3",
            kind="exclusive",
            slots=2,
            est_s=5100,
            hard_s=6375,
            target=Target(boxes=None, cls="worker", tags=["gpu"]),
            prefer="worker-01",
            allow_io=False,
            limit_free=False,
            settle_s=300,
            pid=1021985,
            pid_start=88123456,
            cwd="/home/alice/projects/bench",
            cmd="timeout 85m bash ~/bench/suite3/run.sh",
            submitted=t_sub1,
            wait_until=t_wait1,
            heartbeat=t_hb1,
            priority=0,
            round=1,
            frozen=False,
            sub=0,
            reserved_box=None,
            state="waiting",
            box=None,
            started=None,
        )

        req_running = Request(
            id="q141",
            seq=141,
            agent="cc-abcd1234",
            label="plate",
            kind="shared",
            slots=1,
            est_s=2400,
            hard_s=3000,
            target=Target(boxes=["worker-01"]),
            prefer=None,
            allow_io=True,
            limit_free=True,
            settle_s=0,
            pid=1021000,
            pid_start=88120000,
            cwd="/tmp/work",
            cmd="make -j8",
            submitted=t_sub2,
            wait_until=None,
            heartbeat=t_hb2,
            priority=10,
            round=0,
            frozen=True,
            sub=-1,
            reserved_box="worker-01",
            state="running",
            box="worker-01",
            started=t_start2,
        )

        tombstone = Tombstone(
            id="q139",
            reason="cancelled by owner",
            at=t_tomb,
            code=77,
        )

        return QueueState(
            version=1,
            next_seq=143,
            reset_epoch=2,
            requests=[req_waiting, req_running],
            tombstones=[tombstone],
        )

    def test_queue_state_round_trip(self) -> None:
        state = self._sample_state()
        raw_text = json.dumps(state.to_json())
        loaded_dict = json.loads(raw_text)

        self.assertEqual(loaded_dict["version"], 1)
        self.assertEqual(loaded_dict["requests"][0]["target"]["class"], "worker")
        self.assertIsNone(loaded_dict["requests"][0]["reserved_box"])
        self.assertIsNone(loaded_dict["requests"][0]["started"])
        self.assertEqual(
            loaded_dict["requests"][0]["wait_until"],
            "2026-12-14T12:10:02-08:00",
        )
        self.assertIsNone(loaded_dict["requests"][1]["wait_until"])
        self.assertEqual(
            loaded_dict["requests"][1]["started"],
            "2026-12-14T09:00:05-08:00",
        )
        self.assertEqual(
            loaded_dict["tombstones"][0]["at"],
            "2026-12-14T09:20:00-08:00",
        )

        restored = QueueState.from_json(loaded_dict)
        self.assertEqual(restored, state)

    def test_unknown_keys_kept_at_each_level(self) -> None:
        state = self._sample_state()
        raw = state.to_json()
        raw["future_state_flag"] = True
        raw["requests"][0]["future_req_note"] = {"a": 1}
        raw["requests"][0]["target"]["future_target_key"] = "keep"
        raw["tombstones"][0]["future_tomb_key"] = 99

        restored = QueueState.from_json(json.loads(json.dumps(raw)))
        self.assertEqual(restored.extra, {"future_state_flag": True})
        self.assertEqual(restored.requests[0].extra, {"future_req_note": {"a": 1}})
        self.assertEqual(
            restored.requests[0].target.extra, {"future_target_key": "keep"}
        )
        self.assertEqual(restored.tombstones[0].extra, {"future_tomb_key": 99})

        again = json.loads(json.dumps(restored.to_json()))
        self.assertEqual(again["future_state_flag"], True)
        self.assertEqual(again["requests"][0]["future_req_note"], {"a": 1})
        self.assertEqual(again["requests"][0]["target"]["future_target_key"], "keep")
        self.assertEqual(again["tombstones"][0]["future_tomb_key"], 99)

    def test_version_refused(self) -> None:
        raw = self._sample_state().to_json()
        for bad_version in (2, 0, "1", True, None):
            with self.subTest(version=bad_version):
                bad = dict(raw)
                bad["version"] = bad_version
                with self.assertRaises(ValueError):
                    QueueState.from_json(bad)

    def test_missing_keys_and_bad_types_refused(self) -> None:
        raw = self._sample_state().to_json()

        for key in ("version", "next_seq", "reset_epoch", "requests", "tombstones"):
            with self.subTest(missing_state_key=key):
                bad = dict(raw)
                del bad[key]
                with self.assertRaises(ValueError):
                    QueueState.from_json(bad)

        for key in (
            "id",
            "seq",
            "agent",
            "label",
            "kind",
            "slots",
            "est_s",
            "hard_s",
            "target",
            "pid",
            "pid_start",
            "cwd",
            "cmd",
            "submitted",
            "heartbeat",
        ):
            with self.subTest(missing_req_key=key):
                bad = json.loads(json.dumps(raw))
                del bad["requests"][0][key]
                with self.assertRaises(ValueError):
                    QueueState.from_json(bad)

        for key in ("id", "reason", "at"):
            with self.subTest(missing_tomb_key=key):
                bad = json.loads(json.dumps(raw))
                del bad["tombstones"][0][key]
                with self.assertRaises(ValueError):
                    QueueState.from_json(bad)

        bad_type_cases = [
            ("next_seq", True),
            ("requests", {}),
            ("tombstones", "none"),
        ]
        for key, value in bad_type_cases:
            with self.subTest(bad_state_field=key):
                bad = json.loads(json.dumps(raw))
                bad[key] = value
                with self.assertRaises(ValueError):
                    QueueState.from_json(bad)

        bad_req = json.loads(json.dumps(raw))
        bad_req["requests"][0]["kind"] = "light"
        with self.assertRaises(ValueError):
            QueueState.from_json(bad_req)

        bad_target = json.loads(json.dumps(raw))
        bad_target["requests"][0]["target"]["boxes"] = "worker-01"
        with self.assertRaises(ValueError):
            QueueState.from_json(bad_target)

    def test_target_pinned_and_text(self) -> None:
        cases = [
            (Target(boxes=["worker-01"]), True, "worker-01"),
            (Target(cls="worker"), False, "@worker"),
            (Target(cls="worker", tags=["gpu"]), False, "@worker +gpu"),
            (Target(boxes=["a", "b"]), False, "any(a,b)"),
            (Target(tags=["gpu"]), False, "+gpu"),
            (Target(tags=["a", "b"]), False, "+a +b"),
            (Target(boxes=["worker-01"], cls="worker"), False, "worker-01 @worker"),
            (Target(boxes=[]), False, ""),
        ]
        for target, expected_pinned, expected_text in cases:
            with self.subTest(target=target):
                self.assertEqual(target.pinned(), expected_pinned)
                self.assertEqual(target.text(), expected_text)

    def test_queue_state_methods(self) -> None:
        state = self._sample_state()

        self.assertIsNotNone(state.find("q142"))
        self.assertIsNone(state.find("q999"))
        self.assertEqual([r.id for r in state.waiting()], ["q142"])
        self.assertEqual([r.id for r in state.running()], ["q141"])

        self.assertEqual(state.new_id(), ("q143", 143))
        self.assertEqual(state.new_id(), ("q144", 144))
        self.assertEqual(state.next_seq, 145)

    def test_scheduler_dataclasses_round_trip(self) -> None:
        t0 = parse_iso("2026-12-14T10:00:00-08:00")
        t1 = parse_iso("2026-12-14T10:40:00-08:00")
        t2 = parse_iso("2026-12-14T11:10:00-08:00")

        job = RunningJob(
            id="q158",
            agent="A",
            kind="shared",
            label="plate",
            box="worker-01",
            slots=1,
            start=t0,
            est_s=2400,
            hard_s=3000,
            allow_io=False,
            foreign=False,
            approximate=False,
        )
        self.assertEqual(
            RunningJob.from_json(json.loads(json.dumps(job.to_json()))),
            job,
        )

        entry = PlanEntry(
            id="q160",
            box="worker-01",
            eta=t1,
            eta_end=t2,
            eta_latest=None,
            position=1,
            position_on_box=1,
            reason=None,
            approximate=False,
        )
        plan = Plan(
            entries={"q160": entry},
            order=["q160"],
            freeze={"q160": "worker-01"},
        )
        restored_plan = Plan.from_json(json.loads(json.dumps(plan.to_json())))
        self.assertEqual(restored_plan, plan)


if __name__ == "__main__":
    unittest.main()
