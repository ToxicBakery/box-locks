"""Unit tests for boxq.views snapshot capture, JSON output, and text views."""

from __future__ import annotations

from datetime import datetime
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest

from boxq import liveness, schedule
from boxq.clock import FakeClock, iso
from boxq.config import BoxConfig, QueueConfig
from boxq.model import PlanEntry, QueueState, Request, RunningJob, Target
from boxq.store import QueueStore
from boxq.views import (
    SlotView,
    Snapshot,
    entry_json,
    queue_json,
    queue_text,
    status_text,
    take_snapshot,
)


def _hold_locks_code() -> str:
    """Return a short Python snippet that holds flock on paths until stdin EOF."""
    return (
        "import fcntl, os, sys\n"
        "fds = []\n"
        "for path in sys.argv[1:]:\n"
        "    os.makedirs(os.path.dirname(path), exist_ok=True)\n"
        "    fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o664)\n"
        "    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)\n"
        "    fds.append(fd)\n"
        "sys.stdout.write('READY\\n')\n"
        "sys.stdout.flush()\n"
        "sys.stdin.read()\n"
    )


class TestViews(unittest.TestCase):
    """Tests for boxq.views."""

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
        mode_note: str = "",
        perf_epoch: str = "",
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
            mode_note=mode_note,
            perf_epoch=perf_epoch,
            transport="local",
        )

    def _make_req(
        self,
        req_id: str,
        seq: int,
        agent: str,
        target: Target,
        est_s: int,
        *,
        kind: str = "shared",
        label: str = "",
        slots: int | None = None,
        hard_s: int | None = None,
        round_num: int = 0,
        submitted: float | None = None,
        wait_until: float | None = None,
        state: str = "waiting",
        box: str | None = None,
        started: float | None = None,
        pid: int | None = None,
        pid_start: int = 5000,
        heartbeat: float | None = None,
    ) -> Request:
        sub_ts = self._at(9, 58) if submitted is None else submitted
        hb_ts = time.time() if heartbeat is None else heartbeat
        return Request(
            id=req_id,
            seq=seq,
            agent=agent,
            label=label,
            kind=kind,
            slots=(1 if kind == "shared" else 2) if slots is None else slots,
            est_s=est_s,
            hard_s=self.qconf.hard_s(est_s) if hard_s is None else hard_s,
            target=target,
            pid=(1000 + seq) if pid is None else pid,
            pid_start=pid_start,
            cwd="/tmp",
            cmd="true",
            submitted=sub_ts,
            wait_until=wait_until,
            heartbeat=hb_ts,
            round=round_num,
            state=state,
            box=box,
            started=started,
        )

    def _build_e6_snapshot(self, now: float) -> Snapshot:
        """Build the E6 (D3.7) snapshot by hand at now."""
        boxes = {
            "worker-01": self._make_box(
                "worker-01",
                cls="worker",
                tags=["gpu"],
                slots=2,
                perf_epoch="2026-12-13b",
            ),
            "worker-02": self._make_box(
                "worker-02",
                cls="worker",
                tags=["cpu"],
                slots=2,
                perf_epoch="2026-12-13b",
            ),
            "macos-01": self._make_box(
                "macos-01",
                cls="macos",
                tags=[],
                slots=2,
                perf_epoch="",
            ),
        }
        start_ts = self._at(10, 0)
        s1 = RunningJob(
            id="q158",
            agent="A",
            kind="shared",
            label="plate",
            box="worker-01",
            slots=1,
            start=start_ts,
            est_s=2400,
            hard_s=self.qconf.hard_s(2400),
        )
        f1 = RunningJob(
            id="q161",
            agent="A",
            kind="exclusive",
            label="suite3",
            box="worker-02",
            slots=2,
            start=start_ts,
            est_s=5400,
            hard_s=self.qconf.hard_s(5400),
        )
        m1 = RunningJob(
            id="q163",
            agent="B",
            kind="shared",
            label="mac-build",
            box="macos-01",
            slots=1,
            start=start_ts,
            est_s=1200,
            hard_s=self.qconf.hard_s(1200),
        )
        running = [s1, f1, m1]

        req_t = self._make_req(
            "q160",
            160,
            "C",
            Target(boxes=["worker-01"]),
            1800,
            kind="exclusive",
            label="thermal-printed-v1",
            round_num=0,
            submitted=self._at(9, 58),
            wait_until=self._at(12, 58),
        )
        req_f2 = self._make_req(
            "q162",
            162,
            "B",
            Target(cls="worker"),
            2700,
            kind="shared",
            label="sim",
            round_num=1,
            submitted=self._at(9, 59),
            wait_until=self._at(12, 59),
        )
        waiting = [req_t, req_f2]

        state = QueueState(next_seq=164, requests=list(waiting))
        plan = schedule.full_plan(now, boxes, running, waiting, self.qconf)
        slots = {
            "worker-01": [
                SlotView(n=1, busy=True, info={"id": "q158"}),
                SlotView(n=2, busy=False, info={}),
            ],
            "worker-02": [
                SlotView(n=1, busy=True, info={"id": "q161"}),
                SlotView(n=2, busy=True, info={"id": "q161"}),
            ],
            "macos-01": [
                SlotView(n=1, busy=True, info={"id": "q163"}),
                SlotView(n=2, busy=False, info={}),
            ],
        }
        light = {"worker-01": 0, "worker-02": 0, "macos-01": 0}
        return Snapshot(
            now=now,
            boxes=boxes,
            qconf=self.qconf,
            state=state,
            running=running,
            plan=plan,
            slots=slots,
            light=light,
        )

    def test_e6_golden_status_and_queue_text(self) -> None:
        snap = self._build_e6_snapshot(self._at(10, 0))

        expected_status = "\n".join(
            [
                "worker-01: mode=shared slots=2 class=worker tags=gpu epoch=2026-12-13b",
                "  slot 1: q158 agent=A shared label='plate' since 10:00 est 40m (ends 10:40)",
                "  slot 2: free",
                "  queue: 1) q160 C exclusive 30m (pinned)  ETA 10:40",
                "         2) q162 B shared 45m (@worker)    ETA 11:10",
                "worker-02: mode=shared slots=2 class=worker tags=cpu epoch=2026-12-13b",
                "  slots 1-2: q161 agent=A exclusive label='suite3' since 10:00 est 1h30m (ends 11:30)",
                "  queue: (empty)",
                "macos-01: mode=shared slots=2 class=macos",
                "  slot 1: q163 agent=B shared label='mac-build' since 10:00 est 20m (ends 10:20)",
                "  slot 2: free",
                "  queue: (empty)",
            ]
        )
        self.assertEqual(status_text(snap), expected_status)

        expected_only = "\n".join(
            [
                "worker-01: mode=shared slots=2 class=worker tags=gpu epoch=2026-12-13b",
                "  slot 1: q158 agent=A shared label='plate' since 10:00 est 40m (ends 10:40)",
                "  slot 2: free",
                "  queue: 1) q160 C exclusive 30m (pinned)  ETA 10:40",
                "         2) q162 B shared 45m (@worker)    ETA 11:10",
            ]
        )
        self.assertEqual(status_text(snap, only=["worker-01"]), expected_only)

        expected_queue = "\n".join(
            [
                "id    agent  kind       est   target     box (probable)  pos  ETA            latest",
                "q160  C      exclusive  30m   worker-01  worker-01       1    10:40 (40m)    10:52",
                "q162  B      shared     45m   @worker    worker-01       2    11:10 (1h10m)  11:32",
                "running:",
                "  q158 A shared worker-01 since 10:00 est 40m ends 10:40",
                "  q161 A exclusive worker-02 since 10:00 est 1h30m ends 11:30",
                "  q163 B shared macos-01 since 10:00 est 20m ends 10:20",
            ]
        )
        self.assertEqual(queue_text(snap), expected_queue)

    def test_queue_json_d54_keys_and_poll_after(self) -> None:
        now = self._at(10, 0, 5)
        snap = self._build_e6_snapshot(now)
        data = queue_json(snap)

        # Ensure the payload serializes to JSON cleanly.
        encoded = json.dumps(data)
        self.assertIn('"version": 1', encoded)

        self.assertEqual(set(data.keys()), {"version", "now", "boxes", "queue"})
        self.assertEqual(data["version"], 1)
        self.assertEqual(data["now"], "2026-12-14T10:00:05-08:00")
        self.assertEqual(len(data["boxes"]), 3)
        self.assertEqual(len(data["queue"]), 2)

        box_keys = {
            "name",
            "class",
            "tags",
            "mode",
            "mode_until",
            "mode_note",
            "slots",
            "slots_free",
            "perf_epoch",
            "jobs_running",
            "light_running",
            "copies_running",
            "drained",
            "running",
        }
        run_keys = {
            "id",
            "agent",
            "kind",
            "label",
            "slots",
            "started",
            "est_s",
            "hard_s",
            "planned_end",
            "overrun_s",
            "foreign",
            "approximate",
        }
        queue_keys = {
            "id",
            "position",
            "agent",
            "label",
            "kind",
            "est_s",
            "hard_s",
            "target",
            "pinned",
            "probable_box",
            "position_on_box",
            "eta",
            "eta_latest",
            "eta_end",
            "eta_known",
            "approximate",
            "blocked_reason",
            "poll_after_s",
            "submitted",
            "wait_until",
        }

        for box in data["boxes"]:
            self.assertEqual(set(box.keys()), box_keys)
            self.assertIsNone(box["drained"])
            for job in box["running"]:
                self.assertEqual(set(job.keys()), run_keys)

        b0 = data["boxes"][0]
        self.assertEqual(b0["name"], "worker-01")
        self.assertEqual(b0["class"], "worker")
        self.assertEqual(b0["tags"], ["gpu"])
        self.assertEqual(b0["slots"], 2)
        self.assertEqual(b0["slots_free"], 1)
        self.assertEqual(b0["perf_epoch"], "2026-12-13b")
        self.assertEqual(b0["jobs_running"], 1)
        self.assertEqual(b0["light_running"], 0)
        self.assertEqual(b0["copies_running"], 0)
        self.assertIsNone(b0["drained"])
        self.assertEqual(b0["running"][0]["id"], "q158")
        self.assertEqual(b0["running"][0]["started"], "2026-12-14T10:00:00-08:00")
        self.assertEqual(b0["running"][0]["planned_end"], "2026-12-14T10:40:00-08:00")
        self.assertEqual(b0["running"][0]["overrun_s"], 0)
        self.assertFalse(b0["running"][0]["foreign"])
        self.assertFalse(b0["running"][0]["approximate"])

        b1 = data["boxes"][1]
        self.assertEqual(b1["slots_free"], 0)

        q0 = data["queue"][0]
        self.assertEqual(set(q0.keys()), queue_keys)
        self.assertEqual(q0["id"], "q160")
        self.assertEqual(q0["position"], 1)
        self.assertEqual(q0["agent"], "C")
        self.assertEqual(q0["label"], "thermal-printed-v1")
        self.assertEqual(q0["kind"], "exclusive")
        self.assertEqual(q0["est_s"], 1800)
        self.assertEqual(q0["hard_s"], 2400)
        self.assertEqual(
            q0["target"], {"boxes": ["worker-01"], "class": None, "tags": []}
        )
        self.assertTrue(q0["pinned"])
        self.assertEqual(q0["probable_box"], "worker-01")
        self.assertEqual(q0["position_on_box"], 1)
        self.assertEqual(q0["eta"], "2026-12-14T10:40:00-08:00")
        self.assertEqual(q0["eta_latest"], "2026-12-14T10:51:35-08:00")
        self.assertEqual(q0["eta_end"], "2026-12-14T11:10:00-08:00")
        self.assertTrue(q0["eta_known"])
        self.assertFalse(q0["approximate"])
        self.assertIsNone(q0["blocked_reason"])
        self.assertEqual(q0["poll_after_s"], 598)
        self.assertEqual(q0["submitted"], "2026-12-14T09:58:00-08:00")
        self.assertEqual(q0["wait_until"], "2026-12-14T12:58:00-08:00")

        q1 = data["queue"][1]
        self.assertEqual(set(q1.keys()), queue_keys)
        self.assertEqual(q1["id"], "q162")
        self.assertFalse(q1["pinned"])
        self.assertEqual(q1["probable_box"], "worker-01")
        self.assertEqual(q1["position_on_box"], 2)
        self.assertEqual(q1["eta"], "2026-12-14T11:10:00-08:00")
        self.assertEqual(q1["eta_latest"], "2026-12-14T11:31:35-08:00")

    def test_entry_json_what_if_sets_request_keys_to_null(self) -> None:
        now = self._at(10, 0)
        snap = self._build_e6_snapshot(now)
        what_if_entry = PlanEntry(
            id=None,
            box="worker-02",
            eta=self._at(11, 30),
            eta_end=self._at(12, 0),
            eta_latest=self._at(11, 54, 5),
            position=3,
            position_on_box=1,
            reason=None,
            approximate=False,
        )
        out = entry_json(
            snap,
            None,
            what_if_entry,
            Target(cls="worker"),
            "shared",
            1800,
            2400,
        )
        self.assertIsNone(out["id"])
        self.assertIsNone(out["agent"])
        self.assertIsNone(out["label"])
        self.assertIsNone(out["submitted"])
        self.assertIsNone(out["wait_until"])
        self.assertEqual(out["kind"], "shared")
        self.assertEqual(out["est_s"], 1800)
        self.assertEqual(out["hard_s"], 2400)
        self.assertFalse(out["pinned"])
        self.assertEqual(out["probable_box"], "worker-02")
        self.assertEqual(out["position"], 3)
        self.assertEqual(out["position_on_box"], 1)
        self.assertTrue(out["eta_known"])
        self.assertEqual(out["eta"], iso(self._at(11, 30)))

    def test_over_estimate_and_foreign_lines(self) -> None:
        now = self._at(10, 50)
        boxes = {
            "worker-01": self._make_box(
                "worker-01", cls="worker", slots=2, perf_epoch="2026-12-13b"
            ),
            "worker-02": self._make_box("worker-02", cls="worker", slots=2),
        }
        # Start at 09:44 with est 1h -> est end 10:44; at 10:50 overrun is 6m, planned_end 10:56.
        over_job = RunningJob(
            id="q158",
            agent="A",
            kind="shared",
            label="plate",
            box="worker-01",
            slots=1,
            start=self._at(9, 44),
            est_s=3600,
            hard_s=4500,
        )
        # Foreign legacy job with no id and default 1h estimate (approximate).
        foreign_job = RunningJob(
            id=None,
            agent=None,
            kind="shared",
            label="x",
            box="worker-02",
            slots=1,
            start=self._at(9, 58),
            est_s=3600,
            hard_s=4500,
            foreign=True,
            approximate=True,
        )
        running = [over_job, foreign_job]
        wait_behind_foreign = self._make_req(
            "q170",
            170,
            "C",
            Target(boxes=["worker-02"]),
            1800,
            kind="exclusive",
            label="bench",
        )
        state = QueueState(next_seq=171, requests=[wait_behind_foreign])
        plan = schedule.full_plan(now, boxes, running, [wait_behind_foreign], self.qconf)
        slots = {
            "worker-01": [
                SlotView(n=1, busy=True, info={"id": "q158"}),
                SlotView(n=2, busy=False, info={}),
            ],
            "worker-02": [
                SlotView(
                    n=1,
                    busy=True,
                    info={"pid": "123", "kind": "shared", "label": "x"},
                ),
                SlotView(n=2, busy=False, info={}),
            ],
        }
        snap = Snapshot(
            now=now,
            boxes=boxes,
            qconf=self.qconf,
            state=state,
            running=running,
            plan=plan,
            slots=slots,
            light={"worker-01": 0, "worker-02": 0},
        )

        st = status_text(snap)
        self.assertIn(
            "  slot 1: q158 agent=A shared label='plate' since 09:44 est 1h "
            "(over estimate by 6m; ends 10:56)",
            st,
        )
        self.assertIn(
            "  slot 1: legacy job pid=123 shared label='x' since 09:58 (ends ~10:58)",
            st,
        )
        self.assertIn("ETA ~10:58", st)

        qt = queue_text(snap)
        self.assertIn("~10:58 (8m)", qt)
        self.assertIn(
            "  q158 A shared worker-01 since 09:44 est 1h ends 10:56 (over estimate by 6m)",
            qt,
        )
        self.assertIn(
            "  legacy job shared worker-02 since 09:58 ends ~10:58",
            qt,
        )

        js = queue_json(snap)
        self.assertEqual(js["boxes"][0]["running"][0]["overrun_s"], 360)
        self.assertTrue(js["boxes"][1]["running"][0]["foreign"])
        self.assertTrue(js["boxes"][1]["running"][0]["approximate"])
        self.assertIsNone(js["boxes"][1]["running"][0]["id"])
        self.assertTrue(js["queue"][0]["approximate"])

    def test_idle_box_mode_until_unplaced_and_empty_queue(self) -> None:
        now = self._at(11, 45)
        boxes = {
            "worker-01": self._make_box(
                "worker-01",
                cls="worker",
                slots=2,
                mode="hold",
                mode_until=self._at(11, 30),
                mode_note="BIOS work",
            ),
            "macos-01": self._make_box("macos-01", cls="macos", slots=2, mode="shared"),
        }
        req_blocked = self._make_req(
            "q200",
            200,
            "C",
            Target(boxes=["worker-01"]),
            1800,
            kind="exclusive",
        )
        state = QueueState(next_seq=201, requests=[req_blocked])
        plan = schedule.full_plan(now, boxes, [], [req_blocked], self.qconf)
        snap = Snapshot(
            now=now,
            boxes=boxes,
            qconf=self.qconf,
            state=state,
            running=[],
            plan=plan,
            slots={
                "worker-01": [
                    SlotView(n=1, busy=False, info={}),
                    SlotView(n=2, busy=False, info={}),
                ],
                "macos-01": [
                    SlotView(n=1, busy=False, info={}),
                    SlotView(n=2, busy=False, info={}),
                ],
            },
            light={"worker-01": 0, "macos-01": 0},
        )

        st = status_text(snap)
        self.assertIn(
            "worker-01: mode=hold slots=2 class=worker until=11:30 note='BIOS work' "
            "(owner time passed)",
            st,
        )
        self.assertIn("  no job runs\n  queue: (empty)", st)
        self.assertIn("unplaced:\n  q200 C exclusive 30m (worker-01)  ETA unknown", st)

        # The filter on mac omits the unplaced request pinned to worker-01.
        st_mac = status_text(snap, only=["macos-01"])
        self.assertNotIn("unplaced:", st_mac)
        self.assertIn("  no job runs\n  queue: (empty)", st_mac)

        # Empty queue snapshot for queue_text.
        empty_plan = schedule.full_plan(now, boxes, [], [], self.qconf)
        empty_snap = Snapshot(
            now=now,
            boxes=boxes,
            qconf=self.qconf,
            state=QueueState(),
            running=[],
            plan=empty_plan,
            slots=snap.slots,
            light=snap.light,
        )
        self.assertEqual(queue_text(empty_snap), "queue: (empty)\nrunning: (none)")

    def test_exact_est_boundary_and_agent_limit_unplaced(self) -> None:
        now = self._at(10, 50)
        boxes = {
            "worker-01": self._make_box("worker-01", cls="worker", slots=2),
            "worker-02": self._make_box("worker-02", cls="worker", slots=2),
        }
        # Two shared jobs of agent A; s2 reaches its exact estimate at 10:50.
        s1 = RunningJob(
            id="q10",
            agent="A",
            kind="shared",
            label="j1",
            box="worker-01",
            slots=1,
            start=self._at(10, 0),
            est_s=4200,
            hard_s=5250,
        )
        s2 = RunningJob(
            id="q11",
            agent="A",
            kind="shared",
            label="j2",
            box="worker-01",
            slots=1,
            start=self._at(9, 50),
            est_s=3600,
            hard_s=4500,
        )
        req_limit = self._make_req(
            "q12",
            12,
            "A",
            Target(boxes=["worker-01"]),
            1800,
            kind="shared",
        )
        running = [s1, s2]
        state = QueueState(next_seq=13, requests=[req_limit])
        plan = schedule.full_plan(now, boxes, running, [req_limit], self.qconf)
        snap = Snapshot(
            now=now,
            boxes=boxes,
            qconf=self.qconf,
            state=state,
            running=running,
            plan=plan,
            slots={
                "worker-01": [
                    SlotView(n=1, busy=True, info={"id": "q10"}),
                    SlotView(n=2, busy=True, info={"id": "q11"}),
                ],
                "worker-02": [
                    SlotView(n=1, busy=False, info={}),
                    SlotView(n=2, busy=False, info={}),
                ],
            },
            light={"worker-01": 0, "worker-02": 0},
        )

        st = status_text(snap)
        self.assertIn(
            "  slot 2: q11 agent=A shared label='j2' since 09:50 est 1h "
            "(over estimate by 0m; ends 10:56)",
            st,
        )
        self.assertIn(
            "unplaced:\n  q12 A shared 30m (worker-01)  ETA ~10:56 (agent limit: 2 slots in use)",
            st,
        )
        qt = queue_text(snap)
        self.assertIn("~10:56 (6m; agent limit: 2 slots in use)", qt)

    def test_take_snapshot_cleans_dead_waiter_freezes_and_reads_locks(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            conf_dir = root / "conf"
            state_dir = root / "state"
            conf_dir.mkdir()
            state_dir.mkdir()

            (conf_dir / "worker-01.conf").write_text(
                "\n".join(
                    [
                        "ssh=worker-01",
                        "class=worker",
                        "tags=gpu",
                        "slots=2",
                        "mode=shared",
                        "perf_epoch=2026-12-13b",
                        "light_max=3",
                        "transport=local",
                    ]
                )
                + "\n",
                encoding="utf-8",
            )

            now = self._at(10, 0)
            clock = FakeClock(start=now)
            bdir = state_dir / "worker-01"
            slot1_lock = bdir / "slot1.lock"
            light1_lock = bdir / "light.lock.1"

            # Start a short child that exits at once to supply a guaranteed dead pid.
            dead_proc = subprocess.Popen(
                [sys.executable, "-c", "pass"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            dead_pid = dead_proc.pid
            dead_proc.wait(timeout=5)

            # Start a child process that holds slot1.lock and light.lock.1.
            holder = subprocess.Popen(
                [sys.executable, "-c", _hold_locks_code(), str(slot1_lock), str(light1_lock)],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            try:
                assert holder.stdout is not None
                ready = holder.stdout.readline().strip()
                self.assertEqual(ready, "READY")

                holder_start = liveness.pid_start(holder.pid) or 0
                liveness.write_slot_info(
                    bdir,
                    1,
                    {
                        "pid": holder.pid,
                        "pid_start": holder_start,
                        "id": "q1",
                        "seq": 1,
                        "agent": "A",
                        "kind": "shared",
                        "label": "plate",
                        "box": "worker-01",
                        "est_s": 600,
                        "hard_s": 1200,
                        "allow_io": 0,
                        "start": "2026-12-14 10:00:00",
                        "start_ts": now,
                        "cwd": "/tmp",
                        "cmd": "sleep 60",
                    },
                )

                my_pid = os.getpid()
                my_start = liveness.pid_start(my_pid) or 0

                running_req = self._make_req(
                    "q1",
                    1,
                    "A",
                    Target(boxes=["worker-01"]),
                    600,
                    kind="shared",
                    label="plate",
                    state="running",
                    box="worker-01",
                    started=now,
                    pid=holder.pid,
                    pid_start=holder_start,
                )
                live_waiter = self._make_req(
                    "q2",
                    2,
                    "C",
                    Target(boxes=["worker-01"]),
                    1800,
                    kind="exclusive",
                    label="bench",
                    state="waiting",
                    pid=my_pid,
                    pid_start=my_start,
                    heartbeat=time.time(),
                )
                dead_waiter = self._make_req(
                    "q3",
                    3,
                    "D",
                    Target(boxes=["worker-01"]),
                    1800,
                    kind="shared",
                    label="dead",
                    state="waiting",
                    pid=dead_pid,
                    pid_start=1,
                    heartbeat=time.time(),
                )

                store = QueueStore(state_dir)
                with store.locked(exclusive=True):
                    store.save(
                        QueueState(
                            next_seq=4,
                            requests=[running_req, live_waiter, dead_waiter],
                        )
                    )

                snap = take_snapshot(conf_dir, state_dir, clock)

                # Queue lock is free after take_snapshot returns.
                self.assertFalse(liveness.lock_busy(state_dir / "queue.lock"))

                # Dead waiter q3 is gone; live waiter q2 is present and frozen.
                self.assertIsNone(snap.state.find("q3"))
                q2_after = snap.state.find("q2")
                self.assertIsNotNone(q2_after)
                assert q2_after is not None
                self.assertTrue(q2_after.frozen)
                self.assertEqual(q2_after.reserved_box, "worker-01")

                # State on disk also dropped q3 and saved the freeze of q2.
                with store.locked(exclusive=False):
                    disk_state = store.load()
                self.assertIsNone(disk_state.find("q3"))
                self.assertTrue(any(t.id == "q3" for t in disk_state.tombstones))
                disk_q2 = disk_state.find("q2")
                self.assertIsNotNone(disk_q2)
                assert disk_q2 is not None
                self.assertTrue(disk_q2.frozen)
                self.assertEqual(disk_q2.reserved_box, "worker-01")

                # Slot views and light count reflect the held locks.
                self.assertEqual(len(snap.slots["worker-01"]), 2)
                self.assertTrue(snap.slots["worker-01"][0].busy)
                self.assertEqual(snap.slots["worker-01"][0].info.get("id"), "q1")
                self.assertFalse(snap.slots["worker-01"][1].busy)
                self.assertEqual(snap.slots["worker-01"][1].info, {})
                self.assertEqual(snap.light["worker-01"], 1)

                # JSON view has q1 active and only q2 in the queue.
                js = queue_json(snap)
                self.assertEqual(len(js["boxes"]), 1)
                self.assertEqual(js["boxes"][0]["light_running"], 1)
                self.assertEqual(js["boxes"][0]["slots_free"], 1)
                self.assertEqual(
                    [job["id"] for job in js["boxes"][0]["running"]], ["q1"]
                )
                self.assertEqual([item["id"] for item in js["queue"]], ["q2"])
            finally:
                if holder.stdin is not None:
                    holder.stdin.close()
                if holder.stdout is not None:
                    holder.stdout.close()
                if holder.stderr is not None:
                    holder.stderr.close()
                try:
                    holder.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    holder.kill()
                    holder.wait(timeout=5)

    def test_drain_status_running_jobs(self) -> None:
        now = self._at(10, 0)
        boxes = {
            "worker-01": self._make_box(
                "worker-01", cls="worker", slots=2, mode="drain", mode_note="BIOS update"
            )
        }
        job = RunningJob(
            id="q10",
            agent="A",
            kind="shared",
            label="build",
            box="worker-01",
            slots=1,
            start=now,
            est_s=1800,
            hard_s=self.qconf.hard_s(1800),
        )
        state = QueueState(next_seq=11, requests=[])
        plan = schedule.full_plan(now, boxes, [job], [], self.qconf)
        snap = Snapshot(
            now=now,
            boxes=boxes,
            qconf=self.qconf,
            state=state,
            running=[job],
            plan=plan,
            slots={
                "worker-01": [
                    SlotView(n=1, busy=True, info={"id": "q10"}),
                    SlotView(n=2, busy=False, info={}),
                ]
            },
            light={"worker-01": 1},
            copies={"worker-01": 2},
        )

        st_lines = status_text(snap).splitlines()
        self.assertEqual(
            st_lines[1],
            "  drain: not drained (jobs 1, light 1, copies 2); new jobs are refused",
        )

        js = queue_json(snap)
        box_js = js["boxes"][0]
        self.assertEqual(box_js["jobs_running"], 1)
        self.assertEqual(box_js["light_running"], 1)
        self.assertEqual(box_js["copies_running"], 2)
        self.assertIs(box_js["drained"], False)

    def test_drain_status_idle_box_is_drained(self) -> None:
        now = self._at(10, 0)
        boxes = {
            "worker-02": self._make_box(
                "worker-02", cls="worker", slots=2, mode="drain", mode_note="BIOS update"
            )
        }
        state = QueueState(next_seq=1, requests=[])
        plan = schedule.full_plan(now, boxes, [], [], self.qconf)
        snap = Snapshot(
            now=now,
            boxes=boxes,
            qconf=self.qconf,
            state=state,
            running=[],
            plan=plan,
            slots={
                "worker-02": [
                    SlotView(n=1, busy=False, info={}),
                    SlotView(n=2, busy=False, info={}),
                ]
            },
            light={"worker-02": 0},
            copies={"worker-02": 0},
        )

        st_lines = status_text(snap).splitlines()
        self.assertIn("mode=drain", st_lines[0])
        self.assertIn("note='BIOS update'", st_lines[0])
        self.assertEqual(
            st_lines[1],
            "  drain: drained (idle); no job runs; the maintenance can start",
        )

        js = queue_json(snap)
        box_js = js["boxes"][0]
        self.assertEqual(box_js["jobs_running"], 0)
        self.assertEqual(box_js["light_running"], 0)
        self.assertEqual(box_js["copies_running"], 0)
        self.assertIs(box_js["drained"], True)

    def test_drain_status_light_only_is_not_drained(self) -> None:
        now = self._at(10, 0)
        boxes = {
            "worker-01": self._make_box("worker-01", cls="worker", slots=2, mode="drain")
        }
        state = QueueState(next_seq=1, requests=[])
        plan = schedule.full_plan(now, boxes, [], [], self.qconf)
        snap = Snapshot(
            now=now,
            boxes=boxes,
            qconf=self.qconf,
            state=state,
            running=[],
            plan=plan,
            slots={
                "worker-01": [
                    SlotView(n=1, busy=False, info={}),
                    SlotView(n=2, busy=False, info={}),
                ]
            },
            light={"worker-01": 1},
            copies={"worker-01": 0},
        )

        st_lines = status_text(snap).splitlines()
        self.assertEqual(
            st_lines[1],
            "  drain: not drained (jobs 0, light 1, copies 0); new jobs are refused",
        )

        js = queue_json(snap)
        box_js = js["boxes"][0]
        self.assertEqual(box_js["jobs_running"], 0)
        self.assertEqual(box_js["light_running"], 1)
        self.assertEqual(box_js["copies_running"], 0)
        self.assertIs(box_js["drained"], False)

    def test_take_snapshot_counts_copy_locks(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            conf_dir = root / "conf"
            state_dir = root / "state"
            conf_dir.mkdir()
            state_dir.mkdir()

            (conf_dir / "worker-01.conf").write_text(
                "ssh=worker-01\n"
                "class=worker\n"
                "slots=2\n"
                "mode=drain\n"
                "transport=local\n",
                encoding="utf-8",
            )

            now = self._at(10, 0)
            clock = FakeClock(start=now)
            copy1_lock = state_dir / "worker-01" / "copy.lock.1"

            holder = subprocess.Popen(
                [sys.executable, "-c", _hold_locks_code(), str(copy1_lock)],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            try:
                assert holder.stdout is not None
                ready = holder.stdout.readline().strip()
                self.assertEqual(ready, "READY")

                snap = take_snapshot(conf_dir, state_dir, clock)
                self.assertEqual(snap.copies["worker-01"], 1)
                self.assertEqual(snap.light["worker-01"], 0)

                js = queue_json(snap)
                self.assertEqual(js["boxes"][0]["copies_running"], 1)
                self.assertIs(js["boxes"][0]["drained"], False)
            finally:
                if holder.stdin is not None:
                    holder.stdin.close()
                if holder.stdout is not None:
                    holder.stdout.close()
                if holder.stderr is not None:
                    holder.stderr.close()
                try:
                    holder.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    holder.kill()
                    holder.wait(timeout=5)

    def test_drain_queue_entry_reason(self) -> None:
        now = self._at(10, 0)
        boxes = {
            "worker-01": self._make_box(
                "worker-01", cls="worker", slots=2, mode="drain", mode_note="BIOS"
            )
        }
        req = self._make_req(
            "q50",
            50,
            "C",
            Target(boxes=["worker-01"]),
            1800,
            kind="shared",
        )
        state = QueueState(next_seq=51, requests=[req])
        plan = schedule.full_plan(now, boxes, [], [req], self.qconf)
        snap = Snapshot(
            now=now,
            boxes=boxes,
            qconf=self.qconf,
            state=state,
            running=[],
            plan=plan,
            slots={
                "worker-01": [
                    SlotView(n=1, busy=False, info={}),
                    SlotView(n=2, busy=False, info={}),
                ]
            },
            light={"worker-01": 0},
            copies={"worker-01": 0},
        )

        st = status_text(snap)
        self.assertIn("unplaced:", st)
        unplaced_part = st.split("unplaced:", 1)[1]
        self.assertIn("q50", unplaced_part)
        self.assertIn("is draining", unplaced_part)


if __name__ == "__main__":
    unittest.main()
