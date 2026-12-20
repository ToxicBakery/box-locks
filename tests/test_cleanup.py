"""Unit tests for boxq.cleanup."""

from __future__ import annotations

from datetime import datetime
import os
from pathlib import Path
import select
import signal
import subprocess
import sys
import tempfile
import time
import unittest

from boxq.cleanup import box_dir, cleanup, collect_running, slot_numbers
from boxq.clock import iso
from boxq.config import BoxConfig, QueueConfig
from boxq.history import History
from boxq.liveness import pid_start, pid_state, slot_lock_path, write_slot_info
from boxq.model import QueueState, Request, Target, Tombstone

_REPO_ROOT = Path(__file__).resolve().parent.parent

_HOLD_LOCKS_CODE = (
    "from pathlib import Path\n"
    "import sys, time\n"
    "sys.path.insert(0, sys.argv[1])\n"
    "from boxq.liveness import take_lock\n"
    "fds = []\n"
    "for raw in sys.argv[2:]:\n"
    "    fd = take_lock(Path(raw))\n"
    "    assert fd is not None, f'failed to lock {raw}'\n"
    "    fds.append(fd)\n"
    "print('LOCKED', flush=True)\n"
    "time.sleep(60)\n"
)


def _make_box(name: str = "worker-01", slots: int = 2) -> BoxConfig:
    """Create a local BoxConfig for unit tests."""
    return BoxConfig(
        name=name,
        ssh=name,
        hosts=[name],
        cls="worker",
        tags=[],
        slots=slots,
        mode="shared",
        transport="local",
    )


def _make_request(
    req_id: str,
    seq: int,
    *,
    pid: int,
    pid_start_val: int,
    heartbeat: float,
    state: str = "waiting",
    box: str | None = None,
    started: float | None = None,
    agent: str = "agent-a",
    label: str = "job",
    kind: str = "shared",
    slots: int = 1,
    est_s: int = 600,
    hard_s: int = 1200,
    allow_io: bool = False,
) -> Request:
    """Create a Request object for cleanup tests."""
    return Request(
        id=req_id,
        seq=seq,
        agent=agent,
        label=label,
        kind=kind,
        slots=slots,
        est_s=est_s,
        hard_s=hard_s,
        target=Target(boxes=["worker-01"]),
        allow_io=allow_io,
        pid=pid,
        pid_start=pid_start_val,
        cwd="/tmp/work",
        cmd="echo ok",
        submitted=heartbeat,
        heartbeat=heartbeat,
        state=state,
        box=box,
        started=started,
    )


class TestCleanup(unittest.TestCase):
    """Tests for cleanup, slot helpers, and collect_running."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self._tmp.name)
        self.state_dir = self.tmp_dir / "state"
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.boxes = {"worker-01": _make_box("worker-01", slots=2)}
        self.qconf = QueueConfig()
        self._procs: list[subprocess.Popen[str]] = []

    def tearDown(self) -> None:
        for proc in self._procs:
            if proc.poll() is None:
                try:
                    os.kill(proc.pid, signal.SIGCONT)
                except ProcessLookupError:
                    pass
                try:
                    os.kill(proc.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                pass
            if proc.stdout is not None:
                proc.stdout.close()
            if proc.stderr is not None:
                proc.stderr.close()
        self._tmp.cleanup()

    def _spawn(self, argv: list[str]) -> subprocess.Popen[str]:
        proc = subprocess.Popen(
            argv,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        self._procs.append(proc)
        return proc

    def _spawn_sleeper(self) -> subprocess.Popen[str]:
        return self._spawn([sys.executable, "-c", "import time; time.sleep(60)"])

    def _spawn_lock_holder(self, lock_paths: list[Path]) -> subprocess.Popen[str]:
        argv = [
            sys.executable,
            "-c",
            _HOLD_LOCKS_CODE,
            str(_REPO_ROOT),
            *(str(p) for p in lock_paths),
        ]
        proc = self._spawn(argv)
        assert proc.stdout is not None
        ready, _, _ = select.select([proc.stdout], [], [], 5.0)
        self.assertTrue(ready, "child did not acquire slot lock in time")
        line = proc.stdout.readline().strip()
        self.assertEqual(line, "LOCKED")
        return proc

    def _wait_proc_state(self, pid: int, expected: str) -> None:
        deadline = time.monotonic() + 5.0
        state = None
        while time.monotonic() < deadline:
            state = pid_state(pid)
            if state == expected:
                return
            time.sleep(0.01)
        self.fail(f"pid {pid} state stayed {state!r}, expected {expected!r}")

    def test_box_dir_and_slot_numbers(self) -> None:
        bdir = box_dir(self.state_dir, "worker-01")
        self.assertEqual(bdir, self.state_dir / "worker-01")
        self.assertEqual(slot_numbers(bdir, 2), [1, 2])

        bdir.mkdir(parents=True)
        (bdir / "slot4.lock").write_text("", encoding="utf-8")
        (bdir / "slot9.info").write_text("pid=1\n", encoding="utf-8")
        (bdir / "other.lock").write_text("", encoding="utf-8")
        self.assertEqual(slot_numbers(bdir, 2), [1, 2, 3, 4])
        self.assertEqual(slot_numbers(bdir, 5), [1, 2, 3, 4, 5])

    def test_dead_zombie_and_reused_pid_waiters_removed(self) -> None:
        now = 1_800_001_000.0
        real_now = 1_700_000_000.0

        # Dead waiter: finished and reaped child.
        dead_proc = self._spawn([sys.executable, "-c", "pass"])
        dead_start = pid_start(dead_proc.pid) or 1
        dead_proc.wait(timeout=5)

        # Zombie waiter: exited child not yet reaped.
        zombie_proc = self._spawn([sys.executable, "-c", "pass"])
        self._wait_proc_state(zombie_proc.pid, "Z")
        zombie_start = pid_start(zombie_proc.pid)
        assert zombie_start is not None

        # Live waiter and reused pid (same live pid with wrong pid_start).
        live_proc = self._spawn_sleeper()
        live_start = pid_start(live_proc.pid)
        assert live_start is not None

        state = QueueState(
            next_seq=5,
            requests=[
                _make_request(
                    "q1", 1, pid=dead_proc.pid, pid_start_val=dead_start, heartbeat=real_now
                ),
                _make_request(
                    "q2", 2, pid=zombie_proc.pid, pid_start_val=zombie_start, heartbeat=real_now
                ),
                _make_request(
                    "q3", 3, pid=live_proc.pid, pid_start_val=live_start + 99, heartbeat=real_now
                ),
                _make_request(
                    "q4", 4, pid=live_proc.pid, pid_start_val=live_start, heartbeat=real_now
                ),
            ],
        )

        new_tombs = cleanup(
            state, self.boxes, self.state_dir, now, real_now, self.qconf
        )

        self.assertEqual([r.id for r in state.requests], ["q4"])
        self.assertEqual(
            new_tombs,
            [
                Tombstone(id="q1", reason="waiter died", at=now, code=75),
                Tombstone(id="q2", reason="waiter died", at=now, code=75),
                Tombstone(id="q3", reason="waiter died", at=now, code=75),
            ],
        )
        self.assertEqual(state.tombstones, new_tombs)

    def test_heartbeat_rules_for_stopped_and_live_waiters(self) -> None:
        now = 1_800_002_000.0
        real_now = 1_700_001_000.0

        stopped_proc = self._spawn_sleeper()
        stopped_start = pid_start(stopped_proc.pid)
        assert stopped_start is not None
        os.kill(stopped_proc.pid, signal.SIGSTOP)
        self._wait_proc_state(stopped_proc.pid, "T")

        live_proc = self._spawn_sleeper()
        live_start = pid_start(live_proc.pid)
        assert live_start is not None

        state = QueueState(
            next_seq=5,
            requests=[
                # Stopped waiter with 61 s old heartbeat: removed.
                _make_request(
                    "q1",
                    1,
                    pid=stopped_proc.pid,
                    pid_start_val=stopped_start,
                    heartbeat=real_now - 61.0,
                ),
                # Stopped waiter with 59 s old heartbeat: kept.
                _make_request(
                    "q2",
                    2,
                    pid=stopped_proc.pid,
                    pid_start_val=stopped_start,
                    heartbeat=real_now - 59.0,
                ),
                # Live waiter with 5 min old heartbeat: kept.
                _make_request(
                    "q3",
                    3,
                    pid=live_proc.pid,
                    pid_start_val=live_start,
                    heartbeat=real_now - 300.0,
                ),
                # Live waiter with 11 min old heartbeat: removed.
                _make_request(
                    "q4",
                    4,
                    pid=live_proc.pid,
                    pid_start_val=live_start,
                    heartbeat=real_now - 660.0,
                ),
            ],
        )

        new_tombs = cleanup(
            state, self.boxes, self.state_dir, now, real_now, self.qconf
        )

        self.assertEqual([r.id for r in state.requests], ["q2", "q3"])
        self.assertEqual(
            new_tombs,
            [
                Tombstone(id="q1", reason="no heartbeat", at=now, code=75),
                Tombstone(id="q4", reason="no heartbeat", at=now, code=75),
            ],
        )
        self.assertEqual(state.tombstones, new_tombs)

    def test_tracing_stop_state_t_with_fake_proc(self) -> None:
        now = 1_800_003_000.0
        real_now = 1_700_002_000.0
        proc_dir = self.tmp_dir / "proc"
        pdir = proc_dir / "5555"
        pdir.mkdir(parents=True)
        fields = ["t"] + ["0"] * 18 + ["123456"]
        (pdir / "stat").write_text(
            f"5555 (traced) {' '.join(fields)}\n", encoding="utf-8"
        )

        state = QueueState(
            next_seq=2,
            requests=[
                _make_request(
                    "q1",
                    1,
                    pid=5555,
                    pid_start_val=123456,
                    heartbeat=real_now - 61.0,
                )
            ],
        )

        new_tombs = cleanup(
            state,
            self.boxes,
            self.state_dir,
            now,
            real_now,
            self.qconf,
            proc=str(proc_dir),
        )
        self.assertEqual(state.requests, [])
        self.assertEqual(
            new_tombs, [Tombstone(id="q1", reason="no heartbeat", at=now, code=75)]
        )

    def test_running_request_kept_then_lost_after_sigkill(self) -> None:
        now = 1_800_004_000.0
        real_now = 1_700_003_000.0
        started = now - 120.0
        bdir = box_dir(self.state_dir, "worker-01")
        lock1 = slot_lock_path(bdir, 1)

        holder = self._spawn_lock_holder([lock1])
        write_slot_info(
            bdir,
            1,
            {
                "id": "q10",
                "pid": holder.pid,
                "kind": "shared",
                "label": "build",
                "est_s": 600,
                "hard_s": 1200,
            },
        )
        # Leave a stale info file on free slot 2.
        write_slot_info(bdir, 2, {"pid": 99999, "label": "stale"})

        req = _make_request(
            "q10",
            10,
            pid=holder.pid,
            pid_start_val=1,
            heartbeat=real_now,
            state="running",
            box="worker-01",
            started=started,
            agent="alice",
            label="build",
            kind="shared",
            slots=1,
            est_s=600,
            hard_s=1200,
        )
        state = QueueState(next_seq=11, requests=[req])

        # While the child holds the lock, cleanup keeps q10 and removes stale slot2.info.
        tombs1 = cleanup(
            state, self.boxes, self.state_dir, now, real_now, self.qconf
        )
        self.assertEqual(tombs1, [])
        self.assertEqual([r.id for r in state.requests], ["q10"])
        self.assertTrue((bdir / "slot1.info").is_file())
        self.assertFalse((bdir / "slot2.info").exists())
        self.assertEqual(History(self.state_dir).entries(), [])

        # Kill the holder with SIGKILL; cleanup marks q10 lost and removes slot1.info.
        os.kill(holder.pid, signal.SIGKILL)
        holder.wait(timeout=5)

        tombs2 = cleanup(
            state, self.boxes, self.state_dir, now + 10.0, real_now + 10.0, self.qconf
        )
        self.assertEqual(tombs2, [])
        self.assertEqual(state.tombstones, [])
        self.assertEqual(state.requests, [])
        self.assertFalse((bdir / "slot1.info").exists())

        entries = History(self.state_dir).entries()
        self.assertEqual(len(entries), 1)
        self.assertEqual(
            entries[0],
            {
                "id": "q10",
                "seq": 10,
                "agent": "alice",
                "label": "build",
                "kind": "shared",
                "box": "worker-01",
                "est_s": 600,
                "hard_s": 1200,
                "start": iso(started),
                "end": "lost",
                "real_s": None,
                "rc": None,
                "reason": "job process died",
            },
        )

    def test_collect_running_foreign_legacy_and_no_info(self) -> None:
        now = 1_800_005_000.0
        bdir = box_dir(self.state_dir, "worker-01")
        lock1 = slot_lock_path(bdir, 1)
        lock2 = slot_lock_path(bdir, 2)

        holder1 = self._spawn_lock_holder([lock1])
        holder2 = self._spawn_lock_holder([lock2])

        legacy_start_text = "2026-12-14 09:30:00"
        expected_start = (
            datetime.strptime(legacy_start_text, "%Y-%m-%d %H:%M:%S")
            .astimezone()
            .timestamp()
        )
        # Slot 1 has a legacy info file only; slot 2 has no info file.
        write_slot_info(
            bdir,
            1,
            {
                "pid": holder1.pid,
                "kind": "shared",
                "label": "legacy-run",
                "start": legacy_start_text,
                "cwd": "/tmp",
                "cmd": "make",
            },
        )
        self.assertIsNotNone(holder2.pid)

        state = QueueState()
        jobs = collect_running(state, self.boxes, self.state_dir, now, self.qconf)

        self.assertEqual(len(jobs), 2)
        legacy_job, bare_job = jobs

        self.assertTrue(legacy_job.foreign)
        self.assertTrue(legacy_job.approximate)
        self.assertIsNone(legacy_job.id)
        self.assertIsNone(legacy_job.agent)
        self.assertEqual(legacy_job.box, "worker-01")
        self.assertEqual(legacy_job.kind, "shared")
        self.assertEqual(legacy_job.label, "legacy-run")
        self.assertEqual(legacy_job.slots, 1)
        self.assertEqual(legacy_job.start, expected_start)
        self.assertEqual(legacy_job.est_s, self.qconf.default_est_shared)
        self.assertEqual(
            legacy_job.hard_s, self.qconf.hard_s(self.qconf.default_est_shared)
        )

        self.assertTrue(bare_job.foreign)
        self.assertTrue(bare_job.approximate)
        self.assertIsNone(bare_job.id)
        self.assertIsNone(bare_job.agent)
        self.assertEqual(bare_job.box, "worker-01")
        self.assertEqual(bare_job.kind, "shared")
        self.assertEqual(bare_job.label, "")
        self.assertEqual(bare_job.slots, 1)
        self.assertEqual(bare_job.start, now)
        self.assertEqual(bare_job.est_s, self.qconf.default_est_shared)
        self.assertEqual(
            bare_job.hard_s, self.qconf.hard_s(self.qconf.default_est_shared)
        )

    def test_collect_running_groups_two_foreign_slots_by_pid(self) -> None:
        now = 1_800_006_000.0
        bdir = box_dir(self.state_dir, "worker-01")
        lock1 = slot_lock_path(bdir, 1)
        lock2 = slot_lock_path(bdir, 2)

        holder = self._spawn_lock_holder([lock1, lock2])
        info = {
            "pid": holder.pid,
            "kind": "exclusive",
            "label": "bench",
            "start_ts": str(now - 300.0),
            "est_s": 1800,
        }
        write_slot_info(bdir, 1, info)
        write_slot_info(bdir, 2, info)

        jobs = collect_running(
            QueueState(), self.boxes, self.state_dir, now, self.qconf
        )
        self.assertEqual(len(jobs), 1)
        job = jobs[0]
        self.assertTrue(job.foreign)
        self.assertFalse(job.approximate)
        self.assertEqual(job.slots, 2)
        self.assertEqual(job.kind, "exclusive")
        self.assertEqual(job.label, "bench")
        self.assertEqual(job.start, now - 300.0)
        self.assertEqual(job.est_s, 1800)
        self.assertEqual(job.hard_s, self.qconf.hard_s(1800))

    def test_collect_running_mixes_queue_request_and_foreign_job(self) -> None:
        now = 1_800_007_000.0
        started = now - 60.0
        bdir = box_dir(self.state_dir, "worker-01")
        lock1 = slot_lock_path(bdir, 1)
        lock2 = slot_lock_path(bdir, 2)

        holder1 = self._spawn_lock_holder([lock1])
        holder2 = self._spawn_lock_holder([lock2])
        write_slot_info(bdir, 1, {"id": "q20", "pid": holder1.pid})
        write_slot_info(
            bdir,
            2,
            {
                "id": "q99",
                "agent": "bob",
                "pid": holder2.pid,
                "kind": "shared",
                "label": "orphan",
                "start_ts": str(now - 20.0),
                "est_s": 900,
                "hard_s": 1500,
                "allow_io": "1",
            },
        )

        req = _make_request(
            "q20",
            20,
            pid=holder1.pid,
            pid_start_val=1,
            heartbeat=now,
            state="running",
            box="worker-01",
            started=started,
            agent="alice",
            label="main",
            est_s=600,
            hard_s=1200,
            allow_io=True,
        )
        state = QueueState(next_seq=21, requests=[req])

        jobs = collect_running(state, self.boxes, self.state_dir, now, self.qconf)
        self.assertEqual(len(jobs), 2)

        q_job, f_job = jobs
        self.assertFalse(q_job.foreign)
        self.assertFalse(q_job.approximate)
        self.assertEqual(q_job.id, "q20")
        self.assertEqual(q_job.agent, "alice")
        self.assertEqual(q_job.start, started)
        self.assertTrue(q_job.allow_io)

        self.assertTrue(f_job.foreign)
        self.assertFalse(f_job.approximate)
        self.assertEqual(f_job.id, "q99")
        self.assertEqual(f_job.agent, "bob")
        self.assertEqual(f_job.start, now - 20.0)
        self.assertEqual(f_job.est_s, 900)
        self.assertEqual(f_job.hard_s, 1500)
        self.assertTrue(f_job.allow_io)

    def test_tombstone_expiry_uses_queue_time(self) -> None:
        now = 1_800_010_000.0
        real_now = 1_700_000_000.0
        qconf = QueueConfig(tombstone_keep=3600)

        expired = Tombstone(id="q1", reason="waiter died", at=now - 3601.0)
        boundary = Tombstone(id="q2", reason="cancelled", at=now - 3600.0)
        fresh = Tombstone(id="q3", reason="no heartbeat", at=now - 100.0)

        dead_proc = self._spawn([sys.executable, "-c", "pass"])
        dead_proc.wait(timeout=5)
        state = QueueState(
            next_seq=5,
            requests=[
                _make_request(
                    "q4", 4, pid=dead_proc.pid, pid_start_val=1, heartbeat=real_now
                )
            ],
            tombstones=[expired, boundary, fresh],
        )

        new_tombs = cleanup(state, self.boxes, self.state_dir, now, real_now, qconf)

        self.assertEqual(
            new_tombs, [Tombstone(id="q4", reason="waiter died", at=now, code=75)]
        )
        self.assertEqual([t.id for t in state.tombstones], ["q2", "q3", "q4"])

    def test_extra_slot_beyond_config_and_two_bare_foreign_slots(self) -> None:
        now = 1_800_011_000.0
        real_now = 1_700_004_000.0
        bdir = box_dir(self.state_dir, "worker-01")
        lock1 = slot_lock_path(bdir, 1)
        lock2 = slot_lock_path(bdir, 2)
        lock3 = slot_lock_path(bdir, 3)

        holder1 = self._spawn_lock_holder([lock1])
        holder2 = self._spawn_lock_holder([lock2])
        holder3 = self._spawn_lock_holder([lock3])
        self.assertIsNotNone(holder1.pid)
        self.assertIsNotNone(holder2.pid)

        # Slot 3 exceeds box.slots=2 and holds the lock for q30.
        write_slot_info(bdir, 3, {"id": "q30", "pid": holder3.pid})

        req_alive = _make_request(
            "q30",
            30,
            pid=holder3.pid,
            pid_start_val=1,
            heartbeat=real_now,
            state="running",
            box="worker-01",
            started=now - 30.0,
        )
        # q31 claims worker-01 but no busy slot carries its id.
        req_lost = _make_request(
            "q31",
            31,
            pid=99999,
            pid_start_val=1,
            heartbeat=real_now,
            state="running",
            box="worker-01",
            started=now - 40.0,
        )
        state = QueueState(next_seq=32, requests=[req_alive, req_lost])

        tombs = cleanup(state, self.boxes, self.state_dir, now, real_now, self.qconf)
        self.assertEqual(tombs, [])
        self.assertEqual([r.id for r in state.requests], ["q30"])
        entries = History(self.state_dir).entries()
        self.assertEqual(len(entries), 1)
        self.assertEqual(entries[0]["id"], "q31")
        self.assertEqual(entries[0]["end"], "lost")

        # Two busy slots with no info give two separate foreign jobs.
        jobs = collect_running(state, self.boxes, self.state_dir, now, self.qconf)
        self.assertEqual(len(jobs), 3)
        self.assertEqual([j.id for j in jobs], ["q30", None, None])
        self.assertEqual([j.foreign for j in jobs], [False, True, True])
        self.assertEqual([j.slots for j in jobs], [1, 1, 1])


if __name__ == "__main__":
    unittest.main()
