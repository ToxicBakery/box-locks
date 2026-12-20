"""Unit tests for boxq.store."""

from __future__ import annotations

from pathlib import Path
import random
import select
import subprocess
import sys
import tempfile
import time
import unittest

from boxq.clock import parse_iso
from boxq.history import History
from boxq.liveness import slot_lock_path, write_slot_info
from boxq.model import QueueState, Request, Target, Tombstone
from boxq.store import QueueStore

_REPO_ROOT = Path(__file__).resolve().parent.parent


def _make_request(
    req_id: str,
    seq: int,
    *,
    agent: str = "agent-a",
    label: str = "job",
    kind: str = "shared",
    slots: int = 1,
    box: str | None = None,
    state: str = "waiting",
    cmd: str = "echo ok",
) -> Request:
    """Create a valid Request object for tests."""
    ts = 1_800_000_000.0 + seq
    return Request(
        id=req_id,
        seq=seq,
        agent=agent,
        label=label,
        kind=kind,
        slots=slots,
        est_s=600,
        hard_s=1200,
        target=Target(boxes=["worker-01"]),
        pid=1000 + seq,
        pid_start=50000 + seq,
        cwd="/tmp/work",
        cmd=cmd,
        submitted=ts,
        heartbeat=ts,
        state=state,
        box=box,
        started=ts if state == "running" else None,
    )


class TestQueueStore(unittest.TestCase):
    """Tests for QueueStore lock, atomic save, recovery, and concurrency."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.state_dir = Path(self._tmp.name) / "state"
        self.store = QueueStore(self.state_dir)
        self._procs: list[subprocess.Popen[str]] = []

    def tearDown(self) -> None:
        for proc in self._procs:
            if proc.poll() is None:
                proc.kill()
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
            cwd=str(_REPO_ROOT),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        self._procs.append(proc)
        return proc

    def test_round_trip_and_bak(self) -> None:
        with self.store.locked():
            initial = self.store.load()
            self.assertEqual(initial, QueueState())
            self.assertIsNone(self.store.recovered)
            self.assertFalse(self.store.errors_path.exists())

            s1 = QueueState(
                next_seq=2,
                requests=[_make_request("q1", 1)],
                tombstones=[Tombstone(id="q0", reason="done", at=1_800_000_000.0)],
            )
            self.store.save(s1)
            self.assertTrue(self.store.json_path.is_file())
            self.assertFalse(self.store.bak_path.exists())

            loaded1 = self.store.load()
            self.assertEqual(loaded1, s1)
            self.assertIsNone(self.store.recovered)

            s2 = QueueState(
                next_seq=3,
                requests=[_make_request("q1", 1), _make_request("q2", 2)],
            )
            self.store.save(s2)
            self.assertTrue(self.store.bak_path.is_file())

            loaded2 = self.store.load()
            self.assertEqual(loaded2, s2)
            self.assertIsNone(self.store.recovered)

            # Verify .bak holds the state before the last save (s1).
            self.store.json_path.write_text("{corrupt", encoding="utf-8")
            from_bak = self.store.load()
            self.assertEqual(from_bak, s1)
            self.assertEqual(self.store.recovered, "bak")

            # Verify save does not copy a bad queue.json over a good .bak.
            s3 = QueueState(next_seq=4, requests=[_make_request("q3", 3)])
            self.store.save(s3)
            self.store.json_path.write_text("bad again", encoding="utf-8")
            still_s1 = self.store.load()
            self.assertEqual(still_s1, s1)
            self.assertEqual(self.store.recovered, "bak")

    def test_bad_json_uses_bak_and_logs_one_line(self) -> None:
        s1 = QueueState(next_seq=10, requests=[_make_request("q9", 9)])
        s2 = QueueState(next_seq=11, requests=[_make_request("q10", 10)])
        with self.store.locked():
            self.store.save(s1)
            self.store.save(s2)
            self.store.json_path.write_text("not valid json\n", encoding="utf-8")

            loaded = self.store.load()
            self.assertEqual(loaded, s1)
            self.assertEqual(self.store.recovered, "bak")

        log_lines = self.store.errors_path.read_text(encoding="utf-8").splitlines()
        self.assertEqual(len(log_lines), 1)
        ts_text, message = log_lines[0].split(" ", 1)
        parse_iso(ts_text)
        self.assertEqual(message, "queue.json bad; used queue.json.bak")

    def test_both_bad_empty_recovery_and_epoch_increment(self) -> None:
        self.store.json_path.write_text("bad json", encoding="utf-8")
        self.store.bak_path.write_text("bad bak", encoding="utf-8")

        with self.store.locked():
            s1 = self.store.load()
            self.assertEqual(self.store.recovered, "reset")
            self.assertEqual(s1.reset_epoch, 1)
            self.assertEqual(s1.next_seq, 1)
            self.assertEqual(s1.requests, [])
            self.assertEqual(self.store.epoch_path.read_text(encoding="utf-8").strip(), "1")

            s2 = self.store.load()
            self.assertEqual(self.store.recovered, "reset")
            self.assertEqual(s2.reset_epoch, 2)
            self.assertEqual(s2.next_seq, 1)
            self.assertEqual(s2.requests, [])
            self.assertEqual(self.store.epoch_path.read_text(encoding="utf-8").strip(), "2")

        log_lines = self.store.errors_path.read_text(encoding="utf-8").splitlines()
        self.assertEqual(len(log_lines), 2)

    def test_both_bad_rebuilds_busy_slots_and_computes_next_seq(self) -> None:
        hist = History(self.state_dir)
        hist.append({"id": "q20", "seq": 20, "label": "old"})

        box_dir = self.state_dir / "worker-01"
        start_ts = 1_800_000_123.0
        common_info = {
            "pid": 4321,
            "pid_start": 998877,
            "id": "q40",
            "seq": 40,
            "agent": "agent-bench",
            "kind": "exclusive",
            "label": "thermal",
            "box": "worker-01",
            "est_s": 1800,
            "hard_s": 2400,
            "allow_io": 1,
            "start": "2026-12-14 10:00:00",
            "start_ts": start_ts,
            "cwd": "/tmp/bench",
            "cmd": "run_bench --fast",
        }
        write_slot_info(box_dir, 1, common_info)
        write_slot_info(box_dir, 2, common_info)
        # Slot 3 has a higher seq but its lock is free.
        write_slot_info(box_dir, 3, {"id": "q55", "seq": 55, "agent": "agent-dead"})
        # Slot 4 is a legacy job without an id key.
        write_slot_info(box_dir, 4, {"pid": 7777, "kind": "shared", "label": "legacy"})

        lock1 = slot_lock_path(box_dir, 1)
        lock2 = slot_lock_path(box_dir, 2)
        lock4 = slot_lock_path(box_dir, 4)

        holder_code = (
            "from pathlib import Path\n"
            "import sys, time\n"
            "from boxq.liveness import take_lock\n"
            "fds = []\n"
            "for arg in sys.argv[1:]:\n"
            "    fd = take_lock(Path(arg))\n"
            "    assert fd is not None\n"
            "    fds.append(fd)\n"
            "print('LOCKED', flush=True)\n"
            "time.sleep(60)\n"
        )
        proc = self._spawn(
            [sys.executable, "-c", holder_code, str(lock1), str(lock2), str(lock4)]
        )
        assert proc.stdout is not None
        ready, _, _ = select.select([proc.stdout], [], [], 5.0)
        self.assertTrue(ready, "child did not acquire slot locks")
        self.assertEqual(proc.stdout.readline().strip(), "LOCKED")

        self.store.json_path.write_text("bad", encoding="utf-8")
        self.store.bak_path.write_text("bad", encoding="utf-8")

        with self.store.locked():
            state = self.store.load()
            self.assertEqual(self.store.recovered, "reset")
            self.assertEqual(state.reset_epoch, 1)
            self.assertEqual(state.next_seq, 56)
            self.assertEqual(len(state.requests), 1)

            req = state.requests[0]
            self.assertEqual(req.id, "q40")
            self.assertEqual(req.seq, 40)
            self.assertEqual(req.state, "running")
            self.assertEqual(req.slots, 2)
            self.assertEqual(req.box, "worker-01")
            self.assertEqual(req.target, Target(boxes=["worker-01"]))
            self.assertEqual(req.agent, "agent-bench")
            self.assertEqual(req.kind, "exclusive")
            self.assertEqual(req.label, "thermal")
            self.assertEqual(req.est_s, 1800)
            self.assertEqual(req.hard_s, 2400)
            self.assertTrue(req.allow_io)
            self.assertEqual(req.pid, 4321)
            self.assertEqual(req.pid_start, 998877)
            self.assertEqual(req.cwd, "/tmp/bench")
            self.assertEqual(req.cmd, "run_bench --fast")
            self.assertEqual(req.started, start_ts)

            # History max_seq above all slot info files wins on the next recovery.
            hist.append({"id": "q100", "seq": 100})
            state2 = self.store.load()
            self.assertEqual(self.store.recovered, "reset")
            self.assertEqual(state2.reset_epoch, 2)
            self.assertEqual(state2.next_seq, 101)
            self.assertEqual(len(state2.requests), 1)

            # Rebuilt state must save and load cleanly.
            self.store.save(state2)
            reloaded = self.store.load()
            self.assertIsNone(self.store.recovered)
            self.assertEqual(len(reloaded.requests), 1)
            self.assertEqual(reloaded.requests[0].id, "q40")

    def test_recovery_minimal_slot_info_defaults(self) -> None:
        box_dir = self.state_dir / "macos-01"
        write_slot_info(box_dir, 1, {"id": "q9"})
        lock1 = slot_lock_path(box_dir, 1)

        holder_code = (
            "from pathlib import Path\n"
            "import sys, time\n"
            "from boxq.liveness import take_lock\n"
            "fd = take_lock(Path(sys.argv[1]))\n"
            "assert fd is not None\n"
            "print('LOCKED', flush=True)\n"
            "time.sleep(60)\n"
        )
        proc = self._spawn([sys.executable, "-c", holder_code, str(lock1)])
        assert proc.stdout is not None
        ready, _, _ = select.select([proc.stdout], [], [], 5.0)
        self.assertTrue(ready, "child did not acquire slot lock")
        self.assertEqual(proc.stdout.readline().strip(), "LOCKED")

        self.store.json_path.write_text("bad", encoding="utf-8")
        self.store.bak_path.write_text("bad", encoding="utf-8")

        with self.store.locked():
            state = self.store.load()
            self.assertEqual(self.store.recovered, "reset")
            self.assertEqual(state.next_seq, 10)
            self.assertEqual(len(state.requests), 1)
            req = state.requests[0]
            self.assertEqual(req.id, "q9")
            self.assertEqual(req.seq, 9)
            self.assertEqual(req.state, "running")
            self.assertEqual(req.kind, "shared")
            self.assertEqual(req.slots, 1)
            self.assertEqual(req.box, "macos-01")
            self.assertEqual(req.target, Target(boxes=["macos-01"]))
            self.assertGreater(req.est_s, 0)
            self.assertGreaterEqual(req.hard_s, req.est_s)
            self.store.save(state)
            self.assertEqual(len(self.store.load().requests), 1)

    def test_atomic_save_survives_sigkill(self) -> None:
        large_cmd = "x" * 1024
        requests = [
            _make_request(f"q{i}", i, cmd=f"{large_cmd}-{i}")
            for i in range(1, 101)
        ]
        seed = QueueState(next_seq=101, requests=requests)
        with self.store.locked():
            self.store.save(seed)

        writer_code = (
            "from pathlib import Path\n"
            "import sys\n"
            "from boxq.store import QueueStore\n"
            "store = QueueStore(Path(sys.argv[1]))\n"
            "first = True\n"
            "while True:\n"
            "    with store.locked():\n"
            "        state = store.load()\n"
            "        state.next_seq += 1\n"
            "        store.save(state)\n"
            "    if first:\n"
            "        print('READY', flush=True)\n"
            "        first = False\n"
        )

        rng = random.Random(20261214)
        for _ in range(20):
            proc = self._spawn(
                [sys.executable, "-c", writer_code, str(self.state_dir)]
            )
            assert proc.stdout is not None
            ready, _, _ = select.select([proc.stdout], [], [], 10.0)
            self.assertTrue(ready, "writer child did not complete first save")
            self.assertEqual(proc.stdout.readline().strip(), "READY")

            time.sleep(rng.uniform(0.001, 0.025))
            proc.kill()
            proc.wait(timeout=5)

            with self.store.locked():
                loaded = self.store.load()
                self.assertIn(self.store.recovered, (None, "bak"))
                self.assertEqual(len(loaded.requests), 100)
                self.assertGreaterEqual(loaded.next_seq, 101)

    def test_lock_enforcement_and_not_reentrant(self) -> None:
        self.assertFalse(self.store.exclusive)

        with self.assertRaises(RuntimeError):
            self.store.load()
        with self.assertRaises(RuntimeError):
            self.store.save(QueueState())

        with self.store.locked(exclusive=False):
            self.assertFalse(self.store.exclusive)
            self.assertEqual(self.store.load(), QueueState())
            with self.assertRaises(RuntimeError):
                self.store.save(QueueState())
            with self.assertRaises(RuntimeError):
                with self.store.locked():
                    pass

        with self.store.locked(exclusive=True):
            self.assertTrue(self.store.exclusive)
            with self.assertRaises(RuntimeError):
                with self.store.locked(exclusive=False):
                    pass
            self.store.save(QueueState(next_seq=5))

        self.assertFalse(self.store.exclusive)

    def test_two_processes_add_100_unique_requests(self) -> None:
        worker_code = (
            "from pathlib import Path\n"
            "import sys\n"
            "from boxq.model import Request, Target\n"
            "from boxq.store import QueueStore\n"
            "store = QueueStore(Path(sys.argv[1]))\n"
            "worker = sys.argv[2]\n"
            "for i in range(50):\n"
            "    with store.locked():\n"
            "        state = store.load()\n"
            "        req_id, seq = state.new_id()\n"
            "        ts = 1800000000.0 + seq\n"
            "        req = Request(\n"
            "            id=req_id,\n"
            "            seq=seq,\n"
            "            agent=f'worker-{worker}',\n"
            "            label=f'item-{i}',\n"
            "            kind='shared',\n"
            "            slots=1,\n"
            "            est_s=600,\n"
            "            hard_s=1200,\n"
            "            target=Target(boxes=['worker-01']),\n"
            "            pid=100,\n"
            "            pid_start=200,\n"
            "            cwd='/tmp',\n"
            "            cmd='echo ok',\n"
            "            submitted=ts,\n"
            "            heartbeat=ts,\n"
            "        )\n"
            "        state.requests.append(req)\n"
            "        store.save(state)\n"
        )

        p1 = self._spawn([sys.executable, "-c", worker_code, str(self.state_dir), "1"])
        p2 = self._spawn([sys.executable, "-c", worker_code, str(self.state_dir), "2"])

        for proc in (p1, p2):
            stdout, stderr = proc.communicate(timeout=60)
            self.assertEqual(proc.returncode, 0, msg=f"{stdout}\n{stderr}")

        with self.store.locked(exclusive=False):
            final_state = self.store.load()
            self.assertIsNone(self.store.recovered)

        self.assertEqual(len(final_state.requests), 100)
        ids = {req.id for req in final_state.requests}
        seqs = {req.seq for req in final_state.requests}
        self.assertEqual(len(ids), 100)
        self.assertEqual(len(seqs), 100)
        self.assertEqual(final_state.next_seq, 101)

    def test_log_error(self) -> None:
        self.store.log_error("first problem\nsecond part")
        lines = self.store.errors_path.read_text(encoding="utf-8").splitlines()
        self.assertEqual(len(lines), 1)
        ts_text, text = lines[0].split(" ", 1)
        parse_iso(ts_text)
        self.assertEqual(text, "first problem second part")


if __name__ == "__main__":
    unittest.main()
