"""Unit tests for boxq.liveness."""

from __future__ import annotations

import os
from pathlib import Path
import select
import subprocess
import sys
import tempfile
import time
import unittest

from boxq.liveness import (
    lock_busy,
    pid_alive,
    pid_start,
    pid_state,
    read_slot_info,
    read_stat,
    release_lock,
    remove_slot_info,
    slot_busy,
    slot_lock_path,
    take_lock,
    write_slot_info,
)


class TestLiveness(unittest.TestCase):
    """Tests for process liveness, slot locks, and slot info files."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self._tmp.name)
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
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        self._procs.append(proc)
        return proc

    def test_pid_alive_self_and_reused_pid(self) -> None:
        my_pid = os.getpid()
        start = pid_start(my_pid)
        self.assertIsNotNone(start)
        assert start is not None
        self.assertTrue(pid_alive(my_pid, start))
        self.assertTrue(pid_alive(my_pid, None))
        # Right pid with a wrong start time simulates pid reuse.
        self.assertFalse(pid_alive(my_pid, start + 1))

    def test_pid_alive_zombie_and_dead_child(self) -> None:
        proc = self._spawn([sys.executable, "-c", "pass"])
        deadline = time.monotonic() + 5.0
        state = None
        while time.monotonic() < deadline:
            state = pid_state(proc.pid)
            if state == "Z":
                break
            time.sleep(0.01)

        self.assertEqual(state, "Z")
        self.assertFalse(pid_alive(proc.pid, None))
        self.assertFalse(pid_alive(proc.pid, pid_start(proc.pid)))

        proc.wait(timeout=5)
        self.assertIsNone(read_stat(proc.pid))
        self.assertFalse(pid_alive(proc.pid, None))

    def test_fake_proc_stat_with_spaces_and_parens(self) -> None:
        proc_dir = self.tmp_dir / "proc"
        pdir = proc_dir / "4242"
        pdir.mkdir(parents=True)
        # Fields 3..22 after ')': 19 dummy fields then starttime 987654321 at index 19.
        after_fields = ["S"] + ["0"] * 18 + ["987654321", "100", "200"]
        (pdir / "stat").write_text(
            f"4242 (my (odd) cmd name) {' '.join(after_fields)}\n",
            encoding="utf-8",
        )

        self.assertEqual(read_stat(4242, proc=str(proc_dir)), ("S", 987654321))
        self.assertEqual(pid_state(4242, proc=str(proc_dir)), "S")
        self.assertEqual(pid_start(4242, proc=str(proc_dir)), 987654321)
        self.assertTrue(pid_alive(4242, 987654321, proc=str(proc_dir)))
        self.assertFalse(pid_alive(4242, 111111111, proc=str(proc_dir)))

        # Dead state X must return False.
        x_fields = ["X"] + ["0"] * 18 + ["987654321"]
        (pdir / "stat").write_text(
            f"4242 (dead) {' '.join(x_fields)}\n",
            encoding="utf-8",
        )
        self.assertFalse(pid_alive(4242, 987654321, proc=str(proc_dir)))

    def test_lock_busy_and_kill_child(self) -> None:
        box_dir = self.tmp_dir / "worker-01"
        lock_path = slot_lock_path(box_dir, 1)
        self.assertFalse(lock_busy(lock_path))
        self.assertFalse(slot_busy(box_dir, 1))

        repo_root = Path(__file__).resolve().parent.parent
        child_code = (
            "from pathlib import Path\n"
            "import sys, time\n"
            "sys.path.insert(0, sys.argv[1])\n"
            "from boxq.liveness import take_lock\n"
            "fd = take_lock(Path(sys.argv[2]))\n"
            "assert fd is not None\n"
            "print('LOCKED', flush=True)\n"
            "time.sleep(30)\n"
        )
        proc = self._spawn(
            [sys.executable, "-c", child_code, str(repo_root), str(lock_path)]
        )
        assert proc.stdout is not None
        ready, _, _ = select.select([proc.stdout], [], [], 5.0)
        self.assertTrue(ready, "child did not acquire lock in time")
        line = proc.stdout.readline().strip()
        self.assertEqual(line, "LOCKED")

        self.assertTrue(lock_busy(lock_path))
        self.assertTrue(slot_busy(box_dir, 1))
        self.assertIsNone(take_lock(lock_path))

        # Kill child with SIGKILL; the kernel releases the flock at once.
        proc.kill()
        proc.wait(timeout=5)
        self.assertFalse(lock_busy(lock_path))
        self.assertFalse(slot_busy(box_dir, 1))

    def test_take_lock_twice_in_same_process(self) -> None:
        lock_path = self.tmp_dir / "box" / "slot2.lock"
        fd1 = take_lock(lock_path)
        self.assertIsNotNone(fd1)
        assert fd1 is not None
        try:
            self.assertFalse(os.get_inheritable(fd1))
            self.assertTrue(lock_busy(lock_path))
            fd2 = take_lock(lock_path)
            self.assertIsNone(fd2)
        finally:
            release_lock(fd1)

        self.assertFalse(lock_busy(lock_path))
        # Double release must not raise.
        release_lock(fd1)

    def test_slot_info_round_trip_and_remove(self) -> None:
        box_dir = self.tmp_dir / "macos-01"
        self.assertEqual(read_slot_info(box_dir, 1), {})
        remove_slot_info(box_dir, 1)

        write_slot_info(
            box_dir,
            1,
            {
                "id": "q42",
                "pid": 12345,
                "cmd": "FOO=1 BAR=2\necho hi",
                "label": "line1\r\nline2",
            },
        )
        raw_lines = (box_dir / "slot1.info").read_text(encoding="utf-8").splitlines()
        self.assertEqual(
            raw_lines,
            [
                "id=q42",
                "pid=12345",
                "cmd=FOO=1 BAR=2 echo hi",
                "label=line1 line2",
            ],
        )
        self.assertEqual(
            read_slot_info(box_dir, 1),
            {
                "id": "q42",
                "pid": "12345",
                "cmd": "FOO=1 BAR=2 echo hi",
                "label": "line1 line2",
            },
        )

        remove_slot_info(box_dir, 1)
        self.assertEqual(read_slot_info(box_dir, 1), {})


if __name__ == "__main__":
    unittest.main()
