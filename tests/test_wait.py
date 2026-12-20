"""Unit tests for Waiter, Started, status lines, and lock start logic."""

from __future__ import annotations

import io
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
import unittest

from boxq.cli import RunArgs
from boxq.clock import FakeClock, hhmm, iso
from boxq.config import (
    BoxConfig,
    load_boxes,
    load_queue_config,
    set_box_keys,
)
from boxq.errors import BoxError, EX_CANCELLED, EX_REFUSED
from boxq.liveness import (
    lock_busy,
    pid_start,
    read_slot_info,
    release_lock,
    remove_slot_info,
    slot_busy,
    slot_lock_path,
)
from boxq.model import Request, Tombstone
from boxq.runner import Started, Waiter, _box_mode_text, submit, validate
from boxq.store import QueueStore

_LOCK_HOLD_SCRIPT = """
import fcntl
import os
import sys

path = sys.argv[1]
os.makedirs(os.path.dirname(path), exist_ok=True)
fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o664)
fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
sys.stdout.write("LOCKED\\n")
sys.stdout.flush()
sys.stdin.read()
"""

_SLOT_BUSY_CHECK_SCRIPT = """
import pathlib
import sys
from boxq.liveness import slot_busy

bdir = pathlib.Path(sys.argv[1])
slot_num = int(sys.argv[2])
sys.exit(0 if slot_busy(bdir, slot_num) else 1)
"""


class WaitTestCase(unittest.TestCase):
    """Base test helper with temporary config and state folders."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        root = Path(self._tmp.name)
        self.conf_dir = root / "conf"
        self.state_dir = root / "state"
        self.conf_dir.mkdir(parents=True)
        self.state_dir.mkdir(parents=True)
        self.store = QueueStore(self.state_dir)
        self.pid = os.getpid()
        pstart = pid_start(self.pid)
        assert pstart is not None
        self.pid_start = pstart
        self._held_fds: list[int] = []
        self._procs: list[subprocess.Popen[str]] = []
        self.addCleanup(self._cleanup_resources)

    def _cleanup_resources(self) -> None:
        for fd in self._held_fds:
            release_lock(fd)
        self._held_fds.clear()
        for proc in self._procs:
            if proc.poll() is None:
                proc.kill()
                try:
                    proc.wait(timeout=5.0)
                except subprocess.TimeoutExpired:
                    pass
            if proc.stdin is not None:
                proc.stdin.close()
            if proc.stdout is not None:
                proc.stdout.close()
        self._procs.clear()

    def _track_started(self, started: Started) -> Started:
        self._held_fds.extend(started.fds)
        return started

    def _write_box(
        self,
        name: str,
        *,
        cls: str | None = None,
        slots: int = 2,
        mode: str = "shared",
        mode_until: str = "",
        mode_note: str = "",
        light_max: int = 2,
    ) -> None:
        box_cls = name if cls is None else cls
        lines = [
            f"ssh={name}",
            f"hosts={name}",
            f"class={box_cls}",
            f"slots={slots}",
            f"mode={mode}",
            f"light_max={light_max}",
            "transport=local",
        ]
        if mode_until:
            lines.append(f"mode_until={mode_until}")
        if mode_note:
            lines.append(f"mode_note={mode_note}")
        (self.conf_dir / f"{name}.conf").write_text(
            "\n".join(lines) + "\n", encoding="utf-8"
        )

    def _submit(
        self,
        target: str,
        *,
        clock: FakeClock,
        kind: str = "shared",
        est_text: str = "30m",
        wait_text: str | None = "2h",
        label: str = "job",
        agent: str = "agent-a",
        allow_io: bool = False,
        cmd: str = "echo ok",
    ) -> Request:
        boxes = load_boxes(self.conf_dir)
        qconf = load_queue_config(self.conf_dir)
        args = RunArgs(
            positional=target,
            any_list=None,
            tags=[],
            kind=kind,
            est_text=est_text,
            wait_text=wait_text,
            label=label,
            prefer=None,
            allow_io=allow_io,
            settle_text=None,
            agent=agent,
            push=[],
            pull=[],
            cmd=cmd,
        )
        v = validate(args, boxes, qconf)
        return submit(
            store=self.store,
            boxes=boxes,
            qconf=qconf,
            v=v,
            args=args,
            agent=agent,
            clock=clock,
            pid=self.pid,
            pid_start=self.pid_start,
            cwd="/tmp/work",
            state_dir=self.state_dir,
        )

    def _spawn_lock_holder(self, lock_path: Path) -> subprocess.Popen[str]:
        proc = subprocess.Popen(
            [sys.executable, "-c", _LOCK_HOLD_SCRIPT, str(lock_path)],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
        )
        self._procs.append(proc)
        assert proc.stdout is not None
        line = proc.stdout.readline()
        self.assertEqual(line.strip(), "LOCKED")
        return proc

    def _kill_proc(self, proc: subprocess.Popen[str]) -> None:
        proc.kill()
        proc.wait(timeout=5.0)


class TestWaitStartAndLocks(WaitTestCase):
    """Tests for immediate start, locks, slot info, and multi-waiter exclusion."""

    def test_free_box_starts_immediately_and_writes_slot_info(self) -> None:
        self._write_box("b1", slots=2, mode="shared")
        clock = FakeClock(start=1_800_000_000.0)
        long_cmd = "echo " + ("x" * 350)
        req = self._submit(
            "b1",
            clock=clock,
            est_text="30m",
            wait_text="0",
            label="build-1",
            cmd=long_cmd,
        )
        err = io.StringIO()
        waiter = Waiter(
            self.store, self.conf_dir, self.state_dir, req, clock, err=err, pass_s=0.01
        )
        started = waiter.pass_once()
        self.assertIsNotNone(started)
        assert started is not None
        self._track_started(started)

        self.assertEqual(started.box.name, "b1")
        self.assertEqual(started.slots, [1])
        self.assertEqual(len(started.fds), 1)
        self.assertEqual(started.request.state, "running")
        self.assertEqual(started.request.box, "b1")
        self.assertEqual(started.request.slots, 1)

        bdir = self.state_dir / "b1"
        self.assertTrue(slot_busy(bdir, 1))
        self.assertFalse(slot_busy(bdir, 2))

        child = subprocess.run(
            [sys.executable, "-c", _SLOT_BUSY_CHECK_SCRIPT, str(bdir), "1"],
            timeout=5.0,
            check=False,
        )
        self.assertEqual(child.returncode, 0)

        info = read_slot_info(bdir, 1)
        expected_keys = {
            "pid",
            "pid_start",
            "id",
            "seq",
            "agent",
            "kind",
            "label",
            "box",
            "est_s",
            "hard_s",
            "allow_io",
            "start",
            "start_ts",
            "cwd",
            "cmd",
        }
        self.assertEqual(set(info.keys()), expected_keys)
        self.assertEqual(info["id"], req.id)
        self.assertEqual(info["seq"], str(req.seq))
        self.assertEqual(info["agent"], "agent-a")
        self.assertEqual(info["kind"], "shared")
        self.assertEqual(info["label"], "build-1")
        self.assertEqual(info["box"], "b1")
        self.assertEqual(info["est_s"], "1800")
        self.assertEqual(info["hard_s"], str(req.hard_s))
        self.assertEqual(info["allow_io"], "0")
        self.assertEqual(info["cwd"], "/tmp/work")
        self.assertEqual(len(info["cmd"]), 300)
        self.assertAlmostEqual(float(info["start_ts"]), clock.now(), places=3)

        with self.store.locked(exclusive=False):
            saved = self.store.load()
        stored_req = saved.find(req.id)
        self.assertIsNotNone(stored_req)
        assert stored_req is not None
        self.assertEqual(stored_req.state, "running")
        self.assertEqual(stored_req.box, "b1")
        self.assertEqual(stored_req.slots, 1)
        self.assertEqual(err.getvalue(), "")

    def test_two_waiters_on_one_slot_box(self) -> None:
        self._write_box("b1", slots=1, mode="shared")
        clock = FakeClock(start=1_800_000_000.0)
        req1 = self._submit("b1", clock=clock, agent="agent-a", wait_text="2h")
        req2 = self._submit("b1", clock=clock, agent="agent-b", wait_text="2h")

        w1 = Waiter(
            self.store,
            self.conf_dir,
            self.state_dir,
            req1,
            clock,
            err=io.StringIO(),
            pass_s=0.01,
        )
        w2 = Waiter(
            self.store,
            self.conf_dir,
            self.state_dir,
            req2,
            clock,
            err=io.StringIO(),
            pass_s=0.01,
        )

        # Even if w2 runs first, scheduler order picks req1 before req2.
        self.assertIsNone(w2.pass_once())

        started1 = w1.pass_once()
        self.assertIsNotNone(started1)
        assert started1 is not None
        self.assertEqual(started1.slots, [1])

        # Second waiter must stay queued while req1 holds slot 1.
        self.assertIsNone(w2.pass_once())

        # Release req1 locks and remove req1 from queue.json.
        bdir = self.state_dir / "b1"
        with self.store.locked(exclusive=True):
            state = self.store.load()
            state.requests = [r for r in state.requests if r.id != req1.id]
            self.store.save(state)
            remove_slot_info(bdir, 1)
            for fd in started1.fds:
                release_lock(fd)

        started2 = w2.pass_once()
        self.assertIsNotNone(started2)
        assert started2 is not None
        self._track_started(started2)
        self.assertEqual(started2.request.id, req2.id)
        self.assertEqual(started2.slots, [1])
        self.assertTrue(slot_busy(bdir, 1))

    def test_exclusive_waits_for_foreign_slot_then_takes_all_locks(self) -> None:
        self._write_box("b1", slots=2, mode="shared", light_max=2)
        (self.conf_dir / "queue.conf").write_text("copy_max=2\n", encoding="utf-8")
        clock = FakeClock(start=1_800_000_000.0)
        bdir = self.state_dir / "b1"

        holder = self._spawn_lock_holder(slot_lock_path(bdir, 1))
        req = self._submit(
            "b1", clock=clock, kind="exclusive", allow_io=False, wait_text="2h"
        )
        waiter = Waiter(
            self.store,
            self.conf_dir,
            self.state_dir,
            req,
            clock,
            err=io.StringIO(),
            pass_s=0.01,
        )

        self.assertIsNone(waiter.pass_once())
        self.assertFalse(slot_busy(bdir, 2))
        self.assertFalse(lock_busy(bdir / "light.lock.1"))
        self.assertFalse(lock_busy(bdir / "copy.lock.1"))

        self._kill_proc(holder)

        started = waiter.pass_once()
        self.assertIsNotNone(started)
        assert started is not None
        self._track_started(started)
        self.assertEqual(started.slots, [1, 2])
        # 2 slots + 2 light locks + 2 copy locks = 6 fds.
        self.assertEqual(len(started.fds), 6)
        self.assertTrue(slot_busy(bdir, 1))
        self.assertTrue(slot_busy(bdir, 2))
        self.assertTrue(lock_busy(bdir / "light.lock.1"))
        self.assertTrue(lock_busy(bdir / "light.lock.2"))
        self.assertTrue(lock_busy(bdir / "copy.lock.1"))
        self.assertTrue(lock_busy(bdir / "copy.lock.2"))
        self.assertEqual(read_slot_info(bdir, 1)["allow_io"], "0")
        self.assertEqual(read_slot_info(bdir, 2)["id"], req.id)

    def test_exclusive_rolls_back_slots_when_light_lock_is_busy(self) -> None:
        self._write_box("b1", slots=2, mode="shared", light_max=2)
        (self.conf_dir / "queue.conf").write_text("copy_max=2\n", encoding="utf-8")
        clock = FakeClock(start=1_800_000_000.0)
        bdir = self.state_dir / "b1"

        holder = self._spawn_lock_holder(bdir / "light.lock.1")
        req = self._submit(
            "b1", clock=clock, kind="exclusive", allow_io=False, wait_text="2h"
        )
        err = io.StringIO()
        waiter = Waiter(
            self.store, self.conf_dir, self.state_dir, req, clock, err=err, pass_s=0.01
        )

        self.assertIsNone(waiter.pass_once())
        # Slot locks taken before the busy light lock must be released.
        self.assertFalse(slot_busy(bdir, 1))
        self.assertFalse(slot_busy(bdir, 2))

        waiter._maybe_print_status()
        self.assertIn("slot busy (foreign process)", err.getvalue())

        self._kill_proc(holder)

        started = waiter.pass_once()
        self.assertIsNotNone(started)
        assert started is not None
        self._track_started(started)
        self.assertEqual(len(started.fds), 6)

    def test_exclusive_allow_io_skips_light_and_copy_locks(self) -> None:
        self._write_box("b1", slots=2, mode="shared", light_max=2)
        (self.conf_dir / "queue.conf").write_text("copy_max=2\n", encoding="utf-8")
        clock = FakeClock(start=1_800_000_000.0)
        bdir = self.state_dir / "b1"

        # Even with a busy light lock, allow_io=True starts and takes only slots.
        self._spawn_lock_holder(bdir / "light.lock.1")
        req = self._submit(
            "b1", clock=clock, kind="exclusive", allow_io=True, wait_text="0"
        )
        waiter = Waiter(
            self.store,
            self.conf_dir,
            self.state_dir,
            req,
            clock,
            err=io.StringIO(),
            pass_s=0.01,
        )

        started = waiter.pass_once()
        self.assertIsNotNone(started)
        assert started is not None
        self._track_started(started)
        self.assertEqual(started.slots, [1, 2])
        self.assertEqual(len(started.fds), 2)
        self.assertTrue(slot_busy(bdir, 1))
        self.assertTrue(slot_busy(bdir, 2))
        self.assertFalse(lock_busy(bdir / "light.lock.2"))
        self.assertFalse(lock_busy(bdir / "copy.lock.1"))
        self.assertFalse(lock_busy(bdir / "copy.lock.2"))
        self.assertEqual(read_slot_info(bdir, 1)["allow_io"], "1")


class TestWaitModesExpiryAndRecovery(WaitTestCase):
    """Tests for wait expiry, modes, tombstones, resets, edits, and withdraw."""

    def test_wait_zero_on_held_off_exclusive_only_and_busy_box(self) -> None:
        clock = FakeClock(start=1_800_000_000.0)
        self._write_box("b1", slots=1, mode="hold")

        # Hold mode with --wait 0.
        req_hold = self._submit("b1", clock=clock, wait_text="0")
        w_hold = Waiter(
            self.store,
            self.conf_dir,
            self.state_dir,
            req_hold,
            clock,
            err=io.StringIO(),
            pass_s=0.01,
        )
        with self.assertRaises(BoxError) as ctx:
            w_hold.pass_once()
        self.assertEqual(ctx.exception.code, EX_REFUSED)
        self.assertEqual(
            ctx.exception.message,
            "b1 is held by the owner; use --wait DUR to stay in the queue",
        )
        with self.store.locked(exclusive=False):
            self.assertIsNone(self.store.load().find(req_hold.id))

        # Off mode with --wait 0.
        set_box_keys(self.conf_dir, "b1", mode="off")
        req_off = self._submit("b1", clock=clock, wait_text="0")
        w_off = Waiter(
            self.store,
            self.conf_dir,
            self.state_dir,
            req_off,
            clock,
            err=io.StringIO(),
            pass_s=0.01,
        )
        with self.assertRaises(BoxError) as ctx:
            w_off.pass_once()
        self.assertEqual(ctx.exception.code, EX_REFUSED)
        self.assertEqual(
            ctx.exception.message,
            "b1 is off (owner pause); use --wait DUR to stay in the queue",
        )

        # Exclusive-only mode for a shared request with --wait 0.
        set_box_keys(self.conf_dir, "b1", mode="exclusive-only")
        req_eo = self._submit("b1", clock=clock, kind="shared", wait_text="0")
        w_eo = Waiter(
            self.store,
            self.conf_dir,
            self.state_dir,
            req_eo,
            clock,
            err=io.StringIO(),
            pass_s=0.01,
        )
        with self.assertRaises(BoxError) as ctx:
            w_eo.pass_once()
        self.assertEqual(ctx.exception.code, EX_REFUSED)
        self.assertEqual(
            ctx.exception.message,
            "b1 takes only exclusive jobs now (mode exclusive-only)",
        )

        # Busy box in shared mode with --wait 0.
        set_box_keys(self.conf_dir, "b1", mode="shared")
        req_run = self._submit("b1", clock=clock, agent="agent-a", est_text="30m", wait_text="0")
        started = Waiter(
            self.store,
            self.conf_dir,
            self.state_dir,
            req_run,
            clock,
            err=io.StringIO(),
            pass_s=0.01,
        ).pass_once()
        self.assertIsNotNone(started)
        assert started is not None
        self._track_started(started)

        req_busy = self._submit("b1", clock=clock, agent="agent-b", est_text="10m", wait_text="0")
        w_busy = Waiter(
            self.store,
            self.conf_dir,
            self.state_dir,
            req_busy,
            clock,
            err=io.StringIO(),
            pass_s=0.01,
        )
        with self.assertRaises(BoxError) as ctx:
            w_busy.pass_once()
        self.assertEqual(ctx.exception.code, EX_REFUSED)
        expected_eta = hhmm(clock.now() + 1800)
        self.assertEqual(
            ctx.exception.message,
            f"{req_busy.id}: no free slot on b1 now; position 1, ETA {expected_eta}; "
            "use --wait DUR to stay in the queue",
        )

    def test_wait_until_expires_while_box_is_off(self) -> None:
        self._write_box("worker-01", slots=2, mode="off")
        clock = FakeClock(start=1_800_000_000.0)
        req = self._submit("worker-01", clock=clock, wait_text="2h")
        waiter = Waiter(
            self.store,
            self.conf_dir,
            self.state_dir,
            req,
            clock,
            err=io.StringIO(),
            pass_s=0.01,
        )

        self.assertIsNone(waiter.pass_once())

        clock.advance(7200)
        with self.assertRaises(BoxError) as ctx:
            waiter.pass_once()
        self.assertEqual(ctx.exception.code, EX_REFUSED)
        self.assertEqual(
            ctx.exception.message,
            f"{req.id}: the wait time (2h) ended; worker-01 is off",
        )
        with self.store.locked(exclusive=False):
            self.assertIsNone(self.store.load().find(req.id))

    def test_hold_then_off_then_shared_during_wait(self) -> None:
        self._write_box("worker-01", slots=2, mode="hold", mode_note="BIOS work")
        clock = FakeClock(start=1_800_000_000.0)
        req = self._submit("worker-01", clock=clock, wait_text="2h")
        err = io.StringIO()
        waiter = Waiter(
            self.store, self.conf_dir, self.state_dir, req, clock, err=err, pass_s=0.02
        )

        # First pass in hold mode keeps the request queued.
        self.assertIsNone(waiter.pass_once())
        waiter._maybe_print_status()
        self.assertIn("worker-01 is held by the owner (owner: BIOS work)", err.getvalue())

        # Switch to off mode, then to shared from a worker thread during wait().
        set_box_keys(self.conf_dir, "worker-01", mode="off", mode_note="BIOS work")
        self.assertIsNone(waiter.pass_once())
        waiter._maybe_print_status()
        self.assertIn("worker-01 is off (owner: BIOS work)", err.getvalue())

        def release_later() -> None:
            time.sleep(0.06)
            set_box_keys(self.conf_dir, "worker-01", mode="shared", mode_note="")

        thread = threading.Thread(target=release_later, daemon=True)
        thread.start()
        started = waiter.wait()
        thread.join(timeout=5.0)
        self._track_started(started)
        self.assertEqual(started.box.name, "worker-01")
        self.assertEqual(started.request.state, "running")

    def test_tombstone_raises_with_tombstone_code(self) -> None:
        self._write_box("b1", slots=2, mode="hold")
        clock = FakeClock(start=1_800_000_000.0)
        req = self._submit("b1", clock=clock, wait_text="2h")
        waiter = Waiter(
            self.store,
            self.conf_dir,
            self.state_dir,
            req,
            clock,
            err=io.StringIO(),
            pass_s=0.01,
        )
        self.assertIsNone(waiter.pass_once())

        with self.store.locked(exclusive=True):
            state = self.store.load()
            state.requests = [r for r in state.requests if r.id != req.id]
            state.tombstones.append(
                Tombstone(
                    id=req.id,
                    reason="cancelled by owner",
                    at=clock.now(),
                    code=EX_CANCELLED,
                )
            )
            self.store.save(state)

        with self.assertRaises(BoxError) as ctx:
            waiter.pass_once()
        self.assertEqual(ctx.exception.code, EX_CANCELLED)
        self.assertEqual(ctx.exception.message, f"{req.id}: cancelled by owner")

    def test_reset_restores_request_and_owner_removal_gives_75(self) -> None:
        self._write_box("b1", slots=2, mode="hold")
        clock = FakeClock(start=1_800_000_000.0)
        req = self._submit("b1", clock=clock, wait_text="2h")
        err = io.StringIO()
        waiter = Waiter(
            self.store, self.conf_dir, self.state_dir, req, clock, err=err, pass_s=0.01
        )

        # Pass 1 records reset_epoch == 0.
        self.assertIsNone(waiter.pass_once())

        # Corrupt both queue.json and queue.json.bak between passes.
        self.store.json_path.write_text("{corrupt", encoding="utf-8")
        self.store.bak_path.write_text("{also corrupt", encoding="utf-8")

        # Pass 2 detects reset_epoch change and puts the request back with same seq.
        self.assertIsNone(waiter.pass_once())
        self.assertIn(
            f"box: {req.id} queue state was reset; the request is back in the queue",
            err.getvalue(),
        )
        with self.store.locked(exclusive=False):
            state = self.store.load()
        self.assertEqual(state.reset_epoch, 1)
        restored = state.find(req.id)
        self.assertIsNotNone(restored)
        assert restored is not None
        self.assertEqual(restored.seq, req.seq)
        self.assertGreater(state.next_seq, req.seq)

        # Remove the request without an epoch change (owner removal, no tombstone).
        with self.store.locked(exclusive=True):
            state = self.store.load()
            state.requests = [r for r in state.requests if r.id != req.id]
            self.store.save(state)

        with self.assertRaises(BoxError) as ctx:
            waiter.pass_once()
        self.assertEqual(ctx.exception.code, EX_REFUSED)
        self.assertEqual(
            ctx.exception.message,
            f"{req.id}: the request was removed from the queue",
        )

    def test_owner_edits_stay_across_passes_and_reset(self) -> None:
        self._write_box("b1", slots=2, mode="hold")
        clock = FakeClock(start=1_800_000_000.0)
        req = self._submit("b1", clock=clock, wait_text="2h")
        waiter = Waiter(
            self.store,
            self.conf_dir,
            self.state_dir,
            req,
            clock,
            err=io.StringIO(),
            pass_s=0.01,
        )
        self.assertIsNone(waiter.pass_once())

        with self.store.locked(exclusive=True):
            state = self.store.load()
            stored = state.find(req.id)
            assert stored is not None
            stored.priority = 10
            self.store.save(state)

        self.assertIsNone(waiter.pass_once())
        self.assertEqual(waiter.request.priority, 10)

        with self.store.locked(exclusive=False):
            stored_after = self.store.load().find(req.id)
        assert stored_after is not None
        self.assertEqual(stored_after.priority, 10)

        # A later reset restores the edited copy with priority 10.
        self.store.json_path.write_text("bad", encoding="utf-8")
        self.store.bak_path.write_text("bad", encoding="utf-8")
        self.assertIsNone(waiter.pass_once())
        with self.store.locked(exclusive=False):
            repaired = self.store.load().find(req.id)
        assert repaired is not None
        self.assertEqual(repaired.priority, 10)

    def test_withdraw_removes_waiting_request_without_tombstone(self) -> None:
        self._write_box("b1", slots=2, mode="hold")
        clock = FakeClock(start=1_800_000_000.0)
        req1 = self._submit("b1", clock=clock, agent="agent-a", wait_text="2h")
        req2 = self._submit("b1", clock=clock, agent="agent-b", wait_text="2h")
        waiter = Waiter(
            self.store,
            self.conf_dir,
            self.state_dir,
            req1,
            clock,
            err=io.StringIO(),
            pass_s=0.01,
        )
        waiter.withdraw()

        with self.store.locked(exclusive=False):
            state = self.store.load()
        self.assertIsNone(state.find(req1.id))
        self.assertIsNotNone(state.find(req2.id))
        self.assertEqual(state.tombstones, [])

    def test_freeze_persists_for_other_requests(self) -> None:
        self._write_box("b1", slots=1, mode="shared")
        clock = FakeClock(start=1_800_000_000.0)

        # Start an active job that ends in 10 minutes (inside the 15m freeze window).
        run_req = self._submit("b1", clock=clock, agent="agent-r", est_text="10m", wait_text="0")
        started = Waiter(
            self.store,
            self.conf_dir,
            self.state_dir,
            run_req,
            clock,
            err=io.StringIO(),
            pass_s=0.01,
        ).pass_once()
        self.assertIsNotNone(started)
        assert started is not None
        self._track_started(started)

        q1 = self._submit("b1", clock=clock, agent="agent-a", est_text="30m", wait_text="2h")
        q2 = self._submit("b1", clock=clock, agent="agent-b", est_text="30m", wait_text="2h")

        # Waiter for q2 runs a pass and freezes q1 too.
        w2 = Waiter(
            self.store,
            self.conf_dir,
            self.state_dir,
            q2,
            clock,
            err=io.StringIO(),
            pass_s=0.01,
        )
        self.assertIsNone(w2.pass_once())

        with self.store.locked(exclusive=False):
            saved_q1 = self.store.load().find(q1.id)
        assert saved_q1 is not None
        self.assertTrue(saved_q1.frozen)
        self.assertEqual(saved_q1.reserved_box, "b1")

    def test_drain_change_removes_pinned_waiter_with_77(self) -> None:
        self._write_box("worker-01", slots=1, mode="shared")
        clock = FakeClock(start=1_800_000_000.0)
        bdir = self.state_dir / "worker-01"
        holder = self._spawn_lock_holder(slot_lock_path(bdir, 1))
        req = self._submit("worker-01", clock=clock, wait_text="2h")
        waiter = Waiter(
            self.store,
            self.conf_dir,
            self.state_dir,
            req,
            clock,
            err=io.StringIO(),
            pass_s=0.01,
        )

        self.assertIsNone(waiter.pass_once())

        set_box_keys(self.conf_dir, "worker-01", mode="drain", mode_note="BIOS update")
        expected_drain = (
            "worker-01 is draining for maintenance (BIOS update); "
            "it takes no new jobs; use a different box"
        )
        with self.assertRaises(BoxError) as ctx:
            waiter.pass_once()
        self.assertEqual(ctx.exception.code, EX_CANCELLED)
        self.assertTrue(ctx.exception.message.startswith(f"{req.id}: "))
        self.assertIn("is draining for maintenance", ctx.exception.message)
        self.assertEqual(ctx.exception.message, f"{req.id}: {expected_drain}")

        with self.store.locked(exclusive=False):
            state = self.store.load()
        self.assertIsNone(state.find(req.id))
        tombs = [t for t in state.tombstones if t.id == req.id]
        self.assertEqual(len(tombs), 1)
        self.assertEqual(tombs[0].code, EX_CANCELLED)
        self.assertEqual(tombs[0].reason, expected_drain)

        # Foreign job is not touched.
        self.assertIsNone(holder.poll())
        self.assertTrue(slot_busy(bdir, 1))

    def test_drain_change_keeps_class_waiter_and_starts_on_other_box(self) -> None:
        self._write_box("worker-01", cls="worker", slots=1, mode="shared")
        self._write_box("worker-02", cls="worker", slots=1, mode="shared")
        clock = FakeClock(start=1_800_000_000.0)
        req = self._submit("@worker", clock=clock, wait_text="2h")
        waiter = Waiter(
            self.store,
            self.conf_dir,
            self.state_dir,
            req,
            clock,
            err=io.StringIO(),
            pass_s=0.01,
        )

        set_box_keys(self.conf_dir, "worker-01", mode="drain", mode_note="fans")
        started = waiter.pass_once()
        self.assertIsNotNone(started)
        assert started is not None
        self._track_started(started)
        self.assertEqual(started.box.name, "worker-02")
        self.assertFalse(slot_busy(self.state_dir / "worker-01", 1))
        self.assertTrue(slot_busy(self.state_dir / "worker-02", 1))

    def test_waiter_never_starts_on_drain_box_with_free_slots(self) -> None:
        self._write_box("worker-01", cls="worker", slots=2, mode="drain")
        self._write_box("worker-02", cls="worker", slots=1, mode="shared")
        clock = FakeClock(start=1_800_000_000.0)
        bdir2 = self.state_dir / "worker-02"
        holder = self._spawn_lock_holder(slot_lock_path(bdir2, 1))
        req = self._submit("@worker", clock=clock, wait_text="2h")
        waiter = Waiter(
            self.store,
            self.conf_dir,
            self.state_dir,
            req,
            clock,
            err=io.StringIO(),
            pass_s=0.01,
        )

        # Run several passes while worker-02 is full.
        for _ in range(3):
            self.assertIsNone(waiter.pass_once())
            self.assertFalse(slot_busy(self.state_dir / "worker-01", 1))
            self.assertFalse(slot_busy(self.state_dir / "worker-01", 2))
            clock.advance(10.0)

        self._kill_proc(holder)

        started = waiter.pass_once()
        self.assertIsNotNone(started)
        assert started is not None
        self._track_started(started)
        self.assertEqual(started.box.name, "worker-02")
        self.assertEqual(started.slots, [1])
        self.assertFalse(slot_busy(self.state_dir / "worker-01", 1))
        self.assertTrue(slot_busy(bdir2, 1))

    def test_wait_drain_text_in_status_line(self) -> None:
        box_note = BoxConfig(
            name="worker-02",
            ssh="worker-02",
            hosts=["worker-02"],
            cls="worker",
            tags=[],
            mode="drain",
            mode_note="BIOS update",
        )
        box_plain = BoxConfig(
            name="worker-02",
            ssh="worker-02",
            hosts=["worker-02"],
            cls="worker",
            tags=[],
            mode="drain",
            mode_note="",
        )
        self.assertEqual(
            _box_mode_text(box_note),
            "worker-02 is draining (no new jobs) (owner: BIOS update)",
        )
        self.assertEqual(
            _box_mode_text(box_plain),
            "worker-02 is draining (no new jobs)",
        )


class TestStatusLines(WaitTestCase):
    """Tests for status line format, change detection, and periodic updates."""

    def test_first_line_eta_change_and_no_spam_before_next_update(self) -> None:
        # Set up two boxes of class worker so target is @worker.
        self._write_box("worker-01", cls="worker", slots=2, mode="shared")
        self._write_box("worker-02", cls="worker", slots=2, mode="off", mode_note="BIOS work")
        clock = FakeClock(start=1_800_000_000.0, scale=1.0)

        # Fill slot 1 on worker-01 with a 40m active job, and queue an exclusive 30m job.
        s1 = self._submit(
            "worker-01", clock=clock, agent="agent-a", est_text="40m", wait_text="0"
        )
        started_s1 = Waiter(
            self.store,
            self.conf_dir,
            self.state_dir,
            s1,
            clock,
            err=io.StringIO(),
            pass_s=0.01,
        ).pass_once()
        self.assertIsNotNone(started_s1)
        assert started_s1 is not None
        self._track_started(started_s1)

        # Exclusive request (30m) at position 1 on worker-01 (ETA t0 + 40m).
        x1 = self._submit(
            "worker-01",
            clock=clock,
            kind="exclusive",
            agent="agent-c",
            est_text="30m",
            wait_text="3h",
        )

        # Shared request (45m) for @worker at position 2 (ETA t0 + 70m = 1h10m).
        req = self._submit(
            "@worker",
            clock=clock,
            kind="shared",
            agent="agent-b",
            est_text="45m",
            wait_text="3h",
        )
        err = io.StringIO()
        waiter = Waiter(
            self.store, self.conf_dir, self.state_dir, req, clock, err=err, pass_s=0.01
        )

        self.assertIsNone(waiter.pass_once())
        waiter._maybe_print_status()

        lines = err.getvalue().splitlines()
        self.assertEqual(len(lines), 1)
        assert waiter.last_entry is not None
        assert waiter.last_entry.eta is not None
        assert waiter.last_entry.eta_latest is not None
        eta1_str = hhmm(waiter.last_entry.eta)
        latest1_str = hhmm(waiter.last_entry.eta_latest)
        expected_first = (
            f"box: {req.id} queued (shared, est 45m, target @worker); "
            f"position 2; probable box worker-01; "
            f"ETA {eta1_str} (in 1h10m), latest {latest1_str}"
        )
        self.assertEqual(lines[0], expected_first)

        # Repeat passes with no change before next update time: no new line.
        self.assertIsNone(waiter.pass_once())
        waiter._maybe_print_status()
        self.assertIsNone(waiter.pass_once())
        waiter._maybe_print_status()
        self.assertEqual(len(err.getvalue().splitlines()), 1)

        # Increase the exclusive request estimate by 20m so ETA moves later by 20m.
        with self.store.locked(exclusive=True):
            state = self.store.load()
            excl_entry = state.find(x1.id)
            assert excl_entry is not None
            excl_entry.est_s += 1200
            excl_entry.hard_s += 1500
            self.store.save(state)

        self.assertIsNone(waiter.pass_once())
        waiter._maybe_print_status()

        lines = err.getvalue().splitlines()
        self.assertEqual(len(lines), 2)
        assert waiter.last_entry is not None
        assert waiter.last_entry.eta is not None
        assert waiter.last_entry.eta_latest is not None
        eta2_str = hhmm(waiter.last_entry.eta)
        latest2_str = hhmm(waiter.last_entry.eta_latest)
        expected_second = (
            f"box: {req.id} position 2; probable box worker-01; "
            f"ETA {eta1_str} -> {eta2_str} (in 1h30m), latest {latest2_str}"
        )
        self.assertEqual(lines[1], expected_second)

    def test_no_eta_line_and_periodic_update_with_scaled_clock(self) -> None:
        self._write_box("worker-01", slots=1, mode="off")
        # With scale=2000, poll_after(None, now)=600 -> real 0.30s.
        clock = FakeClock(start=1_800_000_000.0, scale=2000.0)
        req = self._submit("worker-01", clock=clock, est_text="30m", wait_text="2h")
        err = io.StringIO()
        waiter = Waiter(
            self.store, self.conf_dir, self.state_dir, req, clock, err=err, pass_s=0.01
        )

        # First line prints at once.
        self.assertIsNone(waiter.pass_once())
        waiter._maybe_print_status()
        lines = err.getvalue().splitlines()
        self.assertEqual(len(lines), 1)
        self.assertEqual(
            lines[0],
            f"box: {req.id} queued (shared, est 30m, target worker-01); "
            "position 1; ETA unknown (worker-01 is off); still queued",
        )

        # Immediate second pass before 0.30s prints nothing.
        self.assertIsNone(waiter.pass_once())
        waiter._maybe_print_status()
        self.assertEqual(len(err.getvalue().splitlines()), 1)

        # Wait past clock.real(600) == 0.30s -> prints periodic later line.
        time.sleep(0.35)
        self.assertIsNone(waiter.pass_once())
        waiter._maybe_print_status()
        lines = err.getvalue().splitlines()
        self.assertEqual(len(lines), 2)
        self.assertEqual(
            lines[1],
            f"box: {req.id} position 1; ETA unknown (worker-01 is off); still queued",
        )

    def test_hold_with_until_includes_owner_note(self) -> None:
        clock = FakeClock(start=1_800_000_000.0, scale=1.0)
        until_ts = clock.now() + 3600
        self._write_box(
            "worker-01",
            slots=2,
            mode="hold",
            mode_until=iso(until_ts),
            mode_note="BIOS work",
        )
        req = self._submit("worker-01", clock=clock, est_text="30m", wait_text="2h")
        err = io.StringIO()
        waiter = Waiter(
            self.store, self.conf_dir, self.state_dir, req, clock, err=err, pass_s=0.01
        )

        self.assertIsNone(waiter.pass_once())
        waiter._maybe_print_status()
        out = err.getvalue()
        self.assertIn(f"ETA {hhmm(until_ts)}", out)
        self.assertIn("worker-01 is held by the owner (owner: BIOS work)", out)


if __name__ == "__main__":
    unittest.main()
