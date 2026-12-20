"""Unit and subprocess tests for boxq.light and box-run --light."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import io
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock

from boxq import light
from boxq.cli import RunArgs
from boxq.clock import Clock
from boxq.config import BoxConfig, QueueConfig
from boxq.errors import (
    BoxError,
    EX_CANCELLED,
    EX_HARDLIMIT,
    EX_REFUSED,
    EX_USAGE,
)
from boxq.liveness import (
    lock_busy,
    pid_alive,
    slot_lock_path,
    write_slot_info,
)

REPO_ROOT = Path(__file__).resolve().parent.parent


def _wait_until(predicate: object, timeout_s: float = 5.0, step_s: float = 0.02) -> bool:
    """Poll predicate until it returns True or timeout_s ends."""
    assert callable(predicate)
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(step_s)
    return bool(predicate())


def _read_pid_file(path: Path) -> int | None:
    """Read an integer pid from path, or return None if absent."""
    try:
        text = path.read_text(encoding="utf-8").strip()
    except OSError:
        return None
    if not text:
        return None
    try:
        return int(text)
    except ValueError:
        return None


def _make_box(
    name: str = "fake1",
    *,
    slots: int = 2,
    mode: str = "shared",
    light_max: int = 3,
) -> BoxConfig:
    """Build a local BoxConfig for unit tests."""
    return BoxConfig(
        name=name,
        ssh=name,
        hosts=[name],
        cls="fake",
        tags=[],
        slots=slots,
        mode=mode,
        light_max=light_max,
        transport="local",
    )


def _make_light_args(
    *,
    positional: str | None = "fake1",
    any_list: list[str] | None = None,
    tags: list[str] | None = None,
    est_text: str | None = None,
    agent: str | None = None,
    cmd: str = "echo hi",
) -> RunArgs:
    """Build a RunArgs instance for light job unit tests."""
    return RunArgs(
        positional=positional,
        any_list=any_list,
        tags=[] if tags is None else list(tags),
        kind="light",
        est_text=est_text,
        wait_text=None,
        label="",
        prefer=None,
        allow_io=False,
        settle_text=None,
        agent=agent,
        push=[],
        pull=[],
        cmd=cmd,
    )


class TestLightUnit(unittest.TestCase):
    """Unit tests for exclusive_blocks_io, rate_check, and local guard."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.conf_dir = self.root / "conf"
        self.state_dir = self.root / "state"
        self.conf_dir.mkdir(parents=True)
        self.state_dir.mkdir(parents=True)
        self._procs: list[subprocess.Popen[str]] = []
        self.addCleanup(self._cleanup_procs)

    def _cleanup_procs(self) -> None:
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
            if proc.stderr is not None:
                proc.stderr.close()
        self._procs.clear()

    def _spawn_lock_holder(self, paths: list[Path]) -> subprocess.Popen[str]:
        """Start a child process that holds flock on each path in paths."""
        code = (
            "import fcntl, os, sys\n"
            "fds = []\n"
            "for p in sys.argv[1:]:\n"
            "    os.makedirs(os.path.dirname(p), exist_ok=True)\n"
            "    fd = os.open(p, os.O_RDWR | os.O_CREAT, 0o664)\n"
            "    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)\n"
            "    fds.append(fd)\n"
            "sys.stdout.write('READY\\n')\n"
            "sys.stdout.flush()\n"
            "sys.stdin.read()\n"
        )
        proc = subprocess.Popen(
            [sys.executable, "-c", code, *[str(p) for p in paths]],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        self._procs.append(proc)
        assert proc.stdout is not None
        line = proc.stdout.readline()
        self.assertEqual(line.strip(), "READY")
        return proc

    def test_exclusive_blocks_io_cases(self) -> None:
        box = _make_box("fake1", slots=2)
        bdir = self.state_dir / "fake1"

        # No locks exist.
        self.assertIsNone(light.exclusive_blocks_io(self.state_dir, box))

        # Stale slot info with no held lock does not block.
        write_slot_info(bdir, 1, {"kind": "exclusive", "allow_io": "0"})
        self.assertIsNone(light.exclusive_blocks_io(self.state_dir, box))

        holder = self._spawn_lock_holder(
            [slot_lock_path(bdir, 1), slot_lock_path(bdir, 2)]
        )
        try:
            # Busy shared slot does not block.
            write_slot_info(bdir, 1, {"kind": "shared", "allow_io": "0"})
            write_slot_info(bdir, 2, {"kind": "shared", "allow_io": "0"})
            self.assertIsNone(light.exclusive_blocks_io(self.state_dir, box))

            # Busy exclusive slot with allow_io=0 blocks.
            write_slot_info(bdir, 1, {"kind": "exclusive", "allow_io": "0", "id": "q1"})
            found = light.exclusive_blocks_io(self.state_dir, box)
            self.assertIsNotNone(found)
            assert found is not None
            self.assertEqual(found.slot, 1)
            self.assertEqual(found.info["id"], "q1")

            # Legacy exclusive slot info with no allow_io key blocks.
            write_slot_info(bdir, 1, {"kind": "exclusive", "pid": "12345"})
            found_legacy = light.exclusive_blocks_io(self.state_dir, box)
            self.assertIsNotNone(found_legacy)
            assert found_legacy is not None
            self.assertEqual(found_legacy.slot, 1)
            self.assertEqual(found_legacy.info["pid"], "12345")

            # Exclusive slot with allow_io=1 permits light jobs.
            write_slot_info(bdir, 1, {"kind": "exclusive", "allow_io": "1"})
            write_slot_info(bdir, 2, {"kind": "exclusive", "allow_io": "1"})
            self.assertIsNone(light.exclusive_blocks_io(self.state_dir, box))
        finally:
            if holder.stdin is not None:
                holder.stdin.close()
            holder.wait(timeout=5.0)

    def test_rate_check_window_bad_file_and_message(self) -> None:
        qconf = QueueConfig(light_rate_count=2, light_rate_window=600)
        rate_file = self.state_dir / "light-rate.json"
        rate_file.write_text("{not valid json", encoding="utf-8")

        light.rate_check(self.state_dir, "A", 1000.0, qconf)
        light.rate_check(self.state_dir, "A", 1100.0, qconf)

        # Separate agent has its own rate count.
        light.rate_check(self.state_dir, "B", 1100.0, qconf)

        with self.assertRaises(BoxError) as ctx:
            light.rate_check(self.state_dir, "A", 1200.0, qconf)
        self.assertEqual(ctx.exception.code, EX_REFUSED)
        self.assertEqual(
            ctx.exception.message,
            "agent A started 2 light jobs in the last 10m "
            "(light_rate=2/10m); wait, or use a queued job",
        )

        # After the window passes for the first time, a new call succeeds.
        light.rate_check(self.state_dir, "A", 1601.0, qconf)
        saved = json.loads(rate_file.read_text(encoding="utf-8"))
        self.assertEqual(saved["A"], [1100.0, 1601.0])
        self.assertEqual(saved["B"], [1100.0])

    def test_main_light_rejects_bad_targets_and_detached_cmd(self) -> None:
        (self.conf_dir / "fake1.conf").write_text(
            "ssh=fake1\nhosts=fake1\nclass=fake\nslots=2\nmode=shared\ntransport=local\n",
            encoding="utf-8",
        )
        env = {
            "BOX_CONF_DIR": str(self.conf_dir),
            "BOX_STATE_DIR": str(self.state_dir),
            "BOX_AGENT": "unit-agent",
        }

        bad_targets = [
            _make_light_args(positional="@fake"),
            _make_light_args(positional=None),
            _make_light_args(positional="fake1", any_list=["fake1"]),
            _make_light_args(positional="fake1", tags=["t1"]),
        ]
        for args in bad_targets:
            err_buf = io.StringIO()
            with mock.patch("sys.stderr", err_buf):
                rc = light.main_light(args, env)
            self.assertEqual(rc, EX_USAGE)
            self.assertIn("box: a light job names one box", err_buf.getvalue())

        err_buf = io.StringIO()
        with mock.patch("sys.stderr", err_buf):
            rc = light.main_light(_make_light_args(cmd="nohup sleep 1"), env)
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("detached remote jobs", err_buf.getvalue())

    def test_local_guard_escalates_eof_term_and_kill(self) -> None:
        stub_code = (
            "import signal, sys, time\n"
            "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
            "sys.stdin.read()\n"
            "time.sleep(30)\n"
        )
        box = _make_box("fake1")
        qconf = QueueConfig(light_timeout=60)
        clock = Clock(scale=600.0, epoch=time.time())
        err = io.StringIO()
        cancel = threading.Event()
        got_signal: list[int] = []

        with (
            mock.patch.object(
                light.remote,
                "remote_command",
                return_value=[sys.executable, "-c", stub_code],
            ),
            mock.patch.object(light, "_LIGHT_GUARD_DELAY_S", 0.15),
            mock.patch.object(light, "_STOP_TERM_DELAY_S", 0.15),
            mock.patch.object(light, "_STOP_KILL_DELAY_S", 0.15),
            mock.patch.object(light, "_RUN_POLL_S", 0.02),
        ):
            t0 = time.monotonic()
            rc = light._run_light_process(
                box=box,
                cmd="stub",
                qconf=qconf,
                clock=clock,
                cancel=cancel,
                got_signal=got_signal,
                err=err,
            )
            elapsed = time.monotonic() - t0

        self.assertEqual(rc, EX_HARDLIMIT)
        self.assertLess(elapsed, 5.0)
        self.assertIn(
            "box: light job stopped at the 1m limit; use a queued job for longer work",
            err.getvalue(),
        )


class TestLightSubprocess(unittest.TestCase):
    """Subprocess tests of python3 -m boxq.cli box-run ... --light."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.conf_dir = self.root / "conf"
        self.state_dir = self.root / "state"
        self.conf_dir.mkdir(parents=True)
        self.state_dir.mkdir(parents=True)
        self.epoch = time.time()
        self._procs: list[subprocess.Popen[str]] = []
        self.addCleanup(self._cleanup_procs)
        self._write_box("fake1", cls="fake", slots=2, mode="shared", light_max=3)

    def _cleanup_procs(self) -> None:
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
            if proc.stderr is not None:
                proc.stderr.close()
        self._procs.clear()

    def _write_box(
        self,
        name: str,
        *,
        cls: str = "fake",
        slots: int = 2,
        mode: str = "shared",
        light_max: int = 3,
    ) -> None:
        lines = [
            f"ssh={name}",
            f"hosts={name}",
            f"class={cls}",
            f"slots={slots}",
            f"mode={mode}",
            f"light_max={light_max}",
            "transport=local",
        ]
        (self.conf_dir / f"{name}.conf").write_text(
            "\n".join(lines) + "\n", encoding="utf-8"
        )

    def _write_queue_conf(self, text: str) -> None:
        (self.conf_dir / "queue.conf").write_text(text, encoding="utf-8")

    def _child_env(
        self,
        *,
        scale: float = 1.0,
        epoch: float | None = None,
        agent: str = "test-agent",
    ) -> dict[str, str]:
        env = os.environ.copy()
        env["BOX_CONF_DIR"] = str(self.conf_dir)
        env["BOX_STATE_DIR"] = str(self.state_dir)
        env["BOX_CLOCK_SCALE"] = str(scale)
        env["BOX_CLOCK_EPOCH"] = str(self.epoch if epoch is None else epoch)
        env["BOX_AGENT"] = agent
        env.pop("BOX_LEAD_ADMIN", None)
        return env

    def _run_cli(
        self,
        args: list[str],
        *,
        scale: float = 1.0,
        epoch: float | None = None,
        agent: str = "test-agent",
        timeout_s: float = 15.0,
    ) -> subprocess.CompletedProcess[str]:
        from tests.fakebox.env import cli_argv

        return subprocess.run(
            cli_argv("box-run", *args),
            cwd=str(REPO_ROOT),
            env=self._child_env(scale=scale, epoch=epoch, agent=agent),
            capture_output=True,
            text=True,
            timeout=timeout_s,
            check=False,
        )

    def _spawn_cli(
        self,
        args: list[str],
        *,
        scale: float = 1.0,
        epoch: float | None = None,
        agent: str = "test-agent",
    ) -> subprocess.Popen[str]:
        from tests.fakebox.env import cli_argv

        proc = subprocess.Popen(
            cli_argv("box-run", *args),
            cwd=str(REPO_ROOT),
            env=self._child_env(scale=scale, epoch=epoch, agent=agent),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        self._procs.append(proc)
        return proc

    def _spawn_exclusive_holder(
        self, box_name: str, info: dict[str, str]
    ) -> subprocess.Popen[str]:
        """Hold slot1.lock and slot2.lock in a child process and write slot info."""
        bdir = self.state_dir / box_name
        p1 = slot_lock_path(bdir, 1)
        p2 = slot_lock_path(bdir, 2)
        code = (
            "import fcntl, os, sys\n"
            "fds = []\n"
            "for p in sys.argv[1:]:\n"
            "    os.makedirs(os.path.dirname(p), exist_ok=True)\n"
            "    fd = os.open(p, os.O_RDWR | os.O_CREAT, 0o664)\n"
            "    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)\n"
            "    fds.append(fd)\n"
            "sys.stdout.write('READY\\n')\n"
            "sys.stdout.flush()\n"
            "sys.stdin.read()\n"
        )
        proc = subprocess.Popen(
            [sys.executable, "-c", code, str(p1), str(p2)],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        self._procs.append(proc)
        assert proc.stdout is not None
        self.assertEqual(proc.stdout.readline().strip(), "READY")
        write_slot_info(bdir, 1, info)
        write_slot_info(bdir, 2, info)
        return proc

    def test_echo_hi_and_no_queue_or_slot_or_history(self) -> None:
        res = self._run_cli(["fake1", "--light", "--", "echo hi"])
        self.assertEqual(res.returncode, 0, msg=res.stderr)
        self.assertEqual(res.stdout, "hi\n")
        self.assertEqual(res.stderr, "")
        self.assertFalse((self.state_dir / "queue.json").exists())
        self.assertFalse((self.state_dir / "history.jsonl").exists())
        bdir = self.state_dir / "fake1"
        self.assertEqual(list(bdir.glob("slot*.info")), [])
        self.assertFalse(lock_busy(bdir / "light.lock.1"))

        env_res = self._run_cli(
            [
                "fake1",
                "--light",
                "--",
                "echo $BOX_NAME $BOX_REQUEST_ID $BOX_EST_S $BOX_HARD_S",
            ]
        )
        self.assertEqual(env_res.returncode, 0, msg=env_res.stderr)
        self.assertEqual(env_res.stdout.strip(), "fake1 light 60 60")

        rc_res = self._run_cli(["fake1", "--light", "--", "exit 7"])
        self.assertEqual(rc_res.returncode, 7, msg=rc_res.stderr)

    def test_60s_limit_with_scale_60_exits_76(self) -> None:
        t0 = time.monotonic()
        res = self._run_cli(
            ["fake1", "--light", "--", "sleep 30"],
            scale=60.0,
            epoch=time.time(),
            timeout_s=15.0,
        )
        elapsed = time.monotonic() - t0
        self.assertEqual(res.returncode, EX_HARDLIMIT, msg=res.stderr)
        self.assertGreaterEqual(elapsed, 0.7)
        self.assertLess(elapsed, 6.0)
        self.assertIn(
            "box: light job stopped at the 1m limit; use a queued job for longer work",
            res.stderr,
        )
        self.assertFalse(lock_busy(self.state_dir / "fake1" / "light.lock.1"))

    def test_user_timeout_124_passes_through(self) -> None:
        res = self._run_cli(
            ["fake1", "--light", "--", "timeout 0.2 sleep 10"],
            scale=1.0,
            timeout_s=15.0,
        )
        self.assertEqual(res.returncode, 124, msg=res.stderr)
        self.assertNotIn("stopped at the", res.stderr)

    def test_light_max_1_refuses_second_after_10s_queue_time(self) -> None:
        self._write_box("fake1", cls="fake", slots=2, mode="shared", light_max=1)
        epoch = time.time()
        bg = self._spawn_cli(
            ["fake1", "--light", "--", "sleep 3"],
            scale=10.0,
            epoch=epoch,
            agent="agent-1",
        )
        lock_path = self.state_dir / "fake1" / "light.lock.1"
        self.assertTrue(
            _wait_until(lambda: lock_busy(lock_path), timeout_s=5.0),
            msg="first light job did not take light.lock.1",
        )

        t0 = time.monotonic()
        second = self._run_cli(
            ["fake1", "--light", "--", "echo second"],
            scale=10.0,
            epoch=epoch,
            agent="agent-2",
            timeout_s=10.0,
        )
        elapsed = time.monotonic() - t0

        self.assertEqual(second.returncode, EX_REFUSED, msg=second.stderr)
        self.assertGreaterEqual(elapsed, 0.8)
        self.assertLess(elapsed, 3.0)
        self.assertIn(
            "box: all 1 light slots of fake1 are busy; try again later",
            second.stderr,
        )

        bg.communicate(timeout=10.0)
        self.assertEqual(bg.returncode, 0)

        third = self._run_cli(
            ["fake1", "--light", "--", "echo after"],
            scale=10.0,
            epoch=epoch,
            agent="agent-2",
        )
        self.assertEqual(third.returncode, 0, msg=third.stderr)
        self.assertEqual(third.stdout, "after\n")

    def test_rate_limit_sequential_and_4_concurrent(self) -> None:
        self._write_box("fake1", cls="fake", slots=2, mode="shared", light_max=4)
        self._write_queue_conf("light_rate=3/10m\n")

        for idx in range(3):
            res = self._run_cli(
                ["fake1", "--light", "--", f"echo run-{idx}"],
                agent="seq-agent",
            )
            self.assertEqual(res.returncode, 0, msg=res.stderr)
            self.assertEqual(res.stdout, f"run-{idx}\n")

        fourth = self._run_cli(
            ["fake1", "--light", "--", "echo run-3"],
            agent="seq-agent",
        )
        self.assertEqual(fourth.returncode, EX_REFUSED, msg=fourth.stderr)
        self.assertIn(
            "box: agent seq-agent started 3 light jobs in the last 10m "
            "(light_rate=3/10m); wait, or use a queued job",
            fourth.stderr,
        )

        # Run 4 concurrent calls for one agent; exactly 3 must start.
        barrier = threading.Barrier(4)

        def _worker(idx: int) -> subprocess.CompletedProcess[str]:
            barrier.wait(timeout=5.0)
            return self._run_cli(
                ["fake1", "--light", "--", f"echo conc-{idx}"],
                agent="conc-agent",
            )

        with ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(_worker, range(4)))

        codes = [r.returncode for r in results]
        self.assertEqual(codes.count(0), 3, msg=f"codes={codes}")
        self.assertEqual(codes.count(EX_REFUSED), 1, msg=f"codes={codes}")
        refused = [r for r in results if r.returncode == EX_REFUSED][0]
        self.assertIn("light_rate=3/10m", refused.stderr)

    def test_refused_during_exclusive_and_permitted_with_allow_io(self) -> None:
        holder = self._spawn_exclusive_holder("fake1", {"kind": "exclusive"})
        try:
            blocked = self._run_cli(["fake1", "--light", "--", "echo nope"])
            self.assertEqual(blocked.returncode, EX_REFUSED, msg=blocked.stderr)
            self.assertIn(
                "box: an exclusive job runs on fake1; light commands wait until it ends",
                blocked.stderr,
            )

            bdir = self.state_dir / "fake1"
            write_slot_info(bdir, 1, {"kind": "exclusive", "allow_io": "1"})
            write_slot_info(bdir, 2, {"kind": "exclusive", "allow_io": "1"})
            allowed = self._run_cli(["fake1", "--light", "--", "echo ok"])
            self.assertEqual(allowed.returncode, 0, msg=allowed.stderr)
            self.assertEqual(allowed.stdout, "ok\n")
        finally:
            if holder.stdin is not None:
                holder.stdin.close()
            holder.wait(timeout=5.0)

    def test_modes_hold_off_and_exclusive_only(self) -> None:
        self._write_box("fake1", mode="hold")
        hold_res = self._run_cli(["fake1", "--light", "--", "echo hi"])
        self.assertEqual(hold_res.returncode, EX_REFUSED, msg=hold_res.stderr)
        self.assertIn(
            "box: fake1 is held by the owner; light jobs are refused",
            hold_res.stderr,
        )

        self._write_box("fake1", mode="off")
        off_res = self._run_cli(["fake1", "--light", "--", "echo hi"])
        self.assertEqual(off_res.returncode, EX_REFUSED, msg=off_res.stderr)
        self.assertIn(
            "box: fake1 is off (owner pause); light jobs are refused",
            off_res.stderr,
        )

        self._write_box("fake1", mode="exclusive-only")
        eo_res = self._run_cli(["fake1", "--light", "--", "echo hi"])
        self.assertEqual(eo_res.returncode, 0, msg=eo_res.stderr)
        self.assertEqual(eo_res.stdout, "hi\n")

    def test_light_permitted_in_drain(self) -> None:
        self._write_box("fake1", mode="drain")
        res = self._run_cli(["fake1", "--light", "--", "echo hi"])
        self.assertEqual(res.returncode, 0, msg=res.stderr)
        self.assertEqual(res.stdout, "hi\n")

        holder = self._spawn_exclusive_holder("fake1", {"kind": "exclusive"})
        try:
            blocked = self._run_cli(["fake1", "--light", "--", "echo nope"])
            self.assertEqual(blocked.returncode, EX_REFUSED, msg=blocked.stderr)
            self.assertIn(
                "box: an exclusive job runs on fake1; light commands wait until it ends",
                blocked.stderr,
            )
        finally:
            if holder.stdin is not None:
                holder.stdin.close()
            holder.wait(timeout=5.0)

    def test_class_target_exits_64(self) -> None:
        at_res = self._run_cli(["@fake", "--light", "--", "echo hi"])
        self.assertEqual(at_res.returncode, EX_USAGE, msg=at_res.stderr)
        self.assertIn("box: ", at_res.stderr)

        bare_res = self._run_cli(["fake", "--light", "--", "echo hi"])
        self.assertEqual(bare_res.returncode, EX_USAGE, msg=bare_res.stderr)
        self.assertIn("box: ", bare_res.stderr)

    def test_sigterm_and_sigint_stop_child_and_release_lock(self) -> None:
        for sig, expected_rc in ((signal.SIGTERM, EX_CANCELLED), (signal.SIGINT, 130)):
            with self.subTest(sig=sig):
                pid_file = self.root / f"light_{sig.name}.pid"
                tmp_file = self.root / f"light_{sig.name}.pid.tmp"
                cmd = f"echo $$ > {tmp_file} && mv {tmp_file} {pid_file}; exec sleep 30"
                proc = self._spawn_cli(["fake1", "--light", "--", cmd])

                self.assertTrue(
                    _wait_until(
                        lambda: _read_pid_file(pid_file) is not None,
                        timeout_s=5.0,
                    ),
                    msg="light child did not start in time",
                )
                remote_pid = _read_pid_file(pid_file)
                assert remote_pid is not None

                proc.send_signal(sig)
                out, err = proc.communicate(timeout=10.0)
                self.assertEqual(proc.returncode, expected_rc, msg=f"{out}\n{err}")
                self.assertTrue(
                    _wait_until(lambda: not pid_alive(remote_pid, None), timeout_s=5.0),
                    msg=f"remote pid {remote_pid} still lives",
                )
                self.assertFalse(lock_busy(self.state_dir / "fake1" / "light.lock.1"))


if __name__ == "__main__":
    unittest.main()
