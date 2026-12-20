"""Unit and subprocess tests for job run, finish, and box-run CLI."""

from __future__ import annotations

import io
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

from boxq import cli, runner
from boxq.clock import Clock, FakeClock, hhmmss, iso
from boxq.config import BoxConfig, QueueConfig
from boxq.errors import EX_CANCELLED, EX_HARDLIMIT, EX_USAGE
from boxq.history import History
from boxq.liveness import pid_alive, slot_busy, slot_lock_path, take_lock, write_slot_info
from boxq.model import Request, Target
from boxq.runner import Started, finish, run_job, start_line
from boxq.store import QueueStore

REPO_ROOT = Path(__file__).resolve().parent.parent


def _wait_until(predicate: object, timeout_s: float = 5.0, step_s: float = 0.02) -> bool:
    """Poll predicate until it returns True or timeout_s expires."""
    assert callable(predicate)
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(step_s)
    return bool(predicate())


def _read_pid_file(path: Path) -> int | None:
    """Read an integer pid from path, or return None when absent."""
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


def _pid_is_gone(pid: int) -> bool:
    """Return True when pid is dead or a zombie."""
    return not pid_alive(pid, None)


class TestStartLineAndFinish(unittest.TestCase):
    """Unit tests for start_line, finish, local guard, and CLI dispatch."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        root = Path(self._tmp.name)
        self.state_dir = root / "state"
        self.state_dir.mkdir(parents=True)
        self.store = QueueStore(self.state_dir)

    def _make_started(
        self,
        *,
        box_name: str = "worker-01",
        cls: str = "worker",
        perf_epoch: str = "2026-12-13b",
        req_id: str = "q162",
        seq: int = 162,
        est_s: int = 1800,
        hard_s: int = 2400,
        started_ts: float = 1_800_000_000.0,
        slots: list[int] | None = None,
        fds: list[int] | None = None,
    ) -> Started:
        box = BoxConfig(
            name=box_name,
            ssh=box_name,
            hosts=[box_name],
            cls=cls,
            tags=[],
            slots=2,
            mode="shared",
            perf_epoch=perf_epoch,
            transport="local",
        )
        req = Request(
            id=req_id,
            seq=seq,
            agent="agent-a",
            label="bench",
            kind="shared",
            slots=1,
            est_s=est_s,
            hard_s=hard_s,
            target=Target(boxes=[box_name]),
            prefer=None,
            allow_io=False,
            limit_free=False,
            settle_s=0,
            pid=os.getpid(),
            pid_start=1,
            cwd=str(REPO_ROOT),
            cmd="true",
            submitted=started_ts - 10.0,
            wait_until=started_ts + 60.0,
            heartbeat=time.time(),
            priority=0,
            round=0,
            frozen=False,
            sub=0,
            reserved_box=None,
            state="running",
            box=box_name,
            started=started_ts,
        )
        return Started(
            request=req,
            box=box,
            slots=[1] if slots is None else slots,
            fds=[] if fds is None else fds,
        )

    def test_start_line_with_and_without_perf_epoch(self) -> None:
        clock = FakeClock(start=1_800_000_000.0)
        qconf = QueueConfig()
        started_with = self._make_started(
            box_name="worker-01",
            cls="worker",
            perf_epoch="2026-12-13b",
            est_s=2700,
            hard_s=3375,
            started_ts=1_800_000_000.0,
        )
        line_with = start_line(started_with, clock, qconf)
        self.assertEqual(
            line_with,
            f"box: q162 starts on worker-01 (class worker, perf_epoch 2026-12-13b) "
            f"at {hhmmss(1_800_000_000.0)}; hard limit {hhmmss(1_800_003_375.0)}",
        )

        started_plain = self._make_started(
            box_name="macos-01",
            cls="macos",
            perf_epoch="",
            req_id="q7",
            seq=7,
            est_s=600,
            hard_s=1200,
            started_ts=1_800_000_000.0,
        )
        line_plain = start_line(started_plain, clock, qconf)
        self.assertEqual(
            line_plain,
            f"box: q7 starts on macos-01 (class macos) "
            f"at {hhmmss(1_800_000_000.0)}; hard limit {hhmmss(1_800_001_200.0)}",
        )

    def test_finish_removes_request_writes_history_clears_slot_and_releases_lock(
        self,
    ) -> None:
        bdir = self.state_dir / "fake1"
        fd = take_lock(slot_lock_path(bdir, 1))
        self.assertIsNotNone(fd)
        assert fd is not None
        write_slot_info(bdir, 1, {"id": "q1", "pid": os.getpid()})

        started = self._make_started(
            box_name="fake1",
            cls="fake",
            perf_epoch="",
            req_id="q1",
            seq=1,
            est_s=600,
            hard_s=1200,
            started_ts=1_800_000_000.0,
            slots=[1],
            fds=[fd],
        )
        other = self._make_started(
            box_name="fake1",
            cls="fake",
            req_id="q2",
            seq=2,
            started_ts=1_800_000_005.0,
        ).request
        other.state = "waiting"
        other.box = None
        other.started = None

        with self.store.locked(exclusive=True):
            state = self.store.load()
            state.requests = [started.request, other]
            self.store.save(state)

        clock = FakeClock(start=1_800_000_042.4)
        finish(self.store, self.state_dir, started, 0, "done", clock)

        with self.store.locked(exclusive=False):
            after = self.store.load()
        self.assertEqual([r.id for r in after.requests], ["q2"])
        self.assertFalse((bdir / "slot1.info").exists())
        self.assertFalse(slot_busy(bdir, 1))

        entries = History(self.state_dir).entries()
        self.assertEqual(len(entries), 1)
        entry = entries[0]
        self.assertEqual(entry["id"], "q1")
        self.assertEqual(entry["seq"], 1)
        self.assertEqual(entry["agent"], "agent-a")
        self.assertEqual(entry["label"], "bench")
        self.assertEqual(entry["kind"], "shared")
        self.assertEqual(entry["box"], "fake1")
        self.assertEqual(entry["est_s"], 600)
        self.assertEqual(entry["hard_s"], 1200)
        self.assertEqual(entry["start"], iso(1_800_000_000.0))
        self.assertEqual(entry["end"], iso(1_800_000_042.4))
        self.assertEqual(entry["real_s"], 42)
        self.assertEqual(entry["rc"], 0)
        self.assertEqual(entry["reason"], "done")

    def test_local_guard_escalates_eof_term_and_kill(self) -> None:
        stub_code = (
            "import signal, sys, time\n"
            "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
            "sys.stdin.read()\n"
            "time.sleep(30)\n"
        )
        clock = Clock(scale=600.0, epoch=time.time())
        started = self._make_started(
            box_name="fake1",
            cls="fake",
            perf_epoch="",
            req_id="q9",
            seq=9,
            est_s=60,
            hard_s=120,
            started_ts=clock.now(),
        )
        out = io.StringIO()
        err = io.StringIO()

        with (
            mock.patch.object(
                runner.remote,
                "remote_command",
                return_value=[sys.executable, "-c", stub_code],
            ),
            mock.patch.object(runner, "_LOCAL_GUARD_DELAY_S", 0.15),
            mock.patch.object(runner, "_STOP_TERM_DELAY_S", 0.15),
            mock.patch.object(runner, "_STOP_KILL_DELAY_S", 0.15),
            mock.patch.object(runner, "_RUN_POLL_S", 0.02),
        ):
            t0 = time.monotonic()
            rc, reason = run_job(started, "stub", clock, out=out, err=err)
            elapsed = time.monotonic() - t0

        self.assertEqual(rc, EX_HARDLIMIT)
        self.assertEqual(reason, "hard limit")
        self.assertLess(elapsed, 5.0)
        self.assertIn(
            "box: q9 stopped at its hard limit (est 1m, hard 2m)",
            err.getvalue(),
        )

    def test_unknown_command_and_light_not_ready(self) -> None:
        err_buf = io.StringIO()
        with mock.patch("sys.stderr", err_buf):
            code = cli.main(["box-other"])
        self.assertEqual(code, EX_USAGE)
        self.assertIn("unknown command", err_buf.getvalue())

        err_buf = io.StringIO()
        with mock.patch("sys.stderr", err_buf):
            code_empty = cli.main([])
        self.assertEqual(code_empty, EX_USAGE)
        self.assertIn("unknown command", err_buf.getvalue())

        err_buf = io.StringIO()
        with (
            mock.patch("sys.stderr", err_buf),
            mock.patch.object(
                cli.importlib,
                "import_module",
                side_effect=ModuleNotFoundError("no light", name="boxq.light"),
            ),
        ):
            code_light = cli.main_run(["fake1", "--light", "--", "ls"])
        self.assertEqual(code_light, EX_USAGE)
        self.assertIn("--light is not ready", err_buf.getvalue())


class TestBoxRunSubprocess(unittest.TestCase):
    """End-to-end tests of python3 -m boxq.cli box-run on local fake boxes."""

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
        self._write_box("fake1", cls="fake", slots=2, mode="shared", perf_epoch="2026-12-14a")

    def _cleanup_procs(self) -> None:
        for proc in self._procs:
            if proc.poll() is None:
                proc.kill()
                try:
                    proc.wait(timeout=5.0)
                except subprocess.TimeoutExpired:
                    pass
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
        perf_epoch: str = "",
    ) -> None:
        lines = [
            f"ssh={name}",
            f"hosts={name}",
            f"class={cls}",
            f"slots={slots}",
            f"mode={mode}",
            "transport=local",
        ]
        if perf_epoch:
            lines.append(f"perf_epoch={perf_epoch}")
        (self.conf_dir / f"{name}.conf").write_text(
            "\n".join(lines) + "\n", encoding="utf-8"
        )

    def _child_env(
        self,
        *,
        scale: float = 1.0,
        epoch: float | None = None,
        agent: str = "test-agent",
        pass_s: float = 0.05,
    ) -> dict[str, str]:
        env = os.environ.copy()
        env["BOX_CONF_DIR"] = str(self.conf_dir)
        env["BOX_STATE_DIR"] = str(self.state_dir)
        env["BOX_CLOCK_SCALE"] = str(scale)
        env["BOX_CLOCK_EPOCH"] = str(self.epoch if epoch is None else epoch)
        env["BOX_PASS_S"] = str(pass_s)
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

    def _queue_requests(self) -> list[dict[str, object]]:
        qpath = self.state_dir / "queue.json"
        if not qpath.is_file():
            return []
        data = json.loads(qpath.read_text(encoding="utf-8"))
        reqs = data.get("requests", [])
        assert isinstance(reqs, list)
        return reqs

    def _slot_infos(self, box_name: str) -> list[Path]:
        bdir = self.state_dir / box_name
        if not bdir.is_dir():
            return []
        return sorted(bdir.glob("slot*.info"))

    def test_basic_job_env_start_line_and_cleanup(self) -> None:
        res = self._run_cli(
            [
                "fake1",
                "--est",
                "1m",
                "--",
                "echo hi; echo $BOX_NAME $BOX_REQUEST_ID $BOX_EST_S",
            ]
        )
        self.assertEqual(res.returncode, 0, msg=res.stderr)

        out_lines = res.stdout.splitlines()
        self.assertGreaterEqual(len(out_lines), 3, msg=res.stdout)
        self.assertIn(
            "box: q1 starts on fake1 (class fake, perf_epoch 2026-12-14a) at ",
            out_lines[0],
        )
        self.assertIn("; hard limit ", out_lines[0])
        self.assertIn(out_lines[0], res.stderr)
        self.assertEqual(out_lines[1], "hi")
        self.assertEqual(out_lines[2], "fake1 q1 60")

        self.assertEqual(self._queue_requests(), [])
        self.assertEqual(self._slot_infos("fake1"), [])
        self.assertFalse(slot_busy(self.state_dir / "fake1", 1))

        entries = History(self.state_dir).entries()
        self.assertEqual(len(entries), 1)
        self.assertEqual(entries[0]["id"], "q1")
        self.assertEqual(entries[0]["rc"], 0)
        self.assertEqual(entries[0]["reason"], "done")
        self.assertEqual(entries[0]["est_s"], 60)
        self.assertEqual(entries[0]["hard_s"], 660)

    def test_remote_exit_code_passes_through(self) -> None:
        res = self._run_cli(["fake1", "--est", "1m", "--", "exit 3"])
        self.assertEqual(res.returncode, 3, msg=res.stderr)
        entries = History(self.state_dir).entries()
        self.assertEqual(len(entries), 1)
        self.assertEqual(entries[0]["rc"], 3)
        self.assertEqual(entries[0]["reason"], "done")

    def test_hard_limit_stops_job_with_code_76(self) -> None:
        t0 = time.monotonic()
        res = self._run_cli(
            ["fake1", "--est", "1m", "--", "sleep 30"],
            scale=600.0,
            epoch=time.time(),
            timeout_s=15.0,
        )
        elapsed = time.monotonic() - t0
        self.assertEqual(res.returncode, EX_HARDLIMIT, msg=res.stderr)
        self.assertLess(elapsed, 10.0)
        self.assertIn(
            "box: q1 stopped at its hard limit (est 1m, hard 11m)",
            res.stderr,
        )
        self.assertEqual(self._queue_requests(), [])
        self.assertEqual(self._slot_infos("fake1"), [])

        entries = History(self.state_dir).entries()
        self.assertEqual(len(entries), 1)
        self.assertEqual(entries[0]["rc"], EX_HARDLIMIT)
        self.assertEqual(entries[0]["reason"], "hard limit")

    def test_estimate_warning_when_job_passes_est_before_hard(self) -> None:
        res = self._run_cli(
            ["fake1", "--est", "1m", "--", "sleep 0.35"],
            scale=600.0,
            epoch=time.time(),
            timeout_s=15.0,
        )
        self.assertEqual(res.returncode, 0, msg=res.stderr)
        self.assertIn("box: q1 passed its estimate (est 1m); hard limit ", res.stderr)
        self.assertNotIn("stopped at its hard limit", res.stderr)

    def test_user_timeout_124_passes_through(self) -> None:
        res = self._run_cli(
            ["fake1", "--est", "1m", "--", "timeout 0.2 sleep 10"],
            scale=1.0,
            timeout_s=15.0,
        )
        self.assertEqual(res.returncode, 124, msg=res.stderr)
        self.assertNotIn("stopped at its hard limit", res.stderr)
        entries = History(self.state_dir).entries()
        self.assertEqual(len(entries), 1)
        self.assertEqual(entries[0]["rc"], 124)
        self.assertEqual(entries[0]["reason"], "done")

    def test_sigterm_while_running_cancels_and_kills_remote_sleep(self) -> None:
        pid_file = self.root / "remote.pid"
        tmp_file = self.root / "remote.pid.tmp"
        cmd = f"echo $$ > {tmp_file} && mv {tmp_file} {pid_file}; exec sleep 30"
        proc = self._spawn_cli(["fake1", "--est", "1m", "--", cmd])

        self.assertTrue(
            _wait_until(
                lambda: _read_pid_file(pid_file) is not None
                and len(self._slot_infos("fake1")) == 1,
                timeout_s=5.0,
            ),
            msg="remote job did not start in time",
        )
        remote_pid = _read_pid_file(pid_file)
        assert remote_pid is not None

        proc.send_signal(signal.SIGTERM)
        out, err = proc.communicate(timeout=10.0)
        self.assertEqual(proc.returncode, EX_CANCELLED, msg=f"{out}\n{err}")

        self.assertTrue(
            _wait_until(lambda: _pid_is_gone(remote_pid), timeout_s=5.0),
            msg=f"remote pid {remote_pid} still lives",
        )
        self.assertFalse(slot_busy(self.state_dir / "fake1", 1))
        self.assertEqual(self._slot_infos("fake1"), [])
        self.assertEqual(self._queue_requests(), [])

        entries = History(self.state_dir).entries()
        self.assertEqual(len(entries), 1)
        self.assertEqual(entries[0]["rc"], EX_CANCELLED)
        self.assertEqual(entries[0]["reason"], "cancelled")

    def test_sigint_while_running_exits_130_and_kills_remote_sleep(self) -> None:
        pid_file = self.root / "remote_int.pid"
        tmp_file = self.root / "remote_int.pid.tmp"
        cmd = f"echo $$ > {tmp_file} && mv {tmp_file} {pid_file}; exec sleep 30"
        proc = self._spawn_cli(["fake1", "--est", "1m", "--", cmd])

        self.assertTrue(
            _wait_until(
                lambda: _read_pid_file(pid_file) is not None
                and len(self._slot_infos("fake1")) == 1,
                timeout_s=5.0,
            ),
            msg="remote job did not start in time",
        )
        remote_pid = _read_pid_file(pid_file)
        assert remote_pid is not None

        proc.send_signal(signal.SIGINT)
        out, err = proc.communicate(timeout=10.0)
        self.assertEqual(proc.returncode, 130, msg=f"{out}\n{err}")
        self.assertTrue(_wait_until(lambda: _pid_is_gone(remote_pid), timeout_s=5.0))
        self.assertFalse(slot_busy(self.state_dir / "fake1", 1))
        self.assertEqual(self._queue_requests(), [])

    def test_sigterm_and_sigint_during_wait_withdraw_request(self) -> None:
        self._write_box("fake1", cls="fake", slots=2, mode="hold")

        for sig, expected_rc in ((signal.SIGTERM, EX_CANCELLED), (signal.SIGINT, 130)):
            proc = self._spawn_cli(
                ["fake1", "--est", "1m", "--wait", "10m", "--", "true"]
            )
            self.assertTrue(
                _wait_until(
                    lambda: any(
                        r.get("state") == "waiting" for r in self._queue_requests()
                    ),
                    timeout_s=5.0,
                ),
                msg="request did not enter queue.json",
            )
            proc.send_signal(sig)
            out, err = proc.communicate(timeout=10.0)
            self.assertEqual(proc.returncode, expected_rc, msg=f"{out}\n{err}")
            self.assertEqual(self._queue_requests(), [])

    def test_sigkill_stops_remote_command_and_next_job_recovers(self) -> None:
        self._write_box("fake1", cls="fake", slots=1, mode="shared")
        pid_file = self.root / "kill9.pid"
        tmp_file = self.root / "kill9.pid.tmp"
        cmd = f"echo $$ > {tmp_file} && mv {tmp_file} {pid_file}; exec sleep 30"
        proc = self._spawn_cli(["fake1", "--est", "1m", "--", cmd])

        self.assertTrue(
            _wait_until(
                lambda: _read_pid_file(pid_file) is not None
                and len(self._slot_infos("fake1")) == 1,
                timeout_s=5.0,
            ),
            msg="remote job did not start in time",
        )
        remote_pid = _read_pid_file(pid_file)
        assert remote_pid is not None

        proc.kill()
        proc.wait(timeout=5.0)
        if proc.stdout is not None:
            proc.stdout.close()
        if proc.stderr is not None:
            proc.stderr.close()

        self.assertTrue(
            _wait_until(lambda: _pid_is_gone(remote_pid), timeout_s=5.0),
            msg=f"remote pid {remote_pid} did not stop after stdin EOF",
        )

        res2 = self._run_cli(["fake1", "--est", "1m", "--", "echo recovered"])
        self.assertEqual(res2.returncode, 0, msg=res2.stderr)
        self.assertIn("recovered", res2.stdout)
        self.assertEqual(self._queue_requests(), [])
        self.assertEqual(self._slot_infos("fake1"), [])

        entries = History(self.state_dir).entries()
        self.assertEqual(len(entries), 2)
        self.assertEqual(entries[0]["end"], "lost")
        self.assertEqual(entries[1]["rc"], 0)
        self.assertEqual(entries[1]["reason"], "done")

    def test_legacy_timeout_form_uses_timeout_estimate(self) -> None:
        res = self._run_cli(
            [
                "fake1",
                "--exclusive",
                "--wait",
                "2h",
                "--label",
                "suite3",
                "--",
                "timeout 85m true",
            ]
        )
        self.assertEqual(res.returncode, 0, msg=res.stderr)
        self.assertIn("box: --est not given; using 1h25m from timeout", res.stderr)
        entries = History(self.state_dir).entries()
        self.assertEqual(len(entries), 1)
        self.assertEqual(entries[0]["kind"], "exclusive")
        self.assertEqual(entries[0]["label"], "suite3")
        self.assertEqual(entries[0]["est_s"], 85 * 60)

    def test_unknown_box_exits_64(self) -> None:
        res = self._run_cli(["nosuchbox", "--est", "1m", "--", "true"])
        self.assertEqual(res.returncode, EX_USAGE, msg=res.stderr)
        self.assertIn("box: ", res.stderr)
        self.assertEqual(self._queue_requests(), [])


if __name__ == "__main__":
    unittest.main()
