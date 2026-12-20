"""Tests for boxq.remote and boxq/remote_wrap.sh."""

from __future__ import annotations

import os
from pathlib import Path
import shlex
import shutil
import signal
import subprocess
import tempfile
import time
import unittest

from boxq.config import BoxConfig
from boxq.remote import WRAPPER, env_prefix, job_env, remote_command


def _local_box(name: str = "fake-1") -> BoxConfig:
    """Return a BoxConfig with local transport."""
    return BoxConfig(
        name=name,
        ssh=name,
        hosts=[name],
        cls="fake",
        tags=[],
        slots=2,
        mode="shared",
        transport="local",
    )


def _ssh_box(name: str = "worker-01", ssh: str = "worker-01-ssh") -> BoxConfig:
    """Return a BoxConfig with ssh transport."""
    return BoxConfig(
        name=name,
        ssh=ssh,
        hosts=[name, ssh],
        cls="worker",
        tags=[],
        slots=2,
        mode="shared",
        transport="ssh",
    )


def _pid_alive(pid: int) -> bool:
    """Return True if pid exists in the process table."""
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _descendant_pids(root_pid: int) -> list[int]:
    """Return all descendant pids of root_pid from /proc."""
    children: dict[int, list[int]] = {}
    proc_root = Path("/proc")
    for entry in proc_root.iterdir():
        if not entry.name.isdigit():
            continue
        pid = int(entry.name)
        try:
            stat_text = (entry / "stat").read_text(encoding="utf-8")
        except OSError:
            continue
        rparen = stat_text.rfind(")")
        if rparen < 0:
            continue
        fields = stat_text[rparen + 2 :].split()
        if len(fields) < 2:
            continue
        ppid = int(fields[1])
        children.setdefault(ppid, []).append(pid)

    found: list[int] = []
    stack = list(children.get(root_pid, []))
    while stack:
        cur = stack.pop()
        found.append(cur)
        stack.extend(children.get(cur, []))
    return found


def _proc_comm(pid: int) -> str:
    """Return the process command name from /proc, or empty text."""
    try:
        return Path(f"/proc/{pid}/comm").read_text(encoding="utf-8").strip()
    except OSError:
        return ""


class TestRemoteHelpers(unittest.TestCase):
    """Tests for env_prefix, job_env, and remote_command format rules."""

    def test_wrapper_path_exists(self) -> None:
        self.assertTrue(WRAPPER.is_file())
        self.assertEqual(WRAPPER.name, "remote_wrap.sh")

    def test_env_prefix_empty(self) -> None:
        self.assertEqual(env_prefix({}), "")

    def test_env_prefix_order_and_quoting(self) -> None:
        env = {
            "K1": "plain",
            "K2": "a b",
            "K3": "x'y\"$z\\",
        }
        expected = (
            "export "
            f"K1={shlex.quote('plain')} "
            f"K2={shlex.quote('a b')} "
            f"K3={shlex.quote(env['K3'])}; "
        )
        self.assertEqual(env_prefix(env), expected)

    def test_env_prefix_bad_key_raises(self) -> None:
        with self.assertRaises(ValueError):
            env_prefix({"BAD KEY": "1"})
        with self.assertRaises(ValueError):
            env_prefix({"1BAD": "1"})

    def test_job_env(self) -> None:
        result = job_env("worker-01", "q142", 1800, 2400)
        self.assertEqual(
            list(result.items()),
            [
                ("BOX_NAME", "worker-01"),
                ("BOX_REQUEST_ID", "q142"),
                ("BOX_EST_S", "1800"),
                ("BOX_HARD_S", "2400"),
            ],
        )

    def test_local_argv_and_time_format(self) -> None:
        box = _local_box()
        argv = remote_command(
            box,
            "echo hi",
            {"A": "1"},
            hard_real_s=0.25,
            kill_delay_s=60.0,
            eof_delay_s=0.5,
        )
        self.assertEqual(
            argv,
            ["bash", str(WRAPPER), "0.25", "60", "0.5", "export A=1; echo hi"],
        )

    def test_time_format_zero_and_tiny(self) -> None:
        box = _local_box()
        argv_zero = remote_command(box, "true", {}, hard_real_s=0.0)
        self.assertEqual(argv_zero[2:5], ["0", "60", "30"])

        argv_tiny = remote_command(box, "true", {}, hard_real_s=0.0001)
        self.assertEqual(argv_tiny[2], "0.001")

        argv_frac = remote_command(
            box, "true", {}, hard_real_s=1.1256, kill_delay_s=2.500, eof_delay_s=10
        )
        self.assertEqual(argv_frac[2:5], ["1.126", "2.5", "10"])

    def test_bad_time_raises(self) -> None:
        box = _local_box()
        with self.assertRaises(ValueError):
            remote_command(box, "true", {}, hard_real_s=-1)
        with self.assertRaises(ValueError):
            remote_command(box, "true", {}, hard_real_s=float("inf"))
        with self.assertRaises(ValueError):
            remote_command(box, "true", {}, hard_real_s=float("nan"))

    def test_unknown_transport_raises(self) -> None:
        box = _local_box()
        box.transport = "other"
        with self.assertRaises(ValueError):
            remote_command(box, "true", {}, hard_real_s=10)

    def test_ssh_command_argv_and_parse(self) -> None:
        box = _ssh_box(name="worker-01", ssh="worker-01-alias")
        env = job_env("worker-01", "q7", 600, 1200)
        cmd = "printf '%s' \"a'b$c\\d\""
        argv = remote_command(
            box,
            cmd,
            env,
            hard_real_s=1200,
            kill_delay_s=60,
            eof_delay_s=30,
        )
        self.assertEqual(
            argv[:-1],
            [
                "ssh",
                "-o",
                "BatchMode=yes",
                "-o",
                "ServerAliveInterval=30",
                "-o",
                "ServerAliveCountMax=6",
                "worker-01-alias",
            ],
        )
        parsed = shlex.split(argv[-1])
        self.assertEqual(
            parsed,
            [
                "bash",
                "-c",
                WRAPPER.read_text(encoding="utf-8"),
                "boxwrap",
                "1200",
                "60",
                "30",
                env_prefix(env) + cmd,
            ],
        )


class TestRemoteWrapperSyntax(unittest.TestCase):
    """Syntax and lint checks for remote_wrap.sh."""

    def test_bash_syntax(self) -> None:
        res = subprocess.run(
            ["bash", "-n", str(WRAPPER)],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
        self.assertEqual(res.returncode, 0, res.stderr)

    def test_bash_posix_syntax(self) -> None:
        res = subprocess.run(
            ["bash", "--posix", "-n", str(WRAPPER)],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
        self.assertEqual(res.returncode, 0, res.stderr)

    def test_shellcheck(self) -> None:
        if shutil.which("shellcheck") is None:
            self.skipTest("shellcheck is not installed")
        res = subprocess.run(
            ["shellcheck", "-s", "bash", str(WRAPPER)],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
        self.assertEqual(res.returncode, 0, res.stdout + res.stderr)


class TestRemoteWrapperRuntime(unittest.TestCase):
    """Runtime tests for remote_wrap.sh through remote_command."""

    def setUp(self) -> None:
        self.box = _local_box()
        self.tmpdir = Path(tempfile.mkdtemp(prefix="boxq-remote-test-"))
        self._procs: list[subprocess.Popen[str]] = []
        self._pids: set[int] = set()

    def tearDown(self) -> None:
        for proc in self._procs:
            if proc.poll() is None:
                try:
                    proc.terminate()
                    proc.wait(timeout=1.0)
                except (OSError, subprocess.TimeoutExpired):
                    try:
                        proc.kill()
                        proc.wait(timeout=1.0)
                    except (OSError, subprocess.TimeoutExpired):
                        pass
            for stream in (proc.stdin, proc.stdout, proc.stderr):
                if stream is not None:
                    try:
                        stream.close()
                    except OSError:
                        pass
        for pid in list(self._pids):
            if _pid_alive(pid):
                try:
                    os.kill(pid, signal.SIGKILL)
                except OSError:
                    pass
        shutil.rmtree(self.tmpdir, ignore_errors=True)

    def _start(self, argv: list[str]) -> subprocess.Popen[str]:
        proc = subprocess.Popen(
            argv,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        self._procs.append(proc)
        return proc

    def _run_keep_stdin(
        self, argv: list[str], timeout_s: float = 5.0
    ) -> tuple[int, str, str]:
        proc = self._start(argv)
        rc = proc.wait(timeout=timeout_s)
        assert proc.stdout is not None
        assert proc.stderr is not None
        out = proc.stdout.read()
        err = proc.stderr.read()
        return rc, out, err

    def _wait_pid_file(self, path: Path, count: int, timeout_s: float = 2.0) -> list[int]:
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            if path.exists():
                lines = [ln.strip() for ln in path.read_text(encoding="utf-8").splitlines() if ln.strip()]
                if len(lines) >= count:
                    pids = [int(ln) for ln in lines[:count]]
                    self._pids.update(pids)
                    return pids
            time.sleep(0.02)
        self.fail(f"pid file {path} did not get {count} pids within {timeout_s}s")

    def test_normal_command_stdout_and_exit_codes(self) -> None:
        argv0 = remote_command(self.box, "printf 'hello world\\n'", {}, hard_real_s=5)
        rc0, out0, err0 = self._run_keep_stdin(argv0)
        self.assertEqual(rc0, 0, err0)
        self.assertEqual(out0, "hello world\n")

        argv3 = remote_command(self.box, "exit 3", {}, hard_real_s=5)
        rc3, _, err3 = self._run_keep_stdin(argv3)
        self.assertEqual(rc3, 3, err3)

    def test_env_prefix_visible_in_command(self) -> None:
        env = job_env("fake-1", "q99", 1800, 2400)
        cmd = 'printf "%s|%s|%s|%s\\n" "$BOX_NAME" "$BOX_REQUEST_ID" "$BOX_EST_S" "$BOX_HARD_S"'
        argv = remote_command(self.box, cmd, env, hard_real_s=5)
        rc, out, err = self._run_keep_stdin(argv)
        self.assertEqual(rc, 0, err)
        self.assertEqual(out, "fake-1|q99|1800|2400\n")

    def test_special_characters_kept_local_and_ssh_remote(self) -> None:
        cmd = r"""printf '%s|%s|%s|%s\n' "'" '"' '$VAR' '\'"""
        argv = remote_command(self.box, cmd, {}, hard_real_s=5)
        rc, out, err = self._run_keep_stdin(argv)
        self.assertEqual(rc, 0, err)
        self.assertEqual(out, "'|\"|$VAR|\\\n")

        ssh_argv = remote_command(_ssh_box(), cmd, {"TAG": "a'b\"$c\\d"}, hard_real_s=5)
        parsed_remote = shlex.split(ssh_argv[-1])
        rc2, out2, err2 = self._run_keep_stdin(parsed_remote)
        self.assertEqual(rc2, 0, err2)
        self.assertEqual(out2, "'|\"|$VAR|\\\n")

    def test_hard_limit_stops_child_tree(self) -> None:
        pid_file = self.tmpdir / "tree.pids"
        cmd = (
            "sleep 30 & p1=$!; "
            "sleep 30 & p2=$!; "
            f'printf "%s\\n%s\\n%s\\n" "$$" "$p1" "$p2" > {shlex.quote(str(pid_file))}; '
            "wait"
        )
        argv = remote_command(self.box, cmd, {}, hard_real_s=0.5, kill_delay_s=5, eof_delay_s=5)
        t0 = time.monotonic()
        proc = self._start(argv)
        pids = self._wait_pid_file(pid_file, 3)
        rc = proc.wait(timeout=3)
        elapsed = time.monotonic() - t0

        self.assertEqual(rc, 124)
        self.assertLess(elapsed, 1.5)
        for pid in pids:
            self.assertFalse(_pid_alive(pid), f"pid {pid} still lives after hard limit")

    def test_hard_limit_sigkill_when_term_blocked(self) -> None:
        pid_file = self.tmpdir / "noterm.pids"
        cmd = (
            "trap '' TERM; "
            "sleep 30 & p1=$!; "
            f'printf "%s\\n%s\\n" "$$" "$p1" > {shlex.quote(str(pid_file))}; '
            "wait"
        )
        argv = remote_command(
            self.box, cmd, {}, hard_real_s=0.5, kill_delay_s=0.5, eof_delay_s=5
        )
        t0 = time.monotonic()
        proc = self._start(argv)
        pids = self._wait_pid_file(pid_file, 2)
        rc = proc.wait(timeout=4)
        elapsed = time.monotonic() - t0

        self.assertEqual(rc, 124)
        self.assertGreaterEqual(elapsed, 0.85)
        self.assertLess(elapsed, 2.5)
        for pid in pids:
            self.assertFalse(_pid_alive(pid), f"pid {pid} still lives after SIGKILL")

    def test_hard_limit_direct_trap_sleep_dies_by_sigkill(self) -> None:
        argv = remote_command(
            self.box,
            "trap '' TERM; sleep 30",
            {},
            hard_real_s=0.5,
            kill_delay_s=0.5,
            eof_delay_s=5,
        )
        t0 = time.monotonic()
        proc = self._start(argv)
        rc = proc.wait(timeout=4)
        elapsed = time.monotonic() - t0
        self.assertEqual(rc, 124)
        self.assertGreaterEqual(elapsed, 0.85)
        self.assertLess(elapsed, 2.5)

    def test_stdin_eof_stops_tree(self) -> None:
        pid_file = self.tmpdir / "eof.pids"
        cmd = (
            "sleep 30 & p1=$!; "
            "sleep 30 & p2=$!; "
            f'printf "%s\\n%s\\n%s\\n" "$$" "$p1" "$p2" > {shlex.quote(str(pid_file))}; '
            "wait"
        )
        argv = remote_command(
            self.box, cmd, {}, hard_real_s=30, kill_delay_s=30, eof_delay_s=0.5
        )
        proc = self._start(argv)
        pids = self._wait_pid_file(pid_file, 3)

        t0 = time.monotonic()
        assert proc.stdin is not None
        proc.stdin.close()
        rc = proc.wait(timeout=3)
        elapsed = time.monotonic() - t0

        self.assertNotEqual(rc, 0)
        self.assertNotEqual(rc, 124)
        self.assertLess(elapsed, 1.5)
        for pid in pids:
            self.assertFalse(_pid_alive(pid), f"pid {pid} still lives after EOF")

    def test_stdin_eof_sigkill_when_term_blocked(self) -> None:
        pid_file = self.tmpdir / "eof-noterm.pids"
        cmd = (
            "trap '' TERM; "
            "sleep 30 & p1=$!; "
            f'printf "%s\\n%s\\n" "$$" "$p1" > {shlex.quote(str(pid_file))}; '
            "wait"
        )
        argv = remote_command(
            self.box, cmd, {}, hard_real_s=30, kill_delay_s=30, eof_delay_s=0.5
        )
        proc = self._start(argv)
        pids = self._wait_pid_file(pid_file, 2)

        t0 = time.monotonic()
        assert proc.stdin is not None
        proc.stdin.close()
        rc = proc.wait(timeout=3)
        elapsed = time.monotonic() - t0

        self.assertNotEqual(rc, 0)
        self.assertNotEqual(rc, 124)
        self.assertGreaterEqual(elapsed, 0.4)
        self.assertLess(elapsed, 2.0)
        for pid in pids:
            self.assertFalse(_pid_alive(pid), f"pid {pid} still lives after EOF SIGKILL")

    def test_command_does_not_read_wrapper_stdin(self) -> None:
        argv = remote_command(self.box, "cat", {}, hard_real_s=5)
        t0 = time.monotonic()
        proc = self._start(argv)
        rc = proc.wait(timeout=2)
        elapsed = time.monotonic() - t0
        assert proc.stdout is not None
        out = proc.stdout.read()

        self.assertEqual(rc, 0)
        self.assertEqual(out, "")
        self.assertLess(elapsed, 1.0)

    def test_hard_zero_means_no_limit(self) -> None:
        argv = remote_command(
            self.box,
            "sleep 1; printf 'done\\n'",
            {},
            hard_real_s=0,
            kill_delay_s=0.2,
            eof_delay_s=0.5,
        )
        t0 = time.monotonic()
        proc = self._start(argv)
        rc = proc.wait(timeout=4)
        elapsed = time.monotonic() - t0
        assert proc.stdout is not None
        out = proc.stdout.read()

        self.assertEqual(rc, 0)
        self.assertEqual(out, "done\n")
        self.assertGreaterEqual(elapsed, 0.9)

    def test_no_leftover_sleep_after_normal_end(self) -> None:
        ready = self.tmpdir / "ready"
        go = self.tmpdir / "go"
        cmd = (
            f"printf '1\\n' > {shlex.quote(str(ready))}; "
            f"while [ ! -f {shlex.quote(str(go))} ]; do sleep 0.02; done"
        )
        argv = remote_command(
            self.box, cmd, {}, hard_real_s=30, kill_delay_s=30, eof_delay_s=30
        )
        proc = self._start(argv)

        deadline = time.monotonic() + 2.0
        sleep_pids: list[int] = []
        while time.monotonic() < deadline:
            if ready.exists():
                desc = _descendant_pids(proc.pid)
                sleep_pids = [pid for pid in desc if _proc_comm(pid) == "sleep"]
                if sleep_pids:
                    break
            time.sleep(0.02)

        self.assertTrue(sleep_pids, "timer sleep child did not start")
        self._pids.update(sleep_pids)

        t_end_cmd = time.monotonic()
        go.write_text("1\n", encoding="utf-8")
        rc = proc.wait(timeout=2)
        elapsed_after_go = time.monotonic() - t_end_cmd

        self.assertEqual(rc, 0)
        self.assertLess(elapsed_after_go, 0.5)
        for pid in sleep_pids:
            self.assertFalse(_pid_alive(pid), f"leftover sleep pid {pid} still lives")


if __name__ == "__main__":
    unittest.main()
