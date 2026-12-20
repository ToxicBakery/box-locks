"""Unit and subprocess tests for boxq.copy and box-cp."""

from __future__ import annotations

import io
import os
from pathlib import Path
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock

from boxq import copy
from boxq.clock import Clock, hhmm
from boxq.config import BoxConfig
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
    pid_start,
    slot_lock_path,
    write_slot_info,
)
from boxq.model import QueueState, Request, Target
from boxq.store import QueueStore

REPO_ROOT = Path(__file__).resolve().parent.parent


def _wait_until(
    predicate: object,
    timeout_s: float = 5.0,
    step_s: float = 0.02,
) -> bool:
    """Poll predicate until it returns True or timeout_s ends."""
    assert callable(predicate)
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(step_s)
    return bool(predicate())


def _make_boxes() -> dict[str, BoxConfig]:
    """Build two test BoxConfig objects for argument checks."""
    b1 = BoxConfig(
        name="fake1",
        ssh="fake1-ssh",
        hosts=["fake1", "fake1-ssh", "192.0.2.11"],
        cls="fake",
        tags=[],
        slots=2,
        mode="shared",
        transport="local",
    )
    b2 = BoxConfig(
        name="fake2",
        ssh="fake2-ssh",
        hosts=["fake2", "fake2-ssh", "192.0.2.12"],
        cls="fake",
        tags=[],
        slots=2,
        mode="shared",
        transport="local",
    )
    return {"fake1": b1, "fake2": b2}


class TestCopyArgsAndLocalArgv(unittest.TestCase):
    """Unit tests for check_copy_args and local_argv."""

    def setUp(self) -> None:
        self.boxes = _make_boxes()
        self.box1 = self.boxes["fake1"]

    def test_valid_paths_and_user_prefix(self) -> None:
        argv = ["rsync", "-a", "/tmp/src", "fake1:/tmp/dst/"]
        self.assertEqual(copy.check_copy_args(self.box1, argv, self.boxes), [3])

        argv_user = ["rsync", "-a", "alice@fake1:/tmp/src", "./local"]
        self.assertEqual(copy.check_copy_args(self.box1, argv_user, self.boxes), [2])

        argv_ip = ["scp", "alice@192.0.2.11:/a", "fake1-ssh:/b"]
        self.assertEqual(copy.check_copy_args(self.box1, argv_ip, self.boxes), [1, 2])

    def test_other_box_and_unknown_host_refused(self) -> None:
        with self.assertRaises(BoxError) as ctx_other:
            copy.check_copy_args(
                self.box1,
                ["rsync", "-a", "/tmp/src", "fake2:/tmp/dst"],
                self.boxes,
            )
        self.assertEqual(ctx_other.exception.code, EX_USAGE)
        self.assertEqual(
            ctx_other.exception.message,
            "remote path 'fake2:/tmp/dst' is not on fake1",
        )

        with self.assertRaises(BoxError) as ctx_unk:
            copy.check_copy_args(
                self.box1,
                ["scp", "user@unknown:/tmp/x", "./y"],
                self.boxes,
            )
        self.assertEqual(ctx_unk.exception.code, EX_USAGE)
        self.assertEqual(
            ctx_unk.exception.message,
            "remote path 'user@unknown:/tmp/x' is not on fake1",
        )

    def test_option_values_and_equals_forms(self) -> None:
        argv_rsh = ["rsync", "-e", "ssh -p 22", "/tmp/src", "fake1:/tmp/dst"]
        self.assertEqual(copy.check_copy_args(self.box1, argv_rsh, self.boxes), [4])

        argv_rsh_eq = ["rsync", "--rsh=ssh", "/tmp/src", "fake1:/tmp/dst"]
        self.assertEqual(copy.check_copy_args(self.box1, argv_rsh_eq, self.boxes), [3])

        argv_excl = [
            "rsync",
            "--exclude",
            "a:b",
            "--filter",
            "- c:d",
            "-T",
            "other:/tmp",
            "/tmp/src",
            "fake1:/tmp/dst",
        ]
        self.assertEqual(copy.check_copy_args(self.box1, argv_excl, self.boxes), [8])

        argv_scp = [
            "scp",
            "-P",
            "22",
            "-o",
            "ProxyJump=x",
            "-o",
            "HostName=other:22",
            "fake1:/tmp/src",
            "./dst",
        ]
        self.assertEqual(copy.check_copy_args(self.box1, argv_scp, self.boxes), [7])

    def test_local_colon_after_slash_and_no_remote_path(self) -> None:
        argv_local_ok = ["rsync", "-a", "./a:b", "fake1:/tmp/dst"]
        self.assertEqual(
            copy.check_copy_args(self.box1, argv_local_ok, self.boxes),
            [3],
        )

        with self.assertRaises(BoxError) as ctx_none:
            copy.check_copy_args(
                self.box1,
                ["rsync", "-a", "./a:b", "/tmp/c:d"],
                self.boxes,
            )
        self.assertEqual(ctx_none.exception.code, EX_USAGE)
        self.assertEqual(
            ctx_none.exception.message,
            "no remote path names fake1; give <host>:<path>",
        )

    def test_non_copy_tool_and_double_dash(self) -> None:
        for bad in (["cp", "a", "b"], []):
            with self.assertRaises(BoxError) as ctx:
                copy.check_copy_args(self.box1, bad, self.boxes)
            self.assertEqual(ctx.exception.code, EX_USAGE)
            self.assertEqual(ctx.exception.message, "box-cp runs only rsync or scp")

        argv_dd = ["rsync", "-a", "--", "fake1:/tmp/src", "./dst"]
        self.assertEqual(copy.check_copy_args(self.box1, argv_dd, self.boxes), [3])

    def test_local_argv_strips_host_and_user_host(self) -> None:
        orig = ["rsync", "-a", "alice@fake1:/tmp/src:1", "fake1:/tmp/dst/"]
        rewritten = copy.local_argv(orig, [2, 3])
        self.assertEqual(rewritten, ["rsync", "-a", "/tmp/src:1", "/tmp/dst/"])
        # The caller list stays unchanged.
        self.assertEqual(orig[2], "alice@fake1:/tmp/src:1")

    def test_timeout_escalates_from_sigterm_to_sigkill(self) -> None:
        stub = (
            "import signal, time\n"
            "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
            "time.sleep(30)\n"
        )
        clock = Clock(scale=1800.0, epoch=time.time())
        cancel = threading.Event()
        got_signal: list[int] = []
        err_buf = io.StringIO()

        with (
            mock.patch.object(copy, "_STOP_KILL_DELAY_S", 0.2),
            mock.patch.object(copy, "_RUN_POLL_S", 0.02),
        ):
            t0 = time.monotonic()
            rc = copy._run_copy_process(
                run_argv=[sys.executable, "-c", stub],
                timeout_s=360,
                clock=clock,
                cancel=cancel,
                got_signal=got_signal,
                err=err_buf,
            )
            elapsed = time.monotonic() - t0

        self.assertEqual(rc, EX_HARDLIMIT)
        self.assertLess(elapsed, 5.0)
        self.assertIn(
            "box: the copy stopped at the 6m limit",
            err_buf.getvalue(),
        )


class TestCopySubprocess(unittest.TestCase):
    """Subprocess tests for python3 -m boxq.cli box-cp."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.conf_dir = self.root / "conf"
        self.state_dir = self.root / "state"
        self.fake_bin = self.root / "fakebin"
        self.conf_dir.mkdir(parents=True)
        self.state_dir.mkdir(parents=True)
        self.fake_bin.mkdir(parents=True)
        self.epoch = time.time()
        self._procs: list[subprocess.Popen[str]] = []
        self.addCleanup(self._cleanup_procs)
        self._write_box("fake1", cls="fake", slots=2, mode="shared")
        self._write_box("fake2", cls="fake", slots=2, mode="shared")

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
        transport: str = "local",
    ) -> None:
        lines = [
            f"ssh={name}",
            f"hosts={name}",
            f"class={cls}",
            f"slots={slots}",
            f"mode={mode}",
            f"transport={transport}",
        ]
        (self.conf_dir / f"{name}.conf").write_text(
            "\n".join(lines) + "\n", encoding="utf-8"
        )

    def _write_queue_conf(self, text: str) -> None:
        (self.conf_dir / "queue.conf").write_text(text, encoding="utf-8")

    def _install_fake_rsync(self, body: str) -> Path:
        """Write an executable fake rsync script into self.fake_bin."""
        path = self.fake_bin / "rsync"
        script = f"#!{sys.executable}\n{body}\n"
        path.write_text(script, encoding="utf-8")
        path.chmod(stat.S_IRWXU)
        return path

    def _install_copy_fake_rsync(self) -> Path:
        """Write a fake rsync that copies the first non-option path to the last."""
        body = (
            "import os, shutil, sys\n"
            "args = [a for a in sys.argv[1:] if not a.startswith('-')]\n"
            "src, dst = args[0], args[-1]\n"
            "if dst.endswith('/') or os.path.isdir(dst):\n"
            "    os.makedirs(dst, exist_ok=True)\n"
            "    dst = os.path.join(dst, os.path.basename(src))\n"
            "else:\n"
            "    parent = os.path.dirname(dst)\n"
            "    if parent:\n"
            "        os.makedirs(parent, exist_ok=True)\n"
            "shutil.copy2(src, dst)\n"
        )
        return self._install_fake_rsync(body)

    def _child_env(
        self,
        *,
        scale: float = 1.0,
        epoch: float | None = None,
        use_fake_bin: bool = False,
    ) -> dict[str, str]:
        env = os.environ.copy()
        env["BOX_CONF_DIR"] = str(self.conf_dir)
        env["BOX_STATE_DIR"] = str(self.state_dir)
        env["BOX_CLOCK_SCALE"] = str(scale)
        env["BOX_CLOCK_EPOCH"] = str(self.epoch if epoch is None else epoch)
        env["BOX_AGENT"] = "copy-test-agent"
        env.pop("BOX_LEAD_ADMIN", None)
        if use_fake_bin:
            env["PATH"] = f"{self.fake_bin}:{env.get('PATH', '')}"
        return env

    def _run_cp(
        self,
        args: list[str],
        *,
        scale: float = 1.0,
        epoch: float | None = None,
        use_fake_bin: bool = False,
        timeout_s: float = 15.0,
    ) -> subprocess.CompletedProcess[str]:
        from tests.fakebox.env import cli_argv

        return subprocess.run(
            cli_argv("box-cp", *args),
            cwd=str(REPO_ROOT),
            env=self._child_env(
                scale=scale,
                epoch=epoch,
                use_fake_bin=use_fake_bin,
            ),
            capture_output=True,
            text=True,
            timeout=timeout_s,
            check=False,
        )

    def _spawn_cp(
        self,
        args: list[str],
        *,
        scale: float = 1.0,
        epoch: float | None = None,
        use_fake_bin: bool = False,
    ) -> subprocess.Popen[str]:
        from tests.fakebox.env import cli_argv

        proc = subprocess.Popen(
            cli_argv("box-cp", *args),
            cwd=str(REPO_ROOT),
            env=self._child_env(
                scale=scale,
                epoch=epoch,
                use_fake_bin=use_fake_bin,
            ),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        self._procs.append(proc)
        return proc

    def _spawn_sleeper(self) -> subprocess.Popen[str]:
        """Start a live child process that stays up until stdin closes."""
        code = (
            "import sys\n"
            "sys.stdout.write('READY\\n')\n"
            "sys.stdout.flush()\n"
            "sys.stdin.read()\n"
        )
        proc = subprocess.Popen(
            [sys.executable, "-c", code],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        self._procs.append(proc)
        assert proc.stdout is not None
        self.assertEqual(proc.stdout.readline().strip(), "READY")
        return proc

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
        self.assertEqual(proc.stdout.readline().strip(), "READY")
        return proc

    def _write_waiting_exclusive(
        self,
        *,
        req_id: str,
        pid: int,
        box_name: str,
        allow_io: bool,
        now: float,
        real_now: float,
    ) -> None:
        pstart = pid_start(pid)
        assert pstart is not None
        req = Request(
            id=req_id,
            seq=160,
            agent="bench-agent",
            label="thermal",
            kind="exclusive",
            slots=2,
            est_s=1800,
            hard_s=2400,
            target=Target(boxes=[box_name]),
            allow_io=allow_io,
            pid=pid,
            pid_start=pstart,
            cwd=str(self.root),
            cmd="echo bench",
            submitted=now - 60.0,
            heartbeat=real_now,
            state="waiting",
        )
        store = QueueStore(self.state_dir)
        with store.locked(exclusive=True):
            state = QueueState(next_seq=161, requests=[req])
            store.save(state)

    def test_cp_command_and_usage_errors_give_64(self) -> None:
        res = self._run_cp(["fake1", "--", "cp", "a", "b"])
        self.assertEqual(res.returncode, EX_USAGE)
        self.assertIn("box: box-cp runs only rsync or scp", res.stderr)

        res_short = self._run_cp(["fake1", "--"])
        self.assertEqual(res_short.returncode, EX_USAGE)
        self.assertIn("box: usage: box-cp <box> -- rsync|scp <args>", res_short.stderr)

        res_no_dd = self._run_cp(["fake1", "rsync", "a", "fake1:/tmp/b"])
        self.assertEqual(res_no_dd.returncode, EX_USAGE)
        self.assertIn("box: put the copy command after --", res_no_dd.stderr)

        res_unk = self._run_cp(["nope", "--", "rsync", "a", "nope:/tmp/b"])
        self.assertEqual(res_unk.returncode, EX_USAGE)
        self.assertIn("unknown box 'nope'", res_unk.stderr)

    @unittest.skipIf(shutil.which("rsync") is None, "rsync is not installed")
    def test_real_rsync_copy_and_allow_io(self) -> None:
        src = self.root / "src.txt"
        src.write_text("payload-rsync\n", encoding="utf-8")
        dst_dir = self.root / "dst_rsync"
        dst_dir.mkdir()

        res = self._run_cp(["fake1", "--", "rsync", "-a", str(src), f"fake1:{dst_dir}/"])
        self.assertEqual(res.returncode, 0, msg=res.stderr)
        self.assertEqual((dst_dir / "src.txt").read_text(encoding="utf-8"), "payload-rsync\n")
        self.assertFalse(lock_busy(self.state_dir / "fake1" / "copy.lock.1"))

        bdir = self.state_dir / "fake1"
        holder = self._spawn_lock_holder(
            [slot_lock_path(bdir, 1), slot_lock_path(bdir, 2)]
        )
        try:
            info = {"kind": "exclusive", "allow_io": "1", "pid": str(holder.pid)}
            write_slot_info(bdir, 1, info)
            write_slot_info(bdir, 2, info)

            dst_io = self.root / "dst_rsync_io"
            dst_io.mkdir()
            res_io = self._run_cp(
                ["fake1", "--", "rsync", "-a", str(src), f"fake1:{dst_io}/"]
            )
            self.assertEqual(res_io.returncode, 0, msg=res_io.stderr)
            self.assertEqual(
                (dst_io / "src.txt").read_text(encoding="utf-8"), "payload-rsync\n"
            )
        finally:
            if holder.stdin is not None:
                holder.stdin.close()
            holder.wait(timeout=5.0)

    @unittest.skipIf(shutil.which("scp") is None, "scp is not installed")
    def test_real_scp_local_copy(self) -> None:
        src = self.root / "scp_src.txt"
        src.write_text("payload-scp\n", encoding="utf-8")
        dst = self.root / "scp_dst.txt"

        res = self._run_cp(["fake1", "--", "scp", str(src), f"fake1:{dst}"])
        self.assertEqual(res.returncode, 0, msg=res.stderr)
        self.assertEqual(dst.read_text(encoding="utf-8"), "payload-scp\n")
        self.assertFalse(lock_busy(self.state_dir / "fake1" / "copy.lock.1"))

    def test_local_copy_and_ssh_transport_preserve_argv(self) -> None:
        self._install_copy_fake_rsync()
        src = self.root / "local_src.txt"
        src.write_text("hello-copy\n", encoding="utf-8")
        dst_dir = self.root / "local_dst"

        res = self._run_cp(
            ["fake1", "--", "rsync", "-a", str(src), f"alice@fake1:{dst_dir}/"],
            use_fake_bin=True,
        )
        self.assertEqual(res.returncode, 0, msg=res.stderr)
        self.assertEqual(
            (dst_dir / "local_src.txt").read_text(encoding="utf-8"), "hello-copy\n"
        )
        self.assertFalse(lock_busy(self.state_dir / "fake1" / "copy.lock.1"))

        # Verify transport=ssh keeps host:path untouched without a real host.
        self._write_box("fake_ssh", cls="fake", slots=2, mode="shared", transport="ssh")
        record_file = self.root / "ssh_argv.txt"
        self._install_fake_rsync(
            "import pathlib, sys\n"
            f"pathlib.Path({str(record_file)!r}).write_text('\\n'.join(sys.argv[1:]), encoding='utf-8')\n"
        )
        res_ssh = self._run_cp(
            ["fake_ssh", "--", "rsync", "-a", str(src), "fake_ssh:/remote/dst/"],
            use_fake_bin=True,
        )
        self.assertEqual(res_ssh.returncode, 0, msg=res_ssh.stderr)
        self.assertEqual(
            record_file.read_text(encoding="utf-8").splitlines(),
            ["-a", str(src), "fake_ssh:/remote/dst/"],
        )

    def test_copy_max_1_with_held_lock_gives_75(self) -> None:
        self._install_copy_fake_rsync()
        self._write_queue_conf("copy_max=1\n")
        bdir = self.state_dir / "fake1"
        holder = self._spawn_lock_holder([bdir / "copy.lock.1"])
        try:
            res = self._run_cp(
                ["fake1", "--", "rsync", "-a", "a", "fake1:/tmp/b"],
                use_fake_bin=True,
            )
            self.assertEqual(res.returncode, EX_REFUSED)
            self.assertIn(
                "box: 1 copies already run to fake1; try again later",
                res.stderr,
            )

            # With copy_max=2 and copy.lock.1 held, copy.lock.2 succeeds.
            self._write_queue_conf("copy_max=2\n")
            src = self.root / "slot2_src.txt"
            src.write_text("slot2\n", encoding="utf-8")
            dst = self.root / "slot2_dst.txt"
            res_ok = self._run_cp(
                ["fake1", "--", "rsync", "-a", str(src), f"fake1:{dst}"],
                use_fake_bin=True,
            )
            self.assertEqual(res_ok.returncode, 0, msg=res_ok.stderr)
            self.assertEqual(dst.read_text(encoding="utf-8"), "slot2\n")
            self.assertFalse(lock_busy(bdir / "copy.lock.2"))
        finally:
            if holder.stdin is not None:
                holder.stdin.close()
            holder.wait(timeout=5.0)

    def test_main_cp_returns_copy_exit_code_and_releases_lock(self) -> None:
        self._install_fake_rsync("import sys\nsys.exit(23)\n")
        env = self._child_env(use_fake_bin=True)
        rc = copy.main_cp(["fake1", "--", "rsync", "-a", "a", "fake1:/tmp/b"], env=env)
        self.assertEqual(rc, 23)
        self.assertFalse(lock_busy(self.state_dir / "fake1" / "copy.lock.1"))

    def test_hold_and_off_refused_and_exclusive_only_permitted(self) -> None:
        self._install_copy_fake_rsync()
        src = self.root / "mode_src.txt"
        src.write_text("ok\n", encoding="utf-8")
        dst = self.root / "mode_dst.txt"

        self._write_box("fake1", mode="hold")
        res_hold = self._run_cp(
            ["fake1", "--", "rsync", "-a", str(src), f"fake1:{dst}"],
            use_fake_bin=True,
        )
        self.assertEqual(res_hold.returncode, EX_REFUSED)
        self.assertIn("box: fake1 is held by the owner", res_hold.stderr)

        self._write_box("fake1", mode="off")
        res_off = self._run_cp(
            ["fake1", "--", "rsync", "-a", str(src), f"fake1:{dst}"],
            use_fake_bin=True,
        )
        self.assertEqual(res_off.returncode, EX_REFUSED)
        self.assertIn("box: fake1 is off (owner pause)", res_off.stderr)

        self._write_box("fake1", mode="exclusive-only")
        res_xo = self._run_cp(
            ["fake1", "--", "rsync", "-a", str(src), f"fake1:{dst}"],
            use_fake_bin=True,
        )
        self.assertEqual(res_xo.returncode, 0, msg=res_xo.stderr)
        self.assertEqual(dst.read_text(encoding="utf-8"), "ok\n")

    def test_copy_permitted_in_drain(self) -> None:
        self._install_copy_fake_rsync()
        src = self.root / "drain_src.txt"
        src.write_text("drain-ok\n", encoding="utf-8")
        dst = self.root / "drain_dst.txt"

        self._write_box("fake1", mode="drain")
        res = self._run_cp(
            ["fake1", "--", "rsync", "-a", str(src), f"fake1:{dst}"],
            use_fake_bin=True,
        )
        self.assertEqual(res.returncode, 0, msg=res.stderr)
        self.assertEqual(dst.read_text(encoding="utf-8"), "drain-ok\n")
        self.assertFalse(lock_busy(self.state_dir / "fake1" / "copy.lock.1"))

    def test_exclusive_job_blocks_unless_allow_io_is_1(self) -> None:
        self._install_copy_fake_rsync()
        src = self.root / "io_src.txt"
        src.write_text("io-ok\n", encoding="utf-8")
        dst = self.root / "io_dst.txt"

        bdir = self.state_dir / "fake1"
        holder = self._spawn_lock_holder(
            [slot_lock_path(bdir, 1), slot_lock_path(bdir, 2)]
        )
        try:
            info_block = {"kind": "exclusive", "allow_io": "0", "pid": str(holder.pid)}
            write_slot_info(bdir, 1, info_block)
            write_slot_info(bdir, 2, info_block)

            res_block = self._run_cp(
                ["fake1", "--", "rsync", "-a", str(src), f"fake1:{dst}"],
                use_fake_bin=True,
            )
            self.assertEqual(res_block.returncode, EX_REFUSED)
            self.assertIn(
                "box: an exclusive job runs on fake1; copy after it ends",
                res_block.stderr,
            )

            info_allow = {"kind": "exclusive", "allow_io": "1", "pid": str(holder.pid)}
            write_slot_info(bdir, 1, info_allow)
            write_slot_info(bdir, 2, info_allow)

            res_allow = self._run_cp(
                ["fake1", "--", "rsync", "-a", str(src), f"fake1:{dst}"],
                use_fake_bin=True,
            )
            self.assertEqual(res_allow.returncode, 0, msg=res_allow.stderr)
            self.assertEqual(dst.read_text(encoding="utf-8"), "io-ok\n")
        finally:
            if holder.stdin is not None:
                holder.stdin.close()
            holder.wait(timeout=5.0)

    def test_waiting_exclusive_request_near_eta_refuses_copy(self) -> None:
        self._install_copy_fake_rsync()
        src = self.root / "q_src.txt"
        src.write_text("q-ok\n", encoding="utf-8")
        dst = self.root / "q_dst.txt"

        waiter = self._spawn_sleeper()
        bdir = self.state_dir / "fake1"
        slot_holder = self._spawn_lock_holder([slot_lock_path(bdir, 1)])
        try:
            now = time.time()
            # A shared job ends in 15 min, so q160 starts within the 30m limit.
            start_ts = now - 300.0
            write_slot_info(
                bdir,
                1,
                {
                    "kind": "shared",
                    "pid": str(slot_holder.pid),
                    "id": "q159",
                    "est_s": "1200",
                    "hard_s": "1800",
                    "start_ts": str(start_ts),
                },
            )
            self._write_waiting_exclusive(
                req_id="q160",
                pid=waiter.pid,
                box_name="fake1",
                allow_io=False,
                now=now,
                real_now=now,
            )

            res = self._run_cp(
                ["fake1", "--", "rsync", "-a", str(src), f"fake1:{dst}"],
                use_fake_bin=True,
            )
            self.assertEqual(res.returncode, EX_REFUSED)
            eta_text = hhmm(start_ts + 1200.0)
            self.assertIn(
                f"box: an exclusive job (q160) starts on fake1 at about {eta_text}, "
                "within the 30m copy limit; put the copy into the job (--push/--pull) "
                "or copy after it",
                res.stderr,
            )

            # A queued exclusive request for fake1 does not block copies to fake2.
            dst2 = self.root / "q_dst2.txt"
            res_other = self._run_cp(
                ["fake2", "--", "rsync", "-a", str(src), f"fake2:{dst2}"],
                use_fake_bin=True,
            )
            self.assertEqual(res_other.returncode, 0, msg=res_other.stderr)
            self.assertEqual(dst2.read_text(encoding="utf-8"), "q-ok\n")

            # A queued exclusive request with allow_io=True permits copies.
            self._write_waiting_exclusive(
                req_id="q160",
                pid=waiter.pid,
                box_name="fake1",
                allow_io=True,
                now=now,
                real_now=now,
            )
            res_allow = self._run_cp(
                ["fake1", "--", "rsync", "-a", str(src), f"fake1:{dst}"],
                use_fake_bin=True,
            )
            self.assertEqual(res_allow.returncode, 0, msg=res_allow.stderr)
            self.assertEqual(dst.read_text(encoding="utf-8"), "q-ok\n")

            # When ETA is past 30 min, box-cp permits the copy.
            write_slot_info(
                bdir,
                1,
                {
                    "kind": "shared",
                    "pid": str(slot_holder.pid),
                    "id": "q159",
                    "est_s": "3900",
                    "hard_s": "4875",
                    "start_ts": str(start_ts),
                },
            )
            self._write_waiting_exclusive(
                req_id="q160",
                pid=waiter.pid,
                box_name="fake1",
                allow_io=False,
                now=now,
                real_now=now,
            )
            dst3 = self.root / "q_dst3.txt"
            res_far = self._run_cp(
                ["fake1", "--", "rsync", "-a", str(src), f"fake1:{dst3}"],
                use_fake_bin=True,
            )
            self.assertEqual(res_far.returncode, 0, msg=res_far.stderr)
            self.assertEqual(dst3.read_text(encoding="utf-8"), "q-ok\n")
        finally:
            for proc in (waiter, slot_holder):
                if proc.stdin is not None:
                    proc.stdin.close()
                proc.wait(timeout=5.0)

    def test_timeout_with_scale_1800_exits_76(self) -> None:
        # Use a fake rsync in a temporary PATH folder that sleeps until SIGTERM.
        # This keeps the timeout test reliable without a real rsync binary or FIFO race.
        # At BOX_CLOCK_SCALE=1800, the 30m (1800s) copy_timeout is 1.0 real second.
        pid_file = self.root / "slow_copy.pid"
        self._install_fake_rsync(
            "import os, pathlib, time\n"
            f"pathlib.Path({str(pid_file)!r}).write_text(str(os.getpid()), encoding='utf-8')\n"
            "time.sleep(30)\n"
        )

        t0 = time.monotonic()
        res = self._run_cp(
            ["fake1", "--", "rsync", "-a", "a", "fake1:/tmp/b"],
            scale=1800.0,
            epoch=time.time(),
            use_fake_bin=True,
            timeout_s=15.0,
        )
        elapsed = time.monotonic() - t0

        self.assertEqual(res.returncode, EX_HARDLIMIT, msg=res.stderr)
        self.assertGreaterEqual(elapsed, 0.7)
        self.assertLess(elapsed, 6.0)
        self.assertIn("box: the copy stopped at the 30m limit", res.stderr)
        self.assertFalse(lock_busy(self.state_dir / "fake1" / "copy.lock.1"))
        self.assertTrue(pid_file.exists())
        child_pid = int(pid_file.read_text(encoding="utf-8").strip())
        self.assertTrue(_wait_until(lambda: not pid_alive(child_pid, None), timeout_s=3.0))

    def test_sigterm_and_sigint_stop_copy_and_release_lock(self) -> None:
        for sig, expected_rc in (
            (signal.SIGTERM, EX_CANCELLED),
            (signal.SIGINT, 130),
        ):
            with self.subTest(signal=sig.name):
                pid_file = self.root / f"sig_{sig.name}.pid"
                self._install_fake_rsync(
                    "import os, pathlib, time\n"
                    f"pathlib.Path({str(pid_file)!r}).write_text(str(os.getpid()), encoding='utf-8')\n"
                    "time.sleep(30)\n"
                )
                proc = self._spawn_cp(
                    ["fake1", "--", "rsync", "-a", "a", "fake1:/tmp/b"],
                    use_fake_bin=True,
                )
                self.assertTrue(
                    _wait_until(
                        lambda pf=pid_file: pf.exists() and pf.stat().st_size > 0,
                        timeout_s=5.0,
                    )
                )
                child_pid = int(pid_file.read_text(encoding="utf-8").strip())
                self.assertTrue(lock_busy(self.state_dir / "fake1" / "copy.lock.1"))

                proc.send_signal(sig)
                rc = proc.wait(timeout=10.0)
                self.assertEqual(rc, expected_rc)
                self.assertTrue(
                    _wait_until(lambda p=child_pid: not pid_alive(p, None), timeout_s=3.0)
                )
                self.assertFalse(lock_busy(self.state_dir / "fake1" / "copy.lock.1"))


if __name__ == "__main__":
    unittest.main()
