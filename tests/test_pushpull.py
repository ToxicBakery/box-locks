"""Unit and subprocess tests for --push and --pull transfers."""

from __future__ import annotations

import io
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock

from boxq import cli, copy, runner
from boxq.clock import Clock
from boxq.config import BoxConfig, QueueConfig
from boxq.errors import BoxError, EX_CANCELLED, EX_HARDLIMIT, EX_USAGE
from boxq.history import History
from boxq.liveness import slot_busy, slot_lock_path, take_lock
from boxq.model import Request, Target
from boxq.runner import Started, run_job
from boxq.store import QueueStore

REPO_ROOT = Path(__file__).resolve().parent.parent


def _make_box(
    name: str = "fake1",
    *,
    ssh: str | None = None,
    transport: str = "local",
    copy_tool: str = "rsync",
) -> BoxConfig:
    """Build one BoxConfig object for transfer tests."""
    ssh_name = name if ssh is None else ssh
    return BoxConfig(
        name=name,
        ssh=ssh_name,
        hosts=[name, ssh_name] if ssh_name != name else [name],
        cls="fake",
        tags=[],
        slots=2,
        mode="shared",
        transport=transport,
        copy_tool=copy_tool,
    )


def _make_started(
    *,
    box: BoxConfig,
    req_id: str = "q12",
    seq: int = 12,
    est_s: int = 60,
    hard_s: int = 660,
    started_ts: float = 1_800_000_000.0,
    slots: list[int] | None = None,
    fds: list[int] | None = None,
) -> Started:
    """Build one Started object for run_job unit tests."""
    req = Request(
        id=req_id,
        seq=seq,
        agent="agent-a",
        label="xfer",
        kind="shared",
        slots=1,
        est_s=est_s,
        hard_s=hard_s,
        target=Target(boxes=[box.name]),
        prefer=None,
        allow_io=False,
        limit_free=False,
        settle_s=0,
        pid=os.getpid(),
        pid_start=1,
        cwd=str(REPO_ROOT),
        cmd="true",
        submitted=started_ts - 5.0,
        wait_until=started_ts + 60.0,
        heartbeat=time.time(),
        priority=0,
        round=0,
        frozen=False,
        sub=0,
        reserved_box=None,
        state="running",
        box=box.name,
        started=started_ts,
    )
    return Started(
        request=req,
        box=box,
        slots=[1] if slots is None else slots,
        fds=[] if fds is None else fds,
    )


class TestSplitSpecAndTransferArgv(unittest.TestCase):
    """Unit tests for split_spec, transfer_argv, and run_transfers."""

    def test_split_spec_valid_and_first_colon(self) -> None:
        self.assertEqual(copy.split_spec("a:b", "--push"), ("a", "b"))
        self.assertEqual(copy.split_spec("a:b:c", "--push"), ("a", "b:c"))
        self.assertEqual(
            copy.split_spec("/rem/file:/loc/dir/", "--pull"),
            ("/rem/file", "/loc/dir/"),
        )

    def test_split_spec_invalid_raises_usage(self) -> None:
        for bad in ("nocolon", ":dst", "src:", "", ":"):
            with self.subTest(option="--push", bad=bad):
                with self.assertRaises(BoxError) as ctx:
                    copy.split_spec(bad, "--push")
                self.assertEqual(ctx.exception.code, EX_USAGE)
                self.assertEqual(ctx.exception.message, "--push needs LOCAL:REMOTE")

        for bad in ("nocolon", ":dst", "src:", "", ":"):
            with self.subTest(option="--pull", bad=bad):
                with self.assertRaises(BoxError) as ctx:
                    copy.split_spec(bad, "--pull")
                self.assertEqual(ctx.exception.code, EX_USAGE)
                self.assertEqual(ctx.exception.message, "--pull needs REMOTE:LOCAL")

    def test_validate_checks_push_and_pull_specs(self) -> None:
        boxes = {"fake1": _make_box("fake1")}
        qconf = QueueConfig()

        args_bad_push = cli.parse_run_args(
            ["fake1", "--est", "1m", "--push", "nocolon", "--", "true"]
        )
        with self.assertRaises(BoxError) as ctx_push:
            runner.validate(args_bad_push, boxes, qconf)
        self.assertEqual(ctx_push.exception.code, EX_USAGE)
        self.assertEqual(ctx_push.exception.message, "--push needs LOCAL:REMOTE")

        args_bad_pull = cli.parse_run_args(
            ["fake1", "--est", "1m", "--pull", "onlyremote:", "--", "true"]
        )
        with self.assertRaises(BoxError) as ctx_pull:
            runner.validate(args_bad_pull, boxes, qconf)
        self.assertEqual(ctx_pull.exception.code, EX_USAGE)
        self.assertEqual(ctx_pull.exception.message, "--pull needs REMOTE:LOCAL")

        args_ok = cli.parse_run_args(
            [
                "fake1",
                "--est",
                "1m",
                "--push",
                "a:b",
                "--pull",
                "c:d",
                "--",
                "true",
            ]
        )
        validated = runner.validate(args_ok, boxes, qconf)
        self.assertEqual(validated.est_s, 60)

    def test_transfer_argv_ssh_rsync_and_scp(self) -> None:
        box_rsync = _make_box(
            "worker-01", ssh="worker-ssh", transport="ssh", copy_tool="rsync"
        )
        self.assertEqual(
            copy.transfer_argv(box_rsync, "/local/in/", "/remote/work/", "push"),
            ["rsync", "-a", "/local/in/", "worker-ssh:/remote/work/"],
        )
        self.assertEqual(
            copy.transfer_argv(box_rsync, "/remote/out.txt", "/local/res/", "pull"),
            ["rsync", "-a", "worker-ssh:/remote/out.txt", "/local/res/"],
        )

        box_scp = _make_box("macos-01", ssh="macos-box", transport="ssh", copy_tool="scp")
        self.assertEqual(
            copy.transfer_argv(box_scp, "/local/in/", "/remote/work/", "push"),
            ["scp", "-r", "-q", "/local/in/", "macos-box:/remote/work/"],
        )
        self.assertEqual(
            copy.transfer_argv(box_scp, "/remote/out.txt", "/local/res/", "pull"),
            ["scp", "-r", "-q", "macos-box:/remote/out.txt", "/local/res/"],
        )

    def test_transfer_argv_local_rsync_and_cp_fallback(self) -> None:
        box = _make_box("fake1", transport="local", copy_tool="scp")
        with mock.patch.object(copy.shutil, "which", return_value="/usr/bin/rsync"):
            self.assertEqual(
                copy.transfer_argv(box, "/a", "/b", "push"),
                ["rsync", "-a", "/a", "/b"],
            )
            self.assertEqual(
                copy.transfer_argv(box, "/b", "/c", "pull"),
                ["rsync", "-a", "/b", "/c"],
            )

        with mock.patch.object(copy.shutil, "which", return_value=None):
            self.assertEqual(
                copy.transfer_argv(box, "/a", "/b", "push"),
                ["cp", "-a", "/a", "/b"],
            )
            self.assertEqual(
                copy.transfer_argv(box, "/b", "/c", "pull"),
                ["cp", "-a", "/b", "/c"],
            )

    def test_run_transfers_order_stderr_and_stop_on_failure(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            src1 = root / "f1.txt"
            src2 = root / "f2.txt"
            src1.write_text("one\n", encoding="utf-8")
            src2.write_text("two\n", encoding="utf-8")
            dst_dir = root / "dst"
            dst_dir.mkdir()

            box = _make_box("fake1", transport="local")
            err = io.StringIO()
            with mock.patch.object(copy.shutil, "which", return_value=None):
                rc = copy.run_transfers(
                    box,
                    [f"{src1}:{dst_dir}/f1.txt", f"{src2}:{dst_dir}/f2.txt"],
                    "push",
                    err,
                )
            self.assertEqual(rc, 0)
            self.assertEqual((dst_dir / "f1.txt").read_text(encoding="utf-8"), "one\n")
            self.assertEqual((dst_dir / "f2.txt").read_text(encoding="utf-8"), "two\n")
            self.assertEqual(
                err.getvalue().splitlines(),
                [
                    f"box: push {src1} -> fake1:{dst_dir}/f1.txt",
                    f"box: push {src2} -> fake1:{dst_dir}/f2.txt",
                ],
            )

            # A failed transfer stops the loop before the next spec runs.
            err_fail = io.StringIO()
            second_dst = root / "not_copied.txt"
            with mock.patch.object(copy.shutil, "which", return_value=None):
                rc_fail = copy.run_transfers(
                    box,
                    [f"{root}/absent.txt:{dst_dir}/x.txt", f"{src2}:{second_dst}"],
                    "push",
                    err_fail,
                )
            self.assertNotEqual(rc_fail, 0)
            self.assertFalse(second_dst.exists())
            self.assertEqual(
                err_fail.getvalue().splitlines(),
                [f"box: push {root}/absent.txt -> fake1:{dst_dir}/x.txt"],
            )


class TestPushPullRunJob(unittest.TestCase):
    """Unit tests for push and pull outcomes inside runner.run_job."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)

    def test_failed_pull_sets_rc_when_cmd_passed_and_keeps_cmd_rc_when_cmd_failed(
        self,
    ) -> None:
        box = _make_box("fake1", transport="local")
        clock = Clock()
        started = _make_started(box=box, req_id="q12", started_ts=clock.now())
        res_dir = self.root / "res"
        res_dir.mkdir()
        bad_pull = f"{self.root}/no_such_file.txt:{res_dir}/"

        out_ok = io.StringIO()
        err_ok = io.StringIO()
        with mock.patch.object(copy.shutil, "which", return_value=None):
            rc_ok, reason_ok = run_job(
                started=started,
                cmd="true",
                clock=clock,
                out=out_ok,
                err=err_ok,
                pull=[bad_pull],
            )
        self.assertNotEqual(rc_ok, 0)
        self.assertEqual(reason_ok, "done")
        self.assertIn(f"box: q12 pull failed (exit {rc_ok})", err_ok.getvalue())

        out_fail = io.StringIO()
        err_fail = io.StringIO()
        with mock.patch.object(copy.shutil, "which", return_value=None):
            rc_fail, reason_fail = run_job(
                started=started,
                cmd="exit 5",
                clock=clock,
                out=out_fail,
                err=err_fail,
                pull=[bad_pull],
            )
        self.assertEqual(rc_fail, 5)
        self.assertEqual(reason_fail, "done")
        self.assertRegex(err_fail.getvalue(), r"box: q12 pull failed \(exit \d+\)")

    def test_pull_runs_after_hard_limit_and_after_cancel(self) -> None:
        box = _make_box("fake1", transport="local")

        # Hard-limit stop still runs pull.
        clock_hl = Clock(scale=600.0, epoch=time.time())
        started_hl = _make_started(
            box=box,
            req_id="q20",
            est_s=60,
            hard_s=120,
            started_ts=clock_hl.now(),
        )
        hl_work = self.root / "hl_work"
        hl_res = self.root / "hl_res"
        hl_work.mkdir()
        hl_res.mkdir()
        hl_out = hl_work / "partial.txt"

        with mock.patch.object(copy.shutil, "which", return_value=None):
            rc_hl, reason_hl = run_job(
                started=started_hl,
                cmd=f"echo partial > {hl_out}; sleep 30",
                clock=clock_hl,
                out=io.StringIO(),
                err=io.StringIO(),
                pull=[f"{hl_out}:{hl_res}/"],
            )
        self.assertEqual(rc_hl, EX_HARDLIMIT)
        self.assertEqual(reason_hl, "hard limit")
        self.assertEqual(
            (hl_res / "partial.txt").read_text(encoding="utf-8"),
            "partial\n",
        )

        # Cancel during command still runs pull.
        clock_can = Clock()
        started_can = _make_started(
            box=box,
            req_id="q21",
            est_s=60,
            hard_s=660,
            started_ts=clock_can.now(),
        )
        can_work = self.root / "can_work"
        can_res = self.root / "can_res"
        can_work.mkdir()
        can_res.mkdir()
        can_out = can_work / "ckpt.txt"
        cancel = threading.Event()

        def _trigger_cancel() -> None:
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline and not can_out.exists():
                time.sleep(0.02)
            cancel.set()

        worker = threading.Thread(target=_trigger_cancel, daemon=True)
        worker.start()
        try:
            with mock.patch.object(copy.shutil, "which", return_value=None):
                rc_can, reason_can = run_job(
                    started=started_can,
                    cmd=f"echo ckpt > {can_out}; sleep 30",
                    clock=clock_can,
                    out=io.StringIO(),
                    err=io.StringIO(),
                    cancel=cancel,
                    pull=[f"{can_out}:{can_res}/"],
                )
        finally:
            worker.join(timeout=5.0)

        self.assertEqual(rc_can, EX_CANCELLED)
        self.assertEqual(reason_can, "cancelled")
        self.assertEqual(
            (can_res / "ckpt.txt").read_text(encoding="utf-8"),
            "ckpt\n",
        )

    def test_transfers_run_while_slot_lock_is_held(self) -> None:
        state_dir = self.root / "state"
        conf_dir = self.root / "conf"
        state_dir.mkdir()
        conf_dir.mkdir()
        (conf_dir / "fake1.conf").write_text(
            "ssh=fake1\nhosts=fake1\nclass=fake\nslots=2\nmode=shared\ntransport=local\n",
            encoding="utf-8",
        )
        in_dir = self.root / "in"
        in_dir.mkdir()
        (in_dir / "a.txt").write_text("locked\n", encoding="utf-8")
        work_dir = self.root / "work"
        res_dir = self.root / "res"
        res_dir.mkdir()

        seen_busy: list[tuple[str, bool]] = []
        real_run_transfers = copy.run_transfers
        bdir = state_dir / "fake1"

        def _spy_run_transfers(
            box: BoxConfig,
            specs: list[str],
            direction: str,
            err: io.TextIOBase,
        ) -> int:
            seen_busy.append((direction, slot_busy(bdir, 1)))
            return real_run_transfers(box, specs, direction, err)

        env = {
            "BOX_CONF_DIR": str(conf_dir),
            "BOX_STATE_DIR": str(state_dir),
            "BOX_AGENT": "agent-lock",
            "BOX_PASS_S": "0.05",
        }
        out_buf = io.StringIO()
        err_buf = io.StringIO()
        with (
            mock.patch.object(copy.shutil, "which", return_value=None),
            mock.patch.object(copy, "run_transfers", side_effect=_spy_run_transfers),
            mock.patch("sys.stdout", out_buf),
            mock.patch("sys.stderr", err_buf),
        ):
            rc = cli.main_run(
                [
                    "fake1",
                    "--est",
                    "1m",
                    "--push",
                    f"{in_dir}/:{work_dir}/",
                    "--pull",
                    f"{work_dir}/out.txt:{res_dir}/",
                    "--",
                    f"cat {work_dir}/a.txt > {work_dir}/out.txt",
                ],
                env=env,
            )

        self.assertEqual(rc, 0, msg=err_buf.getvalue())
        self.assertEqual(seen_busy, [("push", True), ("pull", True)])
        self.assertFalse(slot_busy(bdir, 1))
        self.assertEqual((res_dir / "out.txt").read_text(encoding="utf-8"), "locked\n")

        # Confirm the slot lock can be taken again right after main_run ends.
        fd = take_lock(slot_lock_path(bdir, 1))
        self.assertIsNotNone(fd)
        assert fd is not None
        os.close(fd)


class TestPushPullSubprocess(unittest.TestCase):
    """Subprocess tests of box-run --push and --pull on transport=local boxes."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.conf_dir = self.root / "conf"
        self.state_dir = self.root / "state"
        self.conf_dir.mkdir(parents=True)
        self.state_dir.mkdir(parents=True)
        self.epoch = time.time()
        self._write_box("fake1")

    def _write_box(
        self,
        name: str,
        *,
        cls: str = "fake",
        slots: int = 2,
        mode: str = "shared",
    ) -> None:
        (self.conf_dir / f"{name}.conf").write_text(
            f"ssh={name}\n"
            f"hosts={name}\n"
            f"class={cls}\n"
            f"slots={slots}\n"
            f"mode={mode}\n"
            "transport=local\n",
            encoding="utf-8",
        )

    def _run_cli(
        self,
        args: list[str],
        *,
        agent: str = "test-agent",
        timeout_s: float = 15.0,
    ) -> subprocess.CompletedProcess[str]:
        env = os.environ.copy()
        env["BOX_CONF_DIR"] = str(self.conf_dir)
        env["BOX_STATE_DIR"] = str(self.state_dir)
        env["BOX_CLOCK_SCALE"] = "1"
        env["BOX_CLOCK_EPOCH"] = str(self.epoch)
        env["BOX_PASS_S"] = "0.05"
        env["BOX_AGENT"] = agent
        env.pop("BOX_LEAD_ADMIN", None)
        from tests.fakebox.env import cli_argv

        return subprocess.run(
            cli_argv("box-run", *args),
            cwd=str(REPO_ROOT),
            env=env,
            capture_output=True,
            text=True,
            timeout=timeout_s,
            check=False,
        )

    def test_push_and_pull_succeed_exit_0(self) -> None:
        in_dir = self.root / "in"
        in_dir.mkdir()
        (in_dir / "a.txt").write_text("hello push pull\n", encoding="utf-8")
        work_dir = self.root / "work"
        res_dir = self.root / "res"
        res_dir.mkdir()

        res = self._run_cli(
            [
                "fake1",
                "--est",
                "1m",
                "--push",
                f"{in_dir}/:{work_dir}/",
                "--pull",
                f"{work_dir}/out.txt:{res_dir}/",
                "--",
                f"cat {work_dir}/a.txt > {work_dir}/out.txt",
            ]
        )

        self.assertEqual(res.returncode, 0, msg=res.stderr)
        self.assertEqual(
            (res_dir / "out.txt").read_text(encoding="utf-8"),
            "hello push pull\n",
        )
        self.assertIn(f"box: push {in_dir}/ -> fake1:{work_dir}/", res.stderr)
        self.assertIn(f"box: pull fake1:{work_dir}/out.txt -> {res_dir}/", res.stderr)
        self.assertFalse(slot_busy(self.state_dir / "fake1", 1))

    @unittest.skipIf(shutil.which("rsync") is None, "rsync is not installed")
    def test_push_and_pull_real_rsync_into_created_dir(self) -> None:
        in_dir = self.root / "in_rs"
        in_dir.mkdir()
        (in_dir / "a.txt").write_text("via rsync\n", encoding="utf-8")
        work_dir = self.root / "work_rs"
        work_dir.mkdir()
        res_dir = self.root / "res_rs"
        res_dir.mkdir()

        res = self._run_cli(
            [
                "fake1",
                "--est",
                "1m",
                "--push",
                f"{in_dir}/:{work_dir}/",
                "--pull",
                f"{work_dir}/out.txt:{res_dir}/",
                "--",
                f"cat {work_dir}/a.txt > {work_dir}/out.txt",
            ]
        )

        self.assertEqual(res.returncode, 0, msg=res.stderr)
        self.assertEqual(
            (res_dir / "out.txt").read_text(encoding="utf-8"),
            "via rsync\n",
        )

    def test_pull_runs_after_failed_command(self) -> None:
        in_dir = self.root / "in_fail"
        in_dir.mkdir()
        (in_dir / "a.txt").write_text("from failed cmd\n", encoding="utf-8")
        work_dir = self.root / "work_fail"
        res_dir = self.root / "res_fail"
        res_dir.mkdir()

        res = self._run_cli(
            [
                "fake1",
                "--est",
                "1m",
                "--push",
                f"{in_dir}/:{work_dir}/",
                "--pull",
                f"{work_dir}/out.txt:{res_dir}/",
                "--",
                f"cat {work_dir}/a.txt > {work_dir}/out.txt; exit 5",
            ]
        )

        self.assertEqual(res.returncode, 5, msg=res.stderr)
        self.assertEqual(
            (res_dir / "out.txt").read_text(encoding="utf-8"),
            "from failed cmd\n",
        )
        entries = History(self.state_dir).entries()
        self.assertEqual(len(entries), 1)
        self.assertEqual(entries[0]["rc"], 5)
        self.assertEqual(entries[0]["reason"], "done")

    def test_failed_push_skips_command_and_pull_and_writes_history(self) -> None:
        absent_src = self.root / "no_such_in"
        work_dir = self.root / "work_bad"
        res_dir = self.root / "res_bad"
        res_dir.mkdir()
        marker = self.root / "cmd_ran.txt"

        res = self._run_cli(
            [
                "fake1",
                "--est",
                "1m",
                "--push",
                f"{absent_src}:{work_dir}/",
                "--pull",
                f"{work_dir}/out.txt:{res_dir}/",
                "--",
                f"echo ran > {marker}",
            ]
        )

        self.assertNotEqual(res.returncode, 0)
        self.assertFalse(marker.exists())
        self.assertIn(
            f"box: q1 push failed (exit {res.returncode}); the command does not run",
            res.stderr,
        )
        self.assertNotIn("box: pull ", res.stderr)

        entries = History(self.state_dir).entries()
        self.assertEqual(len(entries), 1)
        self.assertEqual(entries[0]["rc"], res.returncode)
        self.assertEqual(entries[0]["reason"], "push failed")
        self.assertFalse(slot_busy(self.state_dir / "fake1", 1))

    def test_bad_spec_exits_64_without_queue_entry(self) -> None:
        res_push = self._run_cli(
            ["fake1", "--est", "1m", "--push", "nocolon", "--", "true"]
        )
        self.assertEqual(res_push.returncode, EX_USAGE)
        self.assertIn("box: --push needs LOCAL:REMOTE", res_push.stderr)

        res_pull = self._run_cli(
            ["fake1", "--est", "1m", "--pull", ":onlylocal", "--", "true"]
        )
        self.assertEqual(res_pull.returncode, EX_USAGE)
        self.assertIn("box: --pull needs REMOTE:LOCAL", res_pull.stderr)

        store = QueueStore(self.state_dir)
        with store.locked(exclusive=False):
            state = store.load()
        self.assertEqual(state.requests, [])
        self.assertEqual(state.next_seq, 1)

    def test_class_target_with_multiple_pushes_and_pulls(self) -> None:
        f1 = self.root / "p1.txt"
        f2 = self.root / "p2.txt"
        f1.write_text("alpha\n", encoding="utf-8")
        f2.write_text("beta\n", encoding="utf-8")
        work_dir = self.root / "work_multi"
        work_dir.mkdir()
        res_dir = self.root / "res_multi"
        res_dir.mkdir()

        res = self._run_cli(
            [
                "@fake",
                "--est",
                "1m",
                "--push",
                f"{f1}:{work_dir}/p1.txt",
                "--push",
                f"{f2}:{work_dir}/p2.txt",
                "--pull",
                f"{work_dir}/o1.txt:{res_dir}/o1.txt",
                "--pull",
                f"{work_dir}/o2.txt:{res_dir}/o2.txt",
                "--",
                f"cp {work_dir}/p1.txt {work_dir}/o1.txt && cp {work_dir}/p2.txt {work_dir}/o2.txt",
            ]
        )

        self.assertEqual(res.returncode, 0, msg=res.stderr)
        self.assertEqual((res_dir / "o1.txt").read_text(encoding="utf-8"), "alpha\n")
        self.assertEqual((res_dir / "o2.txt").read_text(encoding="utf-8"), "beta\n")
        self.assertIn(f"box: push {f1} -> fake1:{work_dir}/p1.txt", res.stderr)
        self.assertIn(f"box: push {f2} -> fake1:{work_dir}/p2.txt", res.stderr)
        self.assertIn(f"box: pull fake1:{work_dir}/o1.txt -> {res_dir}/o1.txt", res.stderr)
        self.assertIn(f"box: pull fake1:{work_dir}/o2.txt -> {res_dir}/o2.txt", res.stderr)


if __name__ == "__main__":
    unittest.main()
