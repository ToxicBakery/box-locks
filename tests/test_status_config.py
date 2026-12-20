"""Unit and subprocess tests for box-status, box-config, and the estimate hint."""

from __future__ import annotations

from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

from boxq import cli, liveness
from boxq.clock import iso
from boxq.config import QueueConfig
from boxq.errors import BoxError, EX_USAGE
from boxq.history import History
from boxq.model import QueueState, Request, Target
from boxq.store import QueueStore

REPO_ROOT = Path(__file__).resolve().parent.parent

_WAITER_CHILD_CODE = """
import pathlib, sys, time
ready_path = pathlib.Path(sys.argv[1])
ready_path.write_text("ready", encoding="utf-8")
time.sleep(30.0)
"""

_SLOT_CHILD_CODE = """
import fcntl, os, pathlib, sys, time
ready_path = pathlib.Path(sys.argv[1])
lock_paths = [pathlib.Path(p) for p in sys.argv[2:]]
fds = []
for lp in lock_paths:
    lp.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(lp, os.O_RDWR | os.O_CREAT, 0o664)
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    fds.append(fd)
ready_path.write_text("ready", encoding="utf-8")
time.sleep(30.0)
"""


def _wait_until(
    predicate: object, timeout_s: float = 5.0, step_s: float = 0.02
) -> bool:
    """Poll predicate until it returns True or timeout_s ends."""
    assert callable(predicate)
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(step_s)
    return bool(predicate())


class _StatusConfigTestBase(unittest.TestCase):
    """Shared temporary folders and process helpers for status and config tests."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.conf_dir = self.root / "conf"
        self.state_dir = self.root / "state"
        self.home_dir = self.root / "home"
        self.conf_dir.mkdir(parents=True)
        self.state_dir.mkdir(parents=True)
        self.home_dir.mkdir(parents=True)
        self.store = QueueStore(self.state_dir)
        self.qconf = QueueConfig()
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
        self._procs.clear()

    def _env(
        self,
        *,
        agent: str = "agent-a",
        extra: dict[str, str] | None = None,
    ) -> dict[str, str]:
        env = {
            "HOME": str(self.home_dir),
            "BOX_HOME": str(self.home_dir),
            "BOX_CONF_DIR": str(self.conf_dir),
            "BOX_STATE_DIR": str(self.state_dir),
            "BOX_AGENT": agent,
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        }
        if extra:
            env.update(extra)
        return env

    def _write_box(
        self,
        name: str,
        *,
        ssh: str | None = None,
        hosts: str | None = None,
        cls: str | None = None,
        tags: str = "",
        slots: int = 2,
        mode: str = "shared",
        mode_until: str = "",
        mode_note: str = "",
        box_os: str = "linux",
        threads: int | None = None,
        perf_epoch: str = "",
        light_max: int = 3,
        max_est_shared: str = "12h",
        max_est_exclusive: str = "3h",
        transport: str = "local",
        copy_tool: str = "rsync",
    ) -> Path:
        lines = [
            f"ssh={name if ssh is None else ssh}",
            f"hosts={name if hosts is None else hosts}",
            f"class={name if cls is None else cls}",
            f"slots={slots}",
            f"mode={mode}",
            f"os={box_os}",
            f"light_max={light_max}",
            f"max_est_shared={max_est_shared}",
            f"max_est_exclusive={max_est_exclusive}",
            f"transport={transport}",
            f"copy_tool={copy_tool}",
        ]
        if tags:
            lines.append(f"tags={tags}")
        if mode_until:
            lines.append(f"mode_until={mode_until}")
        if mode_note:
            lines.append(f"mode_note={mode_note}")
        if threads is not None:
            lines.append(f"threads={threads}")
        if perf_epoch:
            lines.append(f"perf_epoch={perf_epoch}")
        path = self.conf_dir / f"{name}.conf"
        path.write_text("\n".join(lines) + "\n", encoding="utf-8")
        return path

    def _spawn_waiter_child(self, tag: str) -> tuple[subprocess.Popen[str], int]:
        ready_path = self.root / f"{tag}.ready"
        proc = subprocess.Popen(
            [sys.executable, "-c", _WAITER_CHILD_CODE, str(ready_path)],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            text=True,
        )
        self._procs.append(proc)
        self.assertTrue(_wait_until(ready_path.exists, timeout_s=5.0))
        pstart = liveness.pid_start(proc.pid)
        self.assertIsNotNone(pstart)
        assert pstart is not None
        return proc, pstart

    def _spawn_slot_child(
        self,
        tag: str,
        box_name: str,
        slot_nums: list[int],
        *,
        req_id: str,
        seq: int,
        agent: str,
        kind: str,
        label: str,
        est_s: int,
        hard_s: int,
        start_ts: float,
    ) -> tuple[subprocess.Popen[str], int]:
        ready_path = self.root / f"{tag}.ready"
        bdir = self.state_dir / box_name
        lock_paths = [str(liveness.slot_lock_path(bdir, num)) for num in slot_nums]
        proc = subprocess.Popen(
            [sys.executable, "-c", _SLOT_CHILD_CODE, str(ready_path), *lock_paths],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            text=True,
        )
        self._procs.append(proc)
        self.assertTrue(_wait_until(ready_path.exists, timeout_s=5.0))
        pstart = liveness.pid_start(proc.pid)
        self.assertIsNotNone(pstart)
        assert pstart is not None
        start_text = datetime.fromtimestamp(start_ts).strftime("%Y-%m-%d %H:%M:%S")
        for num in slot_nums:
            liveness.write_slot_info(
                bdir,
                num,
                {
                    "pid": proc.pid,
                    "pid_start": pstart,
                    "id": req_id,
                    "seq": seq,
                    "agent": agent,
                    "kind": kind,
                    "label": label,
                    "box": box_name,
                    "est_s": est_s,
                    "hard_s": hard_s,
                    "allow_io": 0,
                    "start": start_text,
                    "start_ts": f"{start_ts:.3f}",
                    "cwd": str(REPO_ROOT),
                    "cmd": "sleep 30",
                },
            )
        return proc, pstart

    def _run_status(
        self, argv: list[str], env_extra: dict[str, str] | None = None
    ) -> tuple[int, str, str]:
        out_buf = io.StringIO()
        err_buf = io.StringIO()
        with redirect_stdout(out_buf), redirect_stderr(err_buf):
            rc = cli.main_status(argv, env=self._env(extra=env_extra))
        return rc, out_buf.getvalue(), err_buf.getvalue()

    def _run_config(
        self, argv: list[str], env_extra: dict[str, str] | None = None
    ) -> tuple[int, str, str]:
        out_buf = io.StringIO()
        err_buf = io.StringIO()
        with redirect_stdout(out_buf), redirect_stderr(err_buf):
            rc = cli.main_config(argv, env=self._env(extra=env_extra))
        return rc, out_buf.getvalue(), err_buf.getvalue()

    def _run_box_run(
        self,
        argv: list[str],
        *,
        agent: str = "agent-a",
        env_extra: dict[str, str] | None = None,
    ) -> tuple[int, str, str]:
        from tests.fakebox.env import cli_argv

        proc = subprocess.run(
            cli_argv("box-run", *argv),
            cwd=REPO_ROOT,
            env=self._env(agent=agent, extra=env_extra),
            capture_output=True,
            text=True,
            timeout=15.0,
            check=False,
        )
        return proc.returncode, proc.stdout, proc.stderr


class TestParseStatusAndConfigArgs(unittest.TestCase):
    """Unit tests for parse_status_args and parse_config_args."""

    def test_parse_status_args_valid(self) -> None:
        self.assertEqual(cli.parse_status_args([]), cli.StatusArgs([], False))
        self.assertEqual(
            cli.parse_status_args(["worker-01", "macos-01", "--json"]),
            cli.StatusArgs(["worker-01", "macos-01"], True),
        )
        self.assertEqual(
            cli.parse_status_args(["--json", "@worker"]),
            cli.StatusArgs(["@worker"], True),
        )

    def test_parse_status_args_errors(self) -> None:
        for bad in (["-h"], ["--help"], ["--json=1"], ["--unknown"]):
            with self.assertRaises(BoxError) as ctx:
                cli.parse_status_args(bad)
            self.assertEqual(ctx.exception.code, EX_USAGE)

    def test_parse_config_args_valid(self) -> None:
        self.assertEqual(
            cli.parse_config_args(["check"]),
            cli.ConfigArgs(action="check", no_ssh=False),
        )
        self.assertEqual(
            cli.parse_config_args(["check", "--no-ssh"]),
            cli.ConfigArgs(action="check", no_ssh=True),
        )
        self.assertEqual(
            cli.parse_config_args(["show"]),
            cli.ConfigArgs(action="show", no_ssh=False),
        )

    def test_parse_config_args_errors(self) -> None:
        bad_cases = [
            [],
            ["-h"],
            ["--help"],
            ["--no-ssh"],
            ["unknown"],
            ["show", "extra"],
            ["show", "--no-ssh"],
            ["check", "extra"],
            ["check", "--no-ssh=1"],
            ["check", "--bad"],
        ]
        for bad in bad_cases:
            with self.assertRaises(BoxError) as ctx:
                cli.parse_config_args(bad)
            self.assertEqual(ctx.exception.code, EX_USAGE)


class TestBoxStatus(_StatusConfigTestBase):
    """Tests for box-status text output, JSON output, filters, and errors."""

    def _build_e6_state(self) -> None:
        self._write_box(
            "worker-01",
            hosts="worker-01 192.0.2.11",
            cls="worker",
            tags="gpu",
            slots=2,
            perf_epoch="2026-12-13b",
        )
        self._write_box(
            "worker-02",
            hosts="worker-02 192.0.2.12",
            cls="worker",
            tags="cpu",
            slots=2,
            perf_epoch="2026-12-13b",
        )
        self._write_box(
            "macos-01",
            hosts="macos-01 macos-box 192.0.2.20",
            cls="macos",
            slots=2,
            box_os="darwin",
        )

        now = time.time()
        r1_proc, r1_start = self._spawn_slot_child(
            "run_s1",
            "worker-01",
            [1],
            req_id="q158",
            seq=158,
            agent="A",
            kind="shared",
            label="plate",
            est_s=2400,
            hard_s=self.qconf.hard_s(2400),
            start_ts=now,
        )
        r2_proc, r2_start = self._spawn_slot_child(
            "run_f1",
            "worker-02",
            [1, 2],
            req_id="q161",
            seq=161,
            agent="A",
            kind="exclusive",
            label="suite3",
            est_s=5400,
            hard_s=self.qconf.hard_s(5400),
            start_ts=now,
        )
        r3_proc, r3_start = self._spawn_slot_child(
            "run_m1",
            "macos-01",
            [1],
            req_id="q163",
            seq=163,
            agent="B",
            kind="shared",
            label="mac-build",
            est_s=1200,
            hard_s=self.qconf.hard_s(1200),
            start_ts=now,
        )
        w1_proc, w1_start = self._spawn_waiter_child("wait_t")
        w2_proc, w2_start = self._spawn_waiter_child("wait_f2")
        w3_proc, w3_start = self._spawn_waiter_child("wait_m2")

        requests = [
            Request(
                id="q158",
                seq=158,
                agent="A",
                label="plate",
                kind="shared",
                slots=1,
                est_s=2400,
                hard_s=self.qconf.hard_s(2400),
                target=Target(boxes=["worker-01"]),
                pid=r1_proc.pid,
                pid_start=r1_start,
                cwd=str(REPO_ROOT),
                cmd="sleep 30",
                submitted=now - 5.0,
                wait_until=now + 3600.0,
                heartbeat=now,
                state="running",
                box="worker-01",
                started=now,
            ),
            Request(
                id="q161",
                seq=161,
                agent="A",
                label="suite3",
                kind="exclusive",
                slots=2,
                est_s=5400,
                hard_s=self.qconf.hard_s(5400),
                target=Target(cls="worker"),
                pid=r2_proc.pid,
                pid_start=r2_start,
                cwd=str(REPO_ROOT),
                cmd="sleep 30",
                submitted=now - 4.0,
                wait_until=now + 3600.0,
                heartbeat=now,
                state="running",
                box="worker-02",
                started=now,
            ),
            Request(
                id="q163",
                seq=163,
                agent="B",
                label="mac-build",
                kind="shared",
                slots=1,
                est_s=1200,
                hard_s=self.qconf.hard_s(1200),
                target=Target(boxes=["macos-01"]),
                pid=r3_proc.pid,
                pid_start=r3_start,
                cwd=str(REPO_ROOT),
                cmd="sleep 30",
                submitted=now - 3.0,
                wait_until=now + 3600.0,
                heartbeat=now,
                state="running",
                box="macos-01",
                started=now,
            ),
            Request(
                id="q160",
                seq=160,
                agent="C",
                label="thermal",
                kind="exclusive",
                slots=2,
                est_s=1800,
                hard_s=self.qconf.hard_s(1800),
                target=Target(boxes=["worker-01"]),
                pid=w1_proc.pid,
                pid_start=w1_start,
                cwd=str(REPO_ROOT),
                cmd="sleep 30",
                submitted=now - 2.0,
                wait_until=now + 7200.0,
                heartbeat=now,
                round=0,
                state="waiting",
            ),
            Request(
                id="q162",
                seq=162,
                agent="B",
                label="flow-shared",
                kind="shared",
                slots=1,
                est_s=2700,
                hard_s=self.qconf.hard_s(2700),
                target=Target(cls="worker"),
                pid=w2_proc.pid,
                pid_start=w2_start,
                cwd=str(REPO_ROOT),
                cmd="sleep 30",
                submitted=now - 1.0,
                wait_until=now + 7200.0,
                heartbeat=now,
                round=1,
                state="waiting",
            ),
            Request(
                id="q164",
                seq=164,
                agent="D",
                label="mac-excl",
                kind="exclusive",
                slots=2,
                est_s=900,
                hard_s=self.qconf.hard_s(900),
                target=Target(boxes=["macos-01"]),
                pid=w3_proc.pid,
                pid_start=w3_start,
                cwd=str(REPO_ROOT),
                cmd="sleep 30",
                submitted=now - 0.5,
                wait_until=now + 7200.0,
                heartbeat=now,
                round=0,
                state="waiting",
            ),
        ]

        with self.store.locked(exclusive=True):
            self.store.save(
                QueueState(
                    version=1,
                    next_seq=165,
                    reset_epoch=0,
                    requests=requests,
                    tombstones=[],
                )
            )

    def test_status_text_and_json_e6_state(self) -> None:
        self._build_e6_state()

        rc, out, err = self._run_status([])
        self.assertEqual(rc, 0)
        self.assertEqual(err, "")
        self.assertIn("worker-01: mode=shared slots=2 class=worker", out)
        self.assertIn("tags=gpu", out)
        self.assertIn("epoch=2026-12-13b", out)
        self.assertIn("slot 1: q158 agent=A shared label='plate'", out)
        self.assertIn("slot 2: free", out)
        self.assertIn("1) q160 C exclusive 30m (pinned)", out)
        self.assertIn("2) q162 B shared 45m (@worker)", out)
        self.assertIn("worker-02: mode=shared slots=2 class=worker", out)
        self.assertIn("slots 1-2: q161 agent=A exclusive label='suite3'", out)
        self.assertIn("macos-01: mode=shared slots=2 class=macos", out)
        self.assertIn("slot 1: q163 agent=B shared label='mac-build'", out)
        self.assertIn("1) q164 D exclusive 15m (pinned)", out)

        rc_j, out_j, err_j = self._run_status(["--json"])
        self.assertEqual(rc_j, 0)
        self.assertEqual(err_j, "")
        data = json.loads(out_j)
        self.assertEqual(data["version"], 1)
        self.assertEqual(
            [item["name"] for item in data["boxes"]],
            ["macos-01", "worker-01", "worker-02"],
        )
        boxes_by_name = {item["name"]: item for item in data["boxes"]}
        self.assertEqual(boxes_by_name["worker-01"]["slots_free"], 1)
        self.assertEqual(boxes_by_name["worker-02"]["slots_free"], 0)
        self.assertEqual(boxes_by_name["macos-01"]["slots_free"], 1)
        self.assertEqual(
            {entry["id"]: entry["probable_box"] for entry in data["queue"]},
            {"q160": "worker-01", "q162": "worker-01", "q164": "macos-01"},
        )

    def test_status_target_filter_text_and_json(self) -> None:
        self._build_e6_state()

        rc, out, err = self._run_status(["worker-01"])
        self.assertEqual(rc, 0)
        self.assertEqual(err, "")
        self.assertIn("worker-01: mode=shared", out)
        self.assertIn("q160", out)
        self.assertIn("q162", out)
        self.assertNotIn("worker-02:", out)
        self.assertNotIn("mac:", out)
        self.assertNotIn("q164", out)

        rc_j, out_j, _ = self._run_status(["worker-01", "--json"])
        self.assertEqual(rc_j, 0)
        data = json.loads(out_j)
        self.assertEqual([item["name"] for item in data["boxes"]], ["worker-01"])
        self.assertEqual([entry["id"] for entry in data["queue"]], ["q160", "q162"])

        rc_idle, out_idle, _ = self._run_status(["worker-02", "--json"])
        self.assertEqual(rc_idle, 0)
        data_idle = json.loads(out_idle)
        self.assertEqual([item["name"] for item in data_idle["boxes"]], ["worker-02"])
        self.assertEqual(data_idle["queue"], [])

        rc_multi, out_multi, _ = self._run_status(["macos-01", "192.0.2.11", "--json"])
        self.assertEqual(rc_multi, 0)
        data_multi = json.loads(out_multi)
        self.assertEqual(
            [item["name"] for item in data_multi["boxes"]],
            ["macos-01", "worker-01"],
        )
        self.assertEqual(
            {entry["id"] for entry in data_multi["queue"]},
            {"q160", "q162", "q164"},
        )

    def test_status_class_target_and_unknown_box(self) -> None:
        self._build_e6_state()

        rc, out, err = self._run_status(["@worker"])
        self.assertEqual(rc, 0)
        self.assertEqual(err, "")
        self.assertIn("worker-01: mode=shared", out)
        self.assertIn("worker-02: mode=shared", out)
        self.assertNotIn("macos-01: mode=shared", out)
        self.assertNotIn("q164", out)

        rc_j, out_j, _ = self._run_status(["@worker", "--json"])
        self.assertEqual(rc_j, 0)
        data = json.loads(out_j)
        self.assertEqual(
            [item["name"] for item in data["boxes"]],
            ["worker-01", "worker-02"],
        )
        self.assertEqual([entry["id"] for entry in data["queue"]], ["q160", "q162"])

        rc_bad, out_bad, err_bad = self._run_status(["no-such-box"])
        self.assertEqual(rc_bad, EX_USAGE)
        self.assertEqual(out_bad, "")
        self.assertIn("unknown box 'no-such-box'", err_bad)

        rc_cls, _, err_cls = self._run_status(["@no-such-class"])
        self.assertEqual(rc_cls, EX_USAGE)
        self.assertIn("unknown class 'no-such-class'", err_cls)

        rc_amb, _, err_amb = self._run_status(["worker"])
        self.assertEqual(rc_amb, EX_USAGE)
        self.assertIn("@worker", err_amb)

    def test_status_subprocess_dispatch(self) -> None:
        self._build_e6_state()

        from tests.fakebox.env import cli_argv

        proc = subprocess.run(
            cli_argv("box-status", "@worker", "--json"),
            cwd=REPO_ROOT,
            env=self._env(),
            capture_output=True,
            text=True,
            timeout=15.0,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        data = json.loads(proc.stdout)
        self.assertEqual(
            [item["name"] for item in data["boxes"]],
            ["worker-01", "worker-02"],
        )
        self.assertEqual([entry["id"] for entry in data["queue"]], ["q160", "q162"])


class TestBoxConfig(_StatusConfigTestBase):
    """Tests for box-config check and box-config show."""

    def test_check_clean_set_exits_0(self) -> None:
        self._write_box("worker-01", hosts="worker-01 192.0.2.11", cls="worker")
        self._write_box("macos-01", hosts="macos-01 192.0.2.20", cls="macos", box_os="darwin")

        rc, out, err = self._run_config(["check"])
        self.assertEqual(rc, 0)
        self.assertEqual(err, "")
        self.assertEqual(out.strip(), "box-config: 2 boxes, no problems")

        agy_cfg = self.home_dir / ".agy-docker" / "ssh" / "config"
        agy_cfg.parent.mkdir(parents=True)
        agy_cfg.write_text(
            "# Host worker-01\n"
            "Host *\n"
            "  IdentitiesOnly yes\n"
            "Host github.com !worker-01\n"
            "  HostName worker-01\n",
            encoding="utf-8",
        )
        rc2, out2, err2 = self._run_config(["check", "--no-ssh"])
        self.assertEqual(rc2, 0)
        self.assertEqual(err2, "")
        self.assertEqual(out2.strip(), "box-config: 2 boxes, no problems")

    def test_check_duplicate_host_exits_1(self) -> None:
        self._write_box("worker-01", hosts="worker-01 shared-alias", cls="worker")
        self._write_box("worker-02", hosts="worker-02 shared-alias", cls="worker")

        rc, out, err = self._run_config(["check", "--no-ssh"])
        self.assertEqual(rc, 1)
        self.assertEqual(err, "")
        self.assertIn("shared-alias", out)
        self.assertIn("worker-01", out)
        self.assertIn("worker-02", out)

    def test_check_ssh_not_in_hosts_exits_1(self) -> None:
        self._write_box("worker-01", ssh="worker-01", hosts="192.0.2.11", cls="worker")

        rc, out, err = self._run_config(["check", "--no-ssh"])
        self.assertEqual(rc, 1)
        self.assertEqual(err, "")
        self.assertIn("worker-01: ssh value 'worker-01' is not in hosts", out)

    def test_check_agy_ssh_config_flags_box_alias(self) -> None:
        self._write_box("worker-01", hosts="worker-01 192.0.2.11", cls="worker")
        self._write_box("macos-01", hosts="macos-01 macos-box 192.0.2.20", cls="macos")

        agy_cfg = self.home_dir / ".agy-docker" / "ssh" / "config"
        agy_cfg.parent.mkdir(parents=True)
        agy_cfg.write_text(
            "Host github.com worker-01\n"
            "  User git\n"
            "  IdentityFile ~/.ssh/worker_ed25519\n"
            "host=macos-box\n"
            "  User alice\n",
            encoding="utf-8",
        )
        (agy_cfg.parent / "worker_ed25519").write_text("key", encoding="utf-8")
        (agy_cfg.parent / "id_ed25519").write_text("key", encoding="utf-8")

        rc, out, err = self._run_config(["check", "--no-ssh"])
        self.assertEqual(rc, 1)
        self.assertEqual(err, "")
        self.assertIn(
            "box worker-01: the agy container ssh config names 'worker-01' "
            "and has its key, but ~/.gemini/config/hooks.json "
            "has no enabled box-guard PreToolUse hook",
            out,
        )
        self.assertIn(
            "box macos-01: the agy container ssh config names 'macos-box' "
            "and has its key, but ~/.gemini/config/hooks.json "
            "has no enabled box-guard PreToolUse hook",
            out,
        )

    def test_check_agy_ssh_config_allowed_with_box_guard_hook(self) -> None:
        self._write_box("worker-01", hosts="worker-01 192.0.2.11", cls="worker")
        self._write_box("macos-01", hosts="macos-01 macos-box 192.0.2.20", cls="macos")

        agy_cfg = self.home_dir / ".agy-docker" / "ssh" / "config"
        agy_cfg.parent.mkdir(parents=True)
        agy_cfg.write_text(
            "Host worker-01 192.0.2.11\n"
            "  IdentityFile ~/.ssh/worker_ed25519\n"
            "Host macos-01 macos-box 192.0.2.20\n"
            "  IdentityFile ~/.ssh/mac_ed25519\n",
            encoding="utf-8",
        )
        (agy_cfg.parent / "worker_ed25519").write_text("key", encoding="utf-8")
        (agy_cfg.parent / "mac_ed25519").write_text("", encoding="utf-8")

        hooks_json = self.home_dir / ".gemini" / "config" / "hooks.json"
        hooks_json.parent.mkdir(parents=True)
        hooks_json.write_text(
            json.dumps(
                {
                    "box-guard": {
                        "PreToolUse": [
                            {
                                "matcher": "run_command",
                                "hooks": [
                                    {
                                        "type": "command",
                                        "command": 'bash "$HOME/.gemini/config/hooks/box-guard-agy.sh"',
                                    }
                                ],
                            }
                        ]
                    }
                }
            ),
            encoding="utf-8",
        )

        rc, out, err = self._run_config(["check", "--no-ssh"])
        self.assertEqual(rc, 0, out)
        self.assertEqual(err, "")
        self.assertEqual(out.strip(), "box-config: 2 boxes, no problems")

        # A disabled box-guard hook fails again.
        hooks_json.write_text(
            json.dumps(
                {
                    "box-guard": {
                        "enabled": False,
                        "PreToolUse": [
                            {
                                "matcher": "run_command",
                                "hooks": [
                                    {
                                        "type": "command",
                                        "command": 'bash "$HOME/.gemini/config/hooks/box-guard-agy.sh"',
                                    }
                                ],
                            }
                        ],
                    }
                }
            ),
            encoding="utf-8",
        )
        rc_dis, out_dis, _ = self._run_config(["check", "--no-ssh"])
        self.assertEqual(rc_dis, 1)
        self.assertIn("has no enabled box-guard PreToolUse hook", out_dis)

    def test_check_agy_ssh_config_without_key_is_a_note(self) -> None:
        self._write_box("worker-01", hosts="worker-01 192.0.2.11", cls="worker")
        agy_cfg = self.home_dir / ".agy-docker" / "ssh" / "config"
        agy_cfg.parent.mkdir(parents=True)
        agy_cfg.write_text(
            "Host worker-01 192.0.2.11\n"
            "    IdentityFile ~/.ssh/worker_ed25519\n",
            encoding="utf-8",
        )
        rc, out, err = self._run_config(["check", "--no-ssh"])
        self.assertEqual(rc, 0, out)
        self.assertIn("its key is not there; agy cannot connect", out)

    def test_check_ssh_transport_mocked_and_skipped_with_no_ssh(self) -> None:
        self._write_box("macos-01", hosts="macos-01 192.0.2.20", transport="ssh")

        with mock.patch("boxq.cli.subprocess.run") as run_mock:
            rc_skip, out_skip, _ = self._run_config(["check", "--no-ssh"])
            self.assertEqual(rc_skip, 0)
            self.assertEqual(out_skip.strip(), "box-config: 1 boxes, no problems")
            run_mock.assert_not_called()

        with mock.patch(
            "boxq.cli.subprocess.run",
            return_value=subprocess.CompletedProcess(["ssh"], 255),
        ) as run_mock:
            rc_fail, out_fail, _ = self._run_config(["check"])
            self.assertEqual(rc_fail, 1)
            self.assertIn("box macos-01: ssh check failed (exit 255)", out_fail)
            run_mock.assert_called_once_with(
                [
                    "ssh",
                    "-o",
                    "BatchMode=yes",
                    "-o",
                    "ConnectTimeout=10",
                    "macos-01",
                    "true",
                ],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=20.0,
                check=False,
            )

        with mock.patch(
            "boxq.cli.subprocess.run",
            return_value=subprocess.CompletedProcess(["ssh"], 0),
        ):
            rc_ok, out_ok, _ = self._run_config(["check"])
            self.assertEqual(rc_ok, 0)
            self.assertEqual(out_ok.strip(), "box-config: 1 boxes, no problems")

    def test_config_show_prints_all_keys_and_queue_config(self) -> None:
        until_ts = datetime(2026, 12, 14, 15, 0, 0).astimezone().timestamp()
        until_iso = iso(until_ts)
        self._write_box(
            "worker-01",
            ssh="worker-01",
            hosts="worker-01 192.0.2.11",
            cls="worker",
            tags="gpu",
            slots=2,
            mode="hold",
            mode_until=until_iso,
            mode_note="BIOS check",
            box_os="linux",
            threads=32,
            perf_epoch="2026-12-13b",
            light_max=3,
            max_est_shared="12h",
            max_est_exclusive="3h",
            transport="local",
            copy_tool="rsync",
        )
        (self.conf_dir / "queue.conf").write_text(
            "grace_factor=0.25\n"
            "grace_min=10m\n"
            "freeze_window=15m\n"
            "require_est=error\n"
            "max_slots_per_agent=3\n"
            "light_rate=15/5m\n"
            "copy_max=4\n",
            encoding="utf-8",
        )

        rc, out, err = self._run_config(["show"])
        self.assertEqual(rc, 0)
        self.assertEqual(err, "")
        expected_lines = [
            "name=worker-01",
            "ssh=worker-01",
            "hosts=worker-01 192.0.2.11",
            "class=worker",
            "tags=gpu",
            "slots=2",
            "mode=hold",
            f"mode_until={until_iso}",
            "mode_note=BIOS check",
            "os=linux",
            "threads=32",
            "perf_epoch=2026-12-13b",
            "light_max=3",
            "max_est_shared=12h",
            "max_est_exclusive=3h",
            "transport=local",
            "copy_tool=rsync",
            "queue:",
            "grace_factor=0.25",
            "grace_min=10m",
            "freeze_window=15m",
            "require_est=error",
            "max_slots_per_agent=3",
            "light_rate=15/5m",
            "copy_max=4",
        ]
        for expected in expected_lines:
            self.assertIn(expected, out)

    def test_config_subprocess_dispatch(self) -> None:
        self._write_box("worker-01", hosts="worker-01 192.0.2.11", cls="worker")

        from tests.fakebox.env import cli_argv

        proc_check = subprocess.run(
            cli_argv("box-config", "check", "--no-ssh"),
            cwd=REPO_ROOT,
            env=self._env(),
            capture_output=True,
            text=True,
            timeout=15.0,
            check=False,
        )
        self.assertEqual(proc_check.returncode, 0, proc_check.stderr)
        self.assertEqual(
            proc_check.stdout.strip(), "box-config: 1 boxes, no problems"
        )

        proc_show = subprocess.run(
            cli_argv("box-config", "show"),
            cwd=REPO_ROOT,
            env=self._env(),
            capture_output=True,
            text=True,
            timeout=15.0,
            check=False,
        )
        self.assertEqual(proc_show.returncode, 0, proc_show.stderr)
        self.assertIn("name=worker-01", proc_show.stdout)
        self.assertIn("queue:", proc_show.stdout)

    def test_check_and_show_accept_mode_drain(self) -> None:
        self._write_box(
            "worker-01",
            hosts="worker-01 192.0.2.11",
            cls="worker",
            mode="drain",
            mode_note="BIOS update",
        )

        rc_check, out_check, err_check = self._run_config(["check", "--no-ssh"])
        self.assertEqual(rc_check, 0, out_check)
        self.assertEqual(err_check, "")
        self.assertEqual(out_check.strip(), "box-config: 1 boxes, no problems")

        rc_show, out_show, err_show = self._run_config(["show"])
        self.assertEqual(rc_show, 0, err_show)
        self.assertEqual(err_show, "")
        self.assertIn("mode=drain", out_show)
        self.assertIn("mode_note=BIOS update", out_show)


class TestEstimateHint(_StatusConfigTestBase):
    """Tests for the D4.4 estimate hint in estimate_hint and main_run."""

    def _add_history_ratios(
        self, label: str, pairs: list[tuple[int, int]]
    ) -> None:
        hist = History(self.state_dir)
        for idx, (est_s, real_s) in enumerate(pairs, start=1):
            hist.append(
                {
                    "id": f"q{idx}",
                    "seq": idx,
                    "label": label,
                    "box": "worker-01",
                    "est_s": est_s,
                    "real_s": real_s,
                    "rc": 0,
                }
            )

    def test_estimate_hint_unit_thresholds_and_rounding(self) -> None:
        self.assertIsNone(cli.estimate_hint("", 5100, self.state_dir))
        self.assertIsNone(cli.estimate_hint("suite3", 5100, self.state_dir))

        self._add_history_ratios("suite3", [(5100, 7140), (5100, 7140)])
        self.assertIsNone(cli.estimate_hint("suite3", 5100, self.state_dir))

        self._add_history_ratios("suite3", [(5100, 7140)])
        self.assertEqual(
            cli.estimate_hint("suite3", 5100, self.state_dir),
            "box: hint: jobs with label 'suite3' ran 1.4x their estimate; "
            "consider --est 2h",
        )

        self._add_history_ratios(
            "exact5",
            [(600, 900), (600, 900), (600, 900)],
        )
        self.assertEqual(
            cli.estimate_hint("exact5", 600, self.state_dir),
            "box: hint: jobs with label 'exact5' ran 1.5x their estimate; "
            "consider --est 15m",
        )

        self._add_history_ratios(
            "roundup",
            [(600, 960), (600, 960), (600, 960)],
        )
        self.assertEqual(
            cli.estimate_hint("roundup", 600, self.state_dir),
            "box: hint: jobs with label 'roundup' ran 1.6x their estimate; "
            "consider --est 20m",
        )

        self._add_history_ratios(
            "at_limit",
            [(1000, 1200), (1000, 1200), (1000, 1200)],
        )
        self.assertIsNone(cli.estimate_hint("at_limit", 1000, self.state_dir))

    def test_main_run_prints_hint_above_1_2_and_keeps_estimate(self) -> None:
        self._write_box("worker-01", hosts="worker-01", cls="worker", transport="local")
        self._add_history_ratios(
            "suite3",
            [(5100, 7140), (5100, 7140), (5100, 7140), (5100, 7140), (5100, 7140)],
        )

        rc, out, err = self._run_box_run(
            ["worker-01", "--est", "85m", "--label", "suite3", "--", "echo ok"],
        )
        self.assertEqual(rc, 0, err)
        self.assertIn("ok", out)
        self.assertIn(
            "box: hint: jobs with label 'suite3' ran 1.4x their estimate; "
            "consider --est 2h",
            err,
        )

        entries = History(self.state_dir).entries()
        self.assertEqual(entries[-1]["label"], "suite3")
        self.assertEqual(entries[-1]["est_s"], 5100)

    def test_main_run_no_hint_below_or_at_1_2_or_without_label(self) -> None:
        self._write_box("worker-01", hosts="worker-01", cls="worker", transport="local")
        self._add_history_ratios(
            "steady",
            [(1000, 1200), (1000, 1200), (1000, 1200)],
        )
        self._add_history_ratios(
            "fast",
            [(1000, 900), (1000, 900), (1000, 900)],
        )

        rc_eq, _, err_eq = self._run_box_run(
            ["worker-01", "--est", "10m", "--label", "steady", "--", "echo ok"],
        )
        self.assertEqual(rc_eq, 0, err_eq)
        self.assertNotIn("box: hint:", err_eq)

        rc_low, _, err_low = self._run_box_run(
            ["worker-01", "--est", "10m", "--label", "fast", "--", "echo ok"],
        )
        self.assertEqual(rc_low, 0, err_low)
        self.assertNotIn("box: hint:", err_low)

        rc_none, _, err_none = self._run_box_run(
            ["worker-01", "--est", "10m", "--", "echo ok"],
        )
        self.assertEqual(rc_none, 0, err_none)
        self.assertNotIn("box: hint:", err_none)


if __name__ == "__main__":
    unittest.main()
