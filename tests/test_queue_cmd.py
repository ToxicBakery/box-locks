"""Unit and subprocess tests for box-queue and parse_queue_args."""

from __future__ import annotations

from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime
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

from boxq import cli, liveness, schedule
from boxq.config import QueueConfig
from boxq.errors import BoxError, EX_CANCELLED, EX_USAGE
from boxq.history import History
from boxq.model import QueueState, Request, Target
from boxq.store import QueueStore

REPO_ROOT = Path(__file__).resolve().parent.parent

_SIGNAL_CHILD_CODE = """
import pathlib, signal, sys, time
ready_path = pathlib.Path(sys.argv[1])
sig_path = pathlib.Path(sys.argv[2])
got = []
def on_term(signum, _frame):
    got.append(signum)
    sig_path.write_text(str(signum), encoding="utf-8")
signal.signal(signal.SIGTERM, on_term)
ready_path.write_text("ready", encoding="utf-8")
deadline = time.monotonic() + 30.0
while time.monotonic() < deadline and not got:
    time.sleep(0.02)
"""

_SLOT_CHILD_CODE = """
import fcntl, os, pathlib, signal, sys, time
ready_path = pathlib.Path(sys.argv[1])
sig_path = pathlib.Path(sys.argv[2])
lock_paths = [pathlib.Path(p) for p in sys.argv[3:]]
fds = []
for lp in lock_paths:
    lp.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(lp, os.O_RDWR | os.O_CREAT, 0o664)
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    fds.append(fd)
got = []
def on_term(signum, _frame):
    got.append(signum)
    sig_path.write_text(str(signum), encoding="utf-8")
signal.signal(signal.SIGTERM, on_term)
ready_path.write_text("ready", encoding="utf-8")
deadline = time.monotonic() + 30.0
while time.monotonic() < deadline and not got:
    time.sleep(0.02)
"""


def _wait_until(
    predicate: object, timeout_s: float = 5.0, step_s: float = 0.02
) -> bool:
    """Poll predicate until it returns True or timeout_s expires."""
    assert callable(predicate)
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(step_s)
    return bool(predicate())


class _QueueTestBase(unittest.TestCase):
    """Shared temporary folders and process helpers for box-queue tests."""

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
        admin: bool = False,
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
        if admin:
            env["BOX_LEAD_ADMIN"] = "1"
        if extra:
            env.update(extra)
        return env

    def _write_box(
        self,
        name: str,
        *,
        cls: str | None = None,
        tags: str = "",
        slots: int = 2,
        mode: str = "shared",
        hosts: str | None = None,
        max_est_shared: str = "12h",
        max_est_exclusive: str = "3h",
    ) -> Path:
        box_cls = cls or name
        hosts_line = hosts or name
        lines = [
            f"ssh={name}",
            f"hosts={hosts_line}",
            f"class={box_cls}",
            f"slots={slots}",
            f"mode={mode}",
            f"max_est_shared={max_est_shared}",
            f"max_est_exclusive={max_est_exclusive}",
            "transport=local",
        ]
        if tags:
            lines.append(f"tags={tags}")
        path = self.conf_dir / f"{name}.conf"
        path.write_text("\n".join(lines) + "\n", encoding="utf-8")
        return path

    def _setup_standard_boxes(self) -> None:
        self._write_box("worker-01", cls="worker", tags="gpu", slots=2)
        self._write_box("worker-02", cls="worker", tags="cpu", slots=2)
        self._write_box("macos-01", cls="macos", slots=2)

    def _run_queue(
        self,
        argv: list[str],
        *,
        agent: str = "agent-a",
        admin: bool = False,
        extra: dict[str, str] | None = None,
    ) -> tuple[int, str, str]:
        out_buf = io.StringIO()
        err_buf = io.StringIO()
        env = self._env(agent=agent, admin=admin, extra=extra)
        with redirect_stdout(out_buf), redirect_stderr(err_buf):
            rc = cli.main_queue(argv, env=env)
        return rc, out_buf.getvalue(), err_buf.getvalue()

    def _spawn_waiter_child(
        self, tag: str
    ) -> tuple[subprocess.Popen[str], Path, int]:
        ready_path = self.root / f"{tag}.ready"
        sig_path = self.root / f"{tag}.sig"
        proc = subprocess.Popen(
            [
                sys.executable,
                "-c",
                _SIGNAL_CHILD_CODE,
                str(ready_path),
                str(sig_path),
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            text=True,
        )
        self._procs.append(proc)
        self.assertTrue(_wait_until(ready_path.exists, timeout_s=5.0))
        pstart = liveness.pid_start(proc.pid)
        self.assertIsNotNone(pstart)
        assert pstart is not None
        return proc, sig_path, pstart

    def _spawn_slot_child(
        self,
        tag: str,
        box_name: str,
        slot_nums: list[int],
        req: Request,
    ) -> tuple[subprocess.Popen[str], Path, int]:
        ready_path = self.root / f"{tag}.ready"
        sig_path = self.root / f"{tag}.sig"
        bdir = self.state_dir / box_name
        lock_paths = [str(liveness.slot_lock_path(bdir, num)) for num in slot_nums]
        proc = subprocess.Popen(
            [
                sys.executable,
                "-c",
                _SLOT_CHILD_CODE,
                str(ready_path),
                str(sig_path),
                *lock_paths,
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            text=True,
        )
        self._procs.append(proc)
        self.assertTrue(_wait_until(ready_path.exists, timeout_s=5.0))
        pstart = liveness.pid_start(proc.pid)
        self.assertIsNotNone(pstart)
        assert pstart is not None

        req.pid = proc.pid
        req.pid_start = pstart
        started_ts = req.started if req.started is not None else time.time()
        for num in slot_nums:
            liveness.write_slot_info(
                bdir,
                num,
                {
                    "pid": proc.pid,
                    "pid_start": pstart,
                    "id": req.id,
                    "seq": req.seq,
                    "agent": req.agent,
                    "kind": req.kind,
                    "label": req.label,
                    "box": box_name,
                    "est_s": req.est_s,
                    "hard_s": req.hard_s,
                    "allow_io": 1 if req.allow_io else 0,
                    "start": datetime.fromtimestamp(started_ts).strftime(
                        "%Y-%m-%d %H:%M:%S"
                    ),
                    "start_ts": f"{started_ts:.3f}",
                    "cwd": req.cwd,
                    "cmd": req.cmd,
                },
            )
        return proc, sig_path, pstart

    def _make_request(
        self,
        *,
        req_id: str,
        seq: int,
        agent: str,
        target: Target,
        kind: str = "shared",
        est_s: int = 1800,
        hard_s: int | None = None,
        label: str = "job",
        pid: int = 0,
        pid_start: int = 0,
        state: str = "waiting",
        box: str | None = None,
        slots: int | None = None,
        now: float | None = None,
        priority: int = 0,
        round_num: int = 0,
        sub: int = 0,
        frozen: bool = False,
        reserved_box: str | None = None,
        limit_free: bool = False,
    ) -> Request:
        cur = time.time() if now is None else now
        real_now = time.time()
        req_slots = (1 if kind == "shared" else 2) if slots is None else slots
        return Request(
            id=req_id,
            seq=seq,
            agent=agent,
            label=label,
            kind=kind,
            slots=req_slots,
            est_s=est_s,
            hard_s=self.qconf.hard_s(est_s) if hard_s is None else hard_s,
            target=target,
            limit_free=limit_free,
            pid=pid,
            pid_start=pid_start,
            cwd=str(REPO_ROOT),
            cmd="sleep 30",
            submitted=cur - 60.0,
            wait_until=cur + 7200.0,
            heartbeat=real_now,
            priority=priority,
            round=round_num,
            frozen=frozen,
            sub=sub,
            reserved_box=reserved_box,
            state=state,
            box=box,
            started=cur if state == "running" else None,
        )

    def _save_state(self, state: QueueState) -> None:
        with self.store.locked(exclusive=True):
            self.store.save(state)

    def _load_state(self) -> QueueState:
        with self.store.locked(exclusive=False):
            return self.store.load()


class TestParseQueueArgs(unittest.TestCase):
    """Unit tests for parse_queue_args valid forms and errors."""

    def test_valid_forms(self) -> None:
        self.assertEqual(cli.parse_queue_args([]).action, "show")

        show_target = cli.parse_queue_args(["@worker", "--json"])
        self.assertEqual(show_target.action, "show")
        self.assertEqual(show_target.target, "@worker")
        self.assertTrue(show_target.as_json)

        what_if = cli.parse_queue_args(
            [
                "--what-if",
                "--any=worker-01,worker-02",
                "--tag",
                "gpu",
                "--tag=fast",
                "--exclusive",
                "--est=45m",
                "--json",
            ]
        )
        self.assertEqual(what_if.action, "what-if")
        self.assertEqual(what_if.any_list, ["worker-01", "worker-02"])
        self.assertEqual(what_if.tags, ["gpu", "fast"])
        self.assertTrue(what_if.exclusive)
        self.assertEqual(what_if.est_text, "45m")
        self.assertTrue(what_if.as_json)

        hist = cli.parse_queue_args(["--history", "--label", "suite3", "--json"])
        self.assertEqual(hist.action, "history")
        self.assertEqual(hist.label, "suite3")
        self.assertTrue(hist.as_json)

        cancel = cli.parse_queue_args(["cancel", "q12", "--reason", "done early"])
        self.assertEqual(cancel.action, "cancel")
        self.assertEqual(cancel.req_id, "q12")
        self.assertEqual(cancel.reason, "done early")

        bump_def = cli.parse_queue_args(["bump", "q12"])
        self.assertEqual(bump_def.priority, 10)
        bump_neg = cli.parse_queue_args(["bump", "q12", "--priority", "-5"])
        self.assertEqual(bump_neg.priority, -5)

        move = cli.parse_queue_args(["move", "q12", "--before", "q9"])
        self.assertEqual(move.action, "move")
        self.assertEqual(move.req_id, "q12")
        self.assertEqual(move.before_id, "q9")

        retarget = cli.parse_queue_args(["retarget", "q12", "--box", "@worker"])
        self.assertEqual(retarget.action, "retarget")
        self.assertEqual(retarget.box_arg, "@worker")

        set_lf = cli.parse_queue_args(["set", "q12", "--limit-free"])
        self.assertTrue(set_lf.limit_free)
        self.assertIsNone(set_lf.est_text)

        set_est = cli.parse_queue_args(["set", "q12", "--est", "90m"])
        self.assertFalse(set_lf.as_json)
        self.assertEqual(set_est.est_text, "90m")

    def test_error_forms(self) -> None:
        cases: list[tuple[list[str], str]] = [
            (["--help"], "usage: box-queue"),
            (["a", "b"], "unexpected argument"),
            (["--bogus"], "unknown option"),
            (["--json=1"], "takes no value"),
            (["--what-if", "--history"], "together"),
            (["--what-if", "worker-01"], "--what-if needs --est DUR"),
            (["--what-if", "--est", "10m", "--label", "x"], "--label"),
            (["--history", "worker-01"], "not valid with --history"),
            (["--history", "--est", "10m"], "not valid with --history"),
            (["--est", "10m"], "without --what-if"),
            (["--any", "worker-01"], "without --what-if"),
            (["--tag", "t"], "without --what-if"),
            (["--exclusive"], "without --what-if"),
            (["--label", "x"], "without --history"),
            (["cancel"], "cancel needs a request id"),
            (["cancel", "q1", "q2"], "unexpected argument"),
            (["cancel", "q1", "--reason"], "--reason needs a value"),
            (["bump"], "bump needs a request id"),
            (["bump", "q1", "--priority", "abc"], "bad --priority"),
            (["move", "q1"], "move needs --before"),
            (["retarget", "q1"], "retarget needs --box"),
            (["set", "q1"], "set needs --limit-free or --est"),
            (["set", "q1", "--limit-free=1"], "takes no value"),
            (["set", "q1", "--est"], "--est needs a value"),
            (["--what-if", "--any", "worker-01,", "--est", "10m"], "bad --any"),
        ]
        for argv, fragment in cases:
            with self.subTest(argv=argv):
                with self.assertRaises(BoxError) as ctx:
                    cli.parse_queue_args(argv)
                self.assertEqual(ctx.exception.code, EX_USAGE)
                self.assertIn(fragment, ctx.exception.message)


class TestQueueShowAndFilter(_QueueTestBase):
    """Tests for box-queue show text, JSON, and TARGET filter."""

    def test_show_text_json_and_target_filter(self) -> None:
        self._setup_standard_boxes()
        now = time.time()

        run_msa = self._make_request(
            req_id="q1",
            seq=1,
            agent="agent-a",
            target=Target(boxes=["worker-01"]),
            kind="shared",
            est_s=2400,
            label="plate",
            state="running",
            box="worker-01",
            slots=1,
            now=now,
        )
        self._spawn_slot_child("run_msa", "worker-01", [1], run_msa)

        run_mac = self._make_request(
            req_id="q2",
            seq=2,
            agent="agent-b",
            target=Target(boxes=["macos-01"]),
            kind="shared",
            est_s=1200,
            label="mac-build",
            state="running",
            box="macos-01",
            slots=1,
            now=now,
        )
        self._spawn_slot_child("run_mac", "macos-01", [1], run_mac)

        p3, _s3, ps3 = self._spawn_waiter_child("w3")
        w_pinned = self._make_request(
            req_id="q3",
            seq=3,
            agent="agent-c",
            target=Target(boxes=["worker-01"]),
            kind="exclusive",
            est_s=1800,
            pid=p3.pid,
            pid_start=ps3,
            now=now,
        )

        p4, _s4, ps4 = self._spawn_waiter_child("w4")
        w_class = self._make_request(
            req_id="q4",
            seq=4,
            agent="agent-b",
            target=Target(cls="worker"),
            kind="shared",
            est_s=2700,
            pid=p4.pid,
            pid_start=ps4,
            now=now,
        )

        p5, _s5, ps5 = self._spawn_waiter_child("w5")
        w_mac = self._make_request(
            req_id="q5",
            seq=5,
            agent="agent-c",
            target=Target(boxes=["macos-01"]),
            kind="exclusive",
            est_s=1800,
            pid=p5.pid,
            pid_start=ps5,
            now=now,
        )

        self._save_state(
            QueueState(
                next_seq=6,
                requests=[run_msa, run_mac, w_pinned, w_class, w_mac],
            )
        )

        # Full text view.
        rc, out, err = self._run_queue([])
        self.assertEqual(rc, 0, err)
        self.assertEqual(err, "")
        for token in ("q3", "q4", "q5", "running:", "q1", "q2"):
            self.assertIn(token, out)

        # Full JSON view.
        rc, out, err = self._run_queue(["--json"])
        self.assertEqual(rc, 0, err)
        data = json.loads(out)
        self.assertEqual(data["version"], 1)
        self.assertEqual([b["name"] for b in data["boxes"]], ["macos-01", "worker-01", "worker-02"])
        self.assertEqual([q["id"] for q in data["queue"]], ["q3", "q4", "q5"])

        # Box filter: worker-01 includes pinned worker-01 (q3) and @worker (q4), excludes mac (q5, q2).
        rc, out, err = self._run_queue(["worker-01"])
        self.assertEqual(rc, 0, err)
        self.assertIn("q3", out)
        self.assertIn("q4", out)
        self.assertIn("q1", out)
        self.assertNotIn("q5", out)
        self.assertNotIn("q2", out)

        rc, out, err = self._run_queue(["worker-01", "--json"])
        self.assertEqual(rc, 0, err)
        j_one = json.loads(out)
        self.assertEqual([b["name"] for b in j_one["boxes"]], ["worker-01"])
        self.assertEqual([r["id"] for r in j_one["boxes"][0]["running"]], ["q1"])
        self.assertEqual([q["id"] for q in j_one["queue"]], ["q3", "q4"])

        # Class filter: @worker includes worker-01 and worker-02, excludes mac.
        rc, out, err = self._run_queue(["@worker", "--json"])
        self.assertEqual(rc, 0, err)
        j_cls = json.loads(out)
        self.assertEqual([b["name"] for b in j_cls["boxes"]], ["worker-01", "worker-02"])
        self.assertEqual([q["id"] for q in j_cls["queue"]], ["q3", "q4"])

        # Box filter for mac includes only mac jobs.
        rc, out, err = self._run_queue(["macos-01", "--json"])
        self.assertEqual(rc, 0, err)
        j_mac = json.loads(out)
        self.assertEqual([b["name"] for b in j_mac["boxes"]], ["macos-01"])
        self.assertEqual([r["id"] for r in j_mac["boxes"][0]["running"]], ["q2"])
        self.assertEqual([q["id"] for q in j_mac["queue"]], ["q5"])

        # Unknown target gives exit 64.
        rc, _out, err = self._run_queue(["no-such-box"])
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("unknown box", err)

    def test_cli_dispatch_subprocess(self) -> None:
        from tests.fakebox.env import cli_argv

        self._setup_standard_boxes()
        proc = subprocess.run(
            cli_argv("box-queue", "--json"),
            cwd=REPO_ROOT,
            env=self._env(),
            capture_output=True,
            text=True,
            timeout=15.0,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        data = json.loads(proc.stdout)
        self.assertEqual(data["version"], 1)
        self.assertEqual(data["queue"], [])


class TestQueueWhatIf(_QueueTestBase):
    """Tests for box-queue --what-if targets, exclusive, and no state save."""

    def test_what_if_targets_exclusive_and_nothing_saved(self) -> None:
        self._setup_standard_boxes()
        now = time.time()

        # Fill both slots on worker-01 with shared jobs (40m and 70m).
        r1 = self._make_request(
            req_id="q1",
            seq=1,
            agent="agent-b",
            target=Target(boxes=["worker-01"]),
            kind="shared",
            est_s=2400,
            state="running",
            box="worker-01",
            slots=1,
            now=now,
        )
        self._spawn_slot_child("r1", "worker-01", [1], r1)

        r2 = self._make_request(
            req_id="q2",
            seq=2,
            agent="agent-c",
            target=Target(boxes=["worker-01"]),
            kind="shared",
            est_s=4200,
            state="running",
            box="worker-01",
            slots=1,
            now=now,
        )
        self._spawn_slot_child("r2", "worker-01", [2], r2)

        # Put an active exclusive job on worker-02 (90m).
        r3 = self._make_request(
            req_id="q3",
            seq=3,
            agent="agent-d",
            target=Target(boxes=["worker-02"]),
            kind="exclusive",
            est_s=5400,
            state="running",
            box="worker-02",
            slots=2,
            now=now,
        )
        self._spawn_slot_child("r3", "worker-02", [1, 2], r3)

        # Put one queued exclusive request on worker-01 (30m).
        pw, _sw, psw = self._spawn_waiter_child("w4")
        w4 = self._make_request(
            req_id="q4",
            seq=4,
            agent="agent-e",
            target=Target(boxes=["worker-01"]),
            kind="exclusive",
            est_s=1800,
            pid=pw.pid,
            pid_start=psw,
            now=now,
        )

        self._save_state(QueueState(next_seq=5, requests=[r1, r2, r3, w4]))
        before_bytes = self.store.json_path.read_bytes()

        # 1. Single box text form.
        rc, out, err = self._run_queue(
            ["--what-if", "worker-01", "--est", "45m"], agent="agent-a"
        )
        self.assertEqual(rc, 0, err)
        line = out.strip()
        self.assertTrue(line.startswith("what-if: probable box worker-01; position 2; ETA "))
        self.assertIn("(in ", line)
        self.assertIn(", latest ", line)

        # 2. Single box JSON form has id=null.
        rc, out, err = self._run_queue(
            ["--what-if", "worker-01", "--est", "45m", "--json"], agent="agent-a"
        )
        self.assertEqual(rc, 0, err)
        j_box = json.loads(out)
        self.assertIsNone(j_box["id"])
        self.assertEqual(j_box["kind"], "shared")
        self.assertEqual(j_box["est_s"], 2700)
        self.assertEqual(j_box["hard_s"], self.qconf.hard_s(2700))
        self.assertEqual(j_box["probable_box"], "worker-01")
        self.assertTrue(j_box["eta_known"])
        self.assertEqual(j_box["position"], 2)

        # 3. @class picks worker-02 for an exclusive job when worker-02 frees at 90m vs worker-01 at 100m.
        rc, out, err = self._run_queue(
            ["--what-if", "@worker", "--exclusive", "--est", "30m", "--json"],
            agent="agent-a",
        )
        self.assertEqual(rc, 0, err)
        j_cls = json.loads(out)
        self.assertIsNone(j_cls["id"])
        self.assertEqual(j_cls["kind"], "exclusive")
        self.assertEqual(j_cls["target"], {"boxes": None, "class": "worker", "tags": []})
        self.assertEqual(j_cls["probable_box"], "worker-02")

        # 4. --any picks idle macos-01 right now.
        rc, out, err = self._run_queue(
            ["--what-if", "--any", "worker-01,macos-01", "--est", "30m", "--json"],
            agent="agent-a",
        )
        self.assertEqual(rc, 0, err)
        j_any = json.loads(out)
        self.assertIsNone(j_any["id"])
        self.assertEqual(j_any["probable_box"], "macos-01")
        self.assertEqual(j_any["target"]["boxes"], ["worker-01", "macos-01"])

        # 5. --tag gpu pins to worker-01.
        rc, out, err = self._run_queue(
            ["--what-if", "--tag", "gpu", "--est", "15m", "--json"],
            agent="agent-a",
        )
        self.assertEqual(rc, 0, err)
        j_tag = json.loads(out)
        self.assertIsNone(j_tag["id"])
        self.assertEqual(j_tag["probable_box"], "worker-01")
        self.assertEqual(j_tag["target"]["tags"], ["gpu"])

        # Nothing in queue.json changed.
        self.assertEqual(self.store.json_path.read_bytes(), before_bytes)

    def test_what_if_without_queue_file_and_off_box(self) -> None:
        self._write_box("worker-01", cls="worker", mode="off")
        self.assertFalse(self.store.json_path.exists())

        rc, out, err = self._run_queue(["--what-if", "worker-01", "--est", "20m"])
        self.assertEqual(rc, 0, err)
        self.assertIn("what-if: no box; position 1; ETA unknown", out)
        self.assertIn("worker-01 is off", out)
        self.assertFalse(self.store.json_path.exists())

    def test_what_if_round_and_agent_limit(self) -> None:
        self._setup_standard_boxes()
        now = time.time()

        # Agent A holds 2 active shared jobs on worker-01 (max_slots_per_agent=2).
        r1 = self._make_request(
            req_id="q1",
            seq=1,
            agent="agent-a",
            target=Target(boxes=["worker-01"]),
            kind="shared",
            est_s=1800,
            state="running",
            box="worker-01",
            slots=1,
            now=now,
        )
        self._spawn_slot_child("wl1", "worker-01", [1], r1)

        r2 = self._make_request(
            req_id="q2",
            seq=2,
            agent="agent-a",
            target=Target(boxes=["worker-01"]),
            kind="shared",
            est_s=2400,
            state="running",
            box="worker-01",
            slots=1,
            now=now,
        )
        self._spawn_slot_child("wl2", "worker-01", [2], r2)

        # Agent B has one queued request with round=1 on worker-02.
        pw, _sw, psw = self._spawn_waiter_child("wl3")
        w3 = self._make_request(
            req_id="q3",
            seq=3,
            agent="agent-b",
            target=Target(boxes=["worker-02"]),
            kind="shared",
            est_s=1800,
            pid=pw.pid,
            pid_start=psw,
            round_num=1,
            now=now,
        )
        self._save_state(QueueState(next_seq=4, requests=[r1, r2, w3]))

        # Agent C has 0 jobs (round=0), so what-if sorts ahead of q3 (round=1).
        rc, out, err = self._run_queue(
            ["--what-if", "worker-02", "--est", "20m", "--json"], agent="agent-c"
        )
        self.assertEqual(rc, 0, err)
        j_c = json.loads(out)
        self.assertEqual(j_c["position"], 1)
        self.assertEqual(j_c["probable_box"], "worker-02")

        # Agent A has 2 active shared jobs on worker-01 and hits per-box agent limit there.
        rc, out, err = self._run_queue(
            ["--what-if", "worker-01", "--est", "20m"], agent="agent-a"
        )
        self.assertEqual(rc, 0, err)
        self.assertIn("what-if: no box; position 2; ETA ~", out)
        self.assertIn("agent limit", out)

        rc, out, err = self._run_queue(
            ["--what-if", "worker-01", "--est", "20m", "--json"], agent="agent-a"
        )
        self.assertEqual(rc, 0, err)
        j_a = json.loads(out)
        self.assertIsNone(j_a["probable_box"])
        self.assertTrue(j_a["approximate"])
        self.assertIn("agent limit", j_a["blocked_reason"])


class TestQueueHistory(_QueueTestBase):
    """Tests for box-queue --history with and without --label."""

    def test_history_empty_full_label_and_json(self) -> None:
        # Empty history.
        rc, out, err = self._run_queue(["--history"])
        self.assertEqual(rc, 0, err)
        self.assertEqual(out.strip(), "history: (empty)")

        rc, out, err = self._run_queue(["--history", "--json"])
        self.assertEqual(rc, 0, err)
        self.assertEqual(json.loads(out), [])

        hist = History(self.state_dir)
        entries = [
            {
                "id": "q1",
                "seq": 1,
                "agent": "agent-a",
                "label": "suite3",
                "kind": "exclusive",
                "box": "worker-01",
                "est_s": 1800,
                "hard_s": 2400,
                "real_s": 1800,
                "rc": 0,
                "end": "2026-12-14T10:30:00+00:00",
            },
            {
                "id": "q2",
                "seq": 2,
                "agent": "agent-b",
                "label": "build",
                "kind": "shared",
                "box": "macos-01",
                "est_s": 600,
                "hard_s": 1200,
                "real_s": 300,
                "rc": 0,
                "end": "2026-12-14T10:40:00+00:00",
            },
            {
                "id": "q3",
                "seq": 3,
                "agent": "agent-a",
                "label": "suite3",
                "kind": "exclusive",
                "box": "worker-01",
                "est_s": 1800,
                "hard_s": 2400,
                "real_s": 2700,
                "rc": 0,
                "end": "2026-12-14T11:30:00+00:00",
            },
            {
                "id": "q4",
                "seq": 4,
                "agent": "agent-a",
                "label": "suite3",
                "kind": "exclusive",
                "box": "worker-02",
                "est_s": 1800,
                "hard_s": 2400,
                "real_s": 2160,
                "rc": 76,
                "end": "2026-12-14T12:10:00+00:00",
            },
            {
                "id": "q5",
                "seq": 5,
                "agent": "agent-b",
                "label": "lostjob",
                "kind": "shared",
                "box": "worker-01",
                "est_s": 600,
                "hard_s": 1200,
                "real_s": None,
                "rc": None,
                "end": "lost",
            },
        ]
        for item in entries:
            hist.append(item)

        # Full text history, newest last.
        rc, out, err = self._run_queue(["--history"])
        self.assertEqual(rc, 0, err)
        lines = out.strip().splitlines()
        self.assertEqual(len(lines), 6)
        self.assertTrue(lines[1].startswith("q1"))
        self.assertTrue(lines[5].startswith("q5"))
        self.assertIn("1.50x", lines[3])
        self.assertIn("1.20x", lines[4])
        self.assertIn("76", lines[4])
        self.assertIn("lost", lines[5])

        # Filtered by --label suite3: median of [1.0, 1.5, 1.2] is 1.20x.
        rc, out, err = self._run_queue(["--history", "--label", "suite3"])
        self.assertEqual(rc, 0, err)
        self.assertIn("q1", out)
        self.assertIn("q3", out)
        self.assertIn("q4", out)
        self.assertNotIn("q2", out)
        self.assertIn("median ratio (suite3): 1.20x", out)

        # Filtered by --label build (fewer than 3 runs -> '-').
        rc, out, err = self._run_queue(["--history", "--label", "build"])
        self.assertEqual(rc, 0, err)
        self.assertIn("q2", out)
        self.assertIn("median ratio (build): -", out)

        # JSON with --label returns only the entries with that label, newest last.
        rc, out, err = self._run_queue(["--history", "--label", "suite3", "--json"])
        self.assertEqual(rc, 0, err)
        j_hist = json.loads(out)
        self.assertEqual([item["id"] for item in j_hist], ["q1", "q3", "q4"])


class TestQueueCancel(_QueueTestBase):
    """Tests for box-queue cancel permissions, tombstones, and SIGTERM."""

    def test_cancel_waiting_own_other_admin_and_unknown(self) -> None:
        self._setup_standard_boxes()
        p1, _s1, ps1 = self._spawn_waiter_child("c1")
        p2, _s2, ps2 = self._spawn_waiter_child("c2")
        q1 = self._make_request(
            req_id="q1",
            seq=1,
            agent="agent-a",
            target=Target(boxes=["worker-01"]),
            pid=p1.pid,
            pid_start=ps1,
        )
        q2 = self._make_request(
            req_id="q12",
            seq=12,
            agent="agent-b",
            target=Target(boxes=["worker-01"]),
            pid=p2.pid,
            pid_start=ps2,
        )
        self._save_state(QueueState(next_seq=13, requests=[q1, q2]))

        # Cancel own request without admin.
        rc, out, err = self._run_queue(
            ["cancel", "q1", "--reason", "not needed"], agent="agent-a"
        )
        self.assertEqual(rc, 0, err)
        self.assertIn("cancelled q1", out)
        st = self._load_state()
        self.assertIsNone(st.find("q1"))
        self.assertEqual(len(st.tombstones), 1)
        self.assertEqual(st.tombstones[0].id, "q1")
        self.assertEqual(st.tombstones[0].code, EX_CANCELLED)
        self.assertEqual(
            st.tombstones[0].reason, "cancelled by agent agent-a: not needed"
        )

        # Cancel another agent's request without admin -> refused with exact message.
        rc, _out, err = self._run_queue(["cancel", "q12"], agent="agent-a")
        self.assertEqual(rc, EX_USAGE)
        self.assertIn(
            "q12 belongs to agent agent-b; only the owner can cancel it (BOX_LEAD_ADMIN=1)",
            err,
        )
        st = self._load_state()
        self.assertIsNotNone(st.find("q12"))

        # Cancel another agent's request with admin -> tombstone 77 by owner.
        rc, out, err = self._run_queue(
            ["cancel", "q12", "--reason", "owner stop"],
            agent="agent-a",
            admin=True,
        )
        self.assertEqual(rc, 0, err)
        self.assertIn("cancelled q12", out)
        st = self._load_state()
        self.assertIsNone(st.find("q12"))
        tomb = [t for t in st.tombstones if t.id == "q12"][0]
        self.assertEqual(tomb.code, EX_CANCELLED)
        self.assertEqual(tomb.reason, "cancelled by the owner: owner stop")

        # Unknown id -> EX_USAGE.
        rc, _out, err = self._run_queue(["cancel", "q999"], agent="agent-a")
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("unknown request", err)

    def test_cancel_running_signals_live_child_and_skips_mismatched_pid_start(
        self,
    ) -> None:
        self._setup_standard_boxes()
        r1 = self._make_request(
            req_id="q20",
            seq=20,
            agent="agent-a",
            target=Target(boxes=["worker-01"]),
            state="running",
            box="worker-01",
            slots=1,
        )
        proc1, sig1, _ps1 = self._spawn_slot_child("cr1", "worker-01", [1], r1)

        r2 = self._make_request(
            req_id="q21",
            seq=21,
            agent="agent-a",
            target=Target(boxes=["worker-02"]),
            state="running",
            box="worker-02",
            slots=1,
        )
        proc2, sig2, ps2 = self._spawn_slot_child("cr2", "worker-02", [1], r2)
        # Corrupt pid_start to simulate a reused pid.
        r2.pid_start = ps2 + 99999

        self._save_state(QueueState(next_seq=22, requests=[r1, r2]))

        # Different agent without admin cannot signal q20.
        rc, _out, err = self._run_queue(["cancel", "q20"], agent="agent-b")
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("q20 belongs to agent agent-a", err)
        time.sleep(0.1)
        self.assertFalse(sig1.exists())

        # Owner agent cancels q20 -> child receives SIGTERM; q20 stays in queue.json.
        rc, out, err = self._run_queue(["cancel", "q20"], agent="agent-a")
        self.assertEqual(rc, 0, err)
        self.assertIn("SIGTERM", out)
        self.assertTrue(_wait_until(sig1.exists, timeout_s=5.0))
        self.assertEqual(sig1.read_text(encoding="utf-8"), str(int(signal.SIGTERM)))
        proc1.wait(timeout=5.0)
        self.assertIsNotNone(self._load_state().find("q20"))

        # Cancel q21 with mismatched pid_start -> no SIGTERM sent.
        rc, out, err = self._run_queue(["cancel", "q21"], agent="agent-a")
        self.assertEqual(rc, 0, err)
        self.assertIn("no signal sent", out)
        time.sleep(0.15)
        self.assertFalse(sig2.exists())
        self.assertIsNone(proc2.poll())


class TestQueueOwnerEdits(_QueueTestBase):
    """Tests for bump, move, retarget, set --limit-free, and set --est."""

    def test_bump_and_move_change_queue_order(self) -> None:
        self._setup_standard_boxes()
        p1, _s1, ps1 = self._spawn_waiter_child("m1")
        p2, _s2, ps2 = self._spawn_waiter_child("m2")
        p3, _s3, ps3 = self._spawn_waiter_child("m3")
        q1 = self._make_request(
            req_id="q1",
            seq=1,
            agent="agent-a",
            target=Target(boxes=["worker-01"]),
            pid=p1.pid,
            pid_start=ps1,
        )
        q2 = self._make_request(
            req_id="q2",
            seq=2,
            agent="agent-b",
            target=Target(boxes=["worker-01"]),
            pid=p2.pid,
            pid_start=ps2,
        )
        q3 = self._make_request(
            req_id="q3",
            seq=3,
            agent="agent-c",
            target=Target(boxes=["worker-01"]),
            pid=p3.pid,
            pid_start=ps3,
        )
        self._save_state(QueueState(next_seq=4, requests=[q1, q2, q3]))

        # Non-admin refused for bump and move.
        rc, _out, err = self._run_queue(["bump", "q3"])
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("BOX_LEAD_ADMIN=1", err)

        rc, _out, err = self._run_queue(["move", "q3", "--before", "q1"])
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("BOX_LEAD_ADMIN=1", err)

        # Bump q3 with default priority 10 -> q3 sorts first.
        rc, out, err = self._run_queue(["bump", "q3"], admin=True)
        self.assertEqual(rc, 0, err)
        self.assertIn("priority=10", out)
        st = self._load_state()
        self.assertEqual([r.id for r in schedule.queue_order(st.waiting())], ["q3", "q1", "q2"])

        # Bump q2 with explicit priority 20 -> order is q2, q3, q1.
        rc, out, err = self._run_queue(["bump", "q2", "--priority", "20"], admin=True)
        self.assertEqual(rc, 0, err)
        self.assertIn("priority=20", out)
        st = self._load_state()
        self.assertEqual([r.id for r in schedule.queue_order(st.waiting())], ["q2", "q3", "q1"])

        # Move q1 before q2 -> q1 gets priority=20, sub=-1, sorts first.
        rc, out, err = self._run_queue(
            ["move", "q1", "--before", "q2"], admin=True
        )
        self.assertEqual(rc, 0, err)
        self.assertIn("moved q1 before q2", out)
        st = self._load_state()
        req1 = st.find("q1")
        assert req1 is not None
        self.assertEqual(req1.priority, 20)
        self.assertEqual(req1.sub, -1)
        self.assertEqual(req1.seq, 1)
        self.assertEqual([r.id for r in schedule.queue_order(st.waiting())], ["q1", "q2", "q3"])

        # Move q3 before q1 -> q3 gets priority=20, sub=-2, sorts first.
        rc, _out, err = self._run_queue(
            ["move", "q3", "--before", "q1"], admin=True
        )
        self.assertEqual(rc, 0, err)
        st = self._load_state()
        self.assertEqual([r.id for r in schedule.queue_order(st.waiting())], ["q3", "q1", "q2"])

        # Move before self fails with EX_USAGE.
        rc, _out, err = self._run_queue(
            ["move", "q1", "--before", "q1"], admin=True
        )
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("before itself", err)

    def test_retarget_waiting_and_running_refusal(self) -> None:
        self._setup_standard_boxes()
        pw, _sw, psw = self._spawn_waiter_child("rt1")
        q1 = self._make_request(
            req_id="q1",
            seq=1,
            agent="agent-a",
            target=Target(boxes=["worker-01"]),
            pid=pw.pid,
            pid_start=psw,
            frozen=True,
            reserved_box="worker-01",
        )
        r2 = self._make_request(
            req_id="q2",
            seq=2,
            agent="agent-a",
            target=Target(boxes=["worker-01"]),
            state="running",
            box="worker-01",
            slots=1,
        )
        self._spawn_slot_child("rt2", "worker-01", [1], r2)
        self._save_state(QueueState(next_seq=3, requests=[q1, r2]))

        # Non-admin refused.
        rc, _out, err = self._run_queue(["retarget", "q1", "--box", "@worker"])
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("BOX_LEAD_ADMIN=1", err)

        # Admin retargets queued request to @worker and clears frozen and reserved_box.
        rc, out, err = self._run_queue(
            ["retarget", "q1", "--box", "@worker"], admin=True
        )
        self.assertEqual(rc, 0, err)
        self.assertIn("retargeted q1 to @worker", out)
        st = self._load_state()
        req1 = st.find("q1")
        assert req1 is not None
        self.assertEqual(req1.target, Target(cls="worker"))
        self.assertFalse(req1.frozen)
        self.assertIsNone(req1.reserved_box)

        # Admin retargets to one box.
        rc, _out, err = self._run_queue(
            ["retarget", "q1", "--box", "macos-01"], admin=True
        )
        self.assertEqual(rc, 0, err)
        req1 = self._load_state().find("q1")
        assert req1 is not None
        self.assertEqual(req1.target, Target(boxes=["macos-01"]))

        # Retarget on an active request fails.
        rc, _out, err = self._run_queue(
            ["retarget", "q2", "--box", "macos-01"], admin=True
        )
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("not in the waiting state", err)

    def test_set_limit_free(self) -> None:
        self._setup_standard_boxes()
        self._write_box("worker-01", cls="worker", slots=3, mode="shared")
        now = time.time()
        r1 = self._make_request(
            req_id="q1",
            seq=1,
            agent="agent-a",
            target=Target(boxes=["worker-01"]),
            state="running",
            box="worker-01",
            slots=1,
            now=now,
        )
        self._spawn_slot_child("lf_r1", "worker-01", [1], r1)
        r2 = self._make_request(
            req_id="q2",
            seq=2,
            agent="agent-a",
            target=Target(boxes=["worker-01"]),
            state="running",
            box="worker-01",
            slots=1,
            now=now,
        )
        self._spawn_slot_child("lf_r2", "worker-01", [2], r2)
        pw, _sw, psw = self._spawn_waiter_child("lf3")
        q3 = self._make_request(
            req_id="q3",
            seq=3,
            agent="agent-a",
            target=Target(boxes=["worker-01"]),
            pid=pw.pid,
            pid_start=psw,
            now=now,
        )
        self._save_state(QueueState(next_seq=4, requests=[r1, r2, q3]))

        # Before --limit-free, q3 is blocked by the per-box agent limit.
        rc, out, err = self._run_queue(["--json"])
        self.assertEqual(rc, 0, err)
        q3_before = json.loads(out)["queue"][0]
        self.assertIsNone(q3_before["probable_box"])
        self.assertIn("agent limit", q3_before["blocked_reason"])

        # Refused without admin.
        rc, _out, err = self._run_queue(["set", "q3", "--limit-free"])
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("BOX_LEAD_ADMIN=1", err)
        req3 = self._load_state().find("q3")
        assert req3 is not None
        self.assertFalse(req3.limit_free)

        # Succeeds with admin and unblocks q3 on worker-01.
        rc, out, err = self._run_queue(
            ["set", "q3", "--limit-free"], admin=True
        )
        self.assertEqual(rc, 0, err)
        self.assertIn("limit_free=true", out)
        req3 = self._load_state().find("q3")
        assert req3 is not None
        self.assertTrue(req3.limit_free)

        rc, out, err = self._run_queue(["--json"])
        self.assertEqual(rc, 0, err)
        q3_after = json.loads(out)["queue"][0]
        self.assertEqual(q3_after["probable_box"], "worker-01")
        self.assertIsNone(q3_after["blocked_reason"])

    def test_set_est_waiting_running_and_permissions(self) -> None:
        self._write_box(
            "worker-01",
            cls="worker",
            slots=2,
            max_est_shared="2h",
            max_est_exclusive="1h",
        )
        self._write_box(
            "worker-02",
            cls="worker",
            slots=2,
            max_est_shared="4h",
            max_est_exclusive="2h",
        )

        p1, _s1, ps1 = self._spawn_waiter_child("se1")
        w_pinned = self._make_request(
            req_id="q1",
            seq=1,
            agent="agent-a",
            target=Target(boxes=["worker-01"]),
            kind="shared",
            est_s=1800,
            pid=p1.pid,
            pid_start=ps1,
        )

        p2, _s2, ps2 = self._spawn_waiter_child("se2")
        w_class = self._make_request(
            req_id="q2",
            seq=2,
            agent="agent-b",
            target=Target(cls="worker"),
            kind="shared",
            est_s=1800,
            pid=p2.pid,
            pid_start=ps2,
        )

        r3 = self._make_request(
            req_id="q3",
            seq=3,
            agent="agent-a",
            target=Target(boxes=["worker-01"]),
            kind="shared",
            est_s=1800,
            hard_s=2400,
            state="running",
            box="worker-01",
            slots=1,
        )
        self._spawn_slot_child("se3", "worker-01", [1], r3)

        self._save_state(QueueState(next_seq=4, requests=[w_pinned, w_class, r3]))

        # Same agent updates own queued request; bare number means minutes; hard_s updates.
        rc, out, err = self._run_queue(["set", "q1", "--est", "60"], agent="agent-a")
        self.assertEqual(rc, 0, err)
        self.assertIn("est=1h", out)
        req1 = self._load_state().find("q1")
        assert req1 is not None
        self.assertEqual(req1.est_s, 3600)
        self.assertEqual(req1.hard_s, self.qconf.hard_s(3600))

        # Estimate above max_est of worker-01 (2h) is refused.
        rc, _out, err = self._run_queue(["set", "q1", "--est", "3h"], agent="agent-a")
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("max_est_shared", err)
        req1 = self._load_state().find("q1")
        assert req1 is not None
        self.assertEqual(req1.est_s, 3600)

        # Estimate below 1m is refused.
        rc, _out, err = self._run_queue(["set", "q1", "--est", "30s"], agent="agent-a")
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("minimum 1m", err)

        # Different agent without admin cannot edit q2.
        rc, _out, err = self._run_queue(["set", "q2", "--est", "3h"], agent="agent-a")
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("BOX_LEAD_ADMIN=1", err)

        # Admin edits q2 (@worker) to 3h: passes worker-02 (4h) even though worker-01 is 2h.
        rc, out, err = self._run_queue(
            ["set", "q2", "--est", "3h"], agent="agent-a", admin=True
        )
        self.assertEqual(rc, 0, err)
        self.assertIn("est=3h", out)
        req2 = self._load_state().find("q2")
        assert req2 is not None
        self.assertEqual(req2.est_s, 10800)
        self.assertEqual(req2.hard_s, self.qconf.hard_s(10800))

        # Active request q3: same agent without admin is refused.
        rc, _out, err = self._run_queue(["set", "q3", "--est", "45m"], agent="agent-a")
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("BOX_LEAD_ADMIN=1", err)
        req3 = self._load_state().find("q3")
        assert req3 is not None
        self.assertEqual(req3.est_s, 1800)
        self.assertEqual(req3.hard_s, 2400)

        # Active request q3: admin updates est_s only; hard_s stays 2400.
        rc, out, err = self._run_queue(
            ["set", "q3", "--est", "45m"], agent="agent-a", admin=True
        )
        self.assertEqual(rc, 0, err)
        self.assertIn("est=45m", out)
        self.assertIn("hard limit stays 40m", out)
        req3 = self._load_state().find("q3")
        assert req3 is not None
        self.assertEqual(req3.est_s, 2700)
        self.assertEqual(req3.hard_s, 2400)


if __name__ == "__main__":
    unittest.main()
