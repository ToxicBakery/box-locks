"""Temporary fake box configs, test environments, and wait helpers."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
from typing import Any, TypeVar

from boxq import config, liveness
from boxq.clock import Clock

REPO_ROOT: Path = Path(__file__).resolve().parents[2]
FAKE_AGENT: Path = Path(__file__).resolve().with_name("fake_agent.py")

_T = TypeVar("_T")

_AMBIENT_CLEAR = (
    "BOX_AGENT",
    "BOX_CONF_DIR",
    "BOX_STATE_DIR",
    "BOX_HOME",
    "BOX_CLOCK_SCALE",
    "BOX_CLOCK_EPOCH",
    "BOX_PASS_S",
    "BOX_LEAD_ADMIN",
    "CLAUDE_CODE_SESSION_ID",
    "AGY_CONVERSATION_ID",
)

DEFAULT_BOXES: dict[str, dict[str, Any]] = {
    "fake1": {"cls": "fake", "slots": 2},
    "fake2": {"cls": "fake", "slots": 2},
    "other1": {"cls": "other", "slots": 2},
}


def write_box_conf(
    conf_dir: Path,
    name: str,
    *,
    cls: str | None = None,
    slots: int = 2,
    mode: str = "shared",
    tags: Sequence[str] = (),
    perf_epoch: str = "fake-1",
    light_max: int = 3,
    max_est_shared: str = "12h",
    max_est_exclusive: str = "3h",
    hosts: Sequence[str] = (),
    extra: Mapping[str, str] | None = None,
) -> Path:
    """Write one transport=local box config file in conf_dir."""
    conf_dir.mkdir(parents=True, exist_ok=True)
    host_list = list(hosts) if hosts else [name]
    lines = [
        f"ssh={name}",
        f"hosts={' '.join(host_list)}",
        f"class={cls or name}",
        f"tags={' '.join(tags)}",
        f"slots={slots}",
        f"mode={mode}",
        f"perf_epoch={perf_epoch}",
        f"light_max={light_max}",
        f"max_est_shared={max_est_shared}",
        f"max_est_exclusive={max_est_exclusive}",
        "transport=local",
    ]
    if extra:
        for key, val in extra.items():
            lines.append(f"{key}={val}")
    path = conf_dir / f"{name}.conf"
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def write_queue_conf(conf_dir: Path, values: Mapping[str, str]) -> Path:
    """Write queue.conf key-value pairs in conf_dir."""
    conf_dir.mkdir(parents=True, exist_ok=True)
    lines = [f"{key}={val}" for key, val in values.items()]
    path = conf_dir / "queue.conf"
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def _with_repo_pythonpath(existing: str | None) -> str:
    """Return a PYTHONPATH string that starts with REPO_ROOT."""
    root_text = str(REPO_ROOT)
    if not existing:
        return root_text
    parts = [part for part in existing.split(os.pathsep) if part]
    if root_text in parts:
        return existing
    return os.pathsep.join([root_text, *parts])


def cli_argv(cmd_name: str, *args: str) -> list[str]:
    """Return the subprocess argv for cmd_name, using BOX_TEST_BIN when set."""
    box_bin = os.environ.get("BOX_TEST_BIN")
    if box_bin:
        return [box_bin, cmd_name, *args]
    return [sys.executable, "-m", "boxq.cli", cmd_name, *args]


@dataclass
class FakeEnv:
    """Isolated conf, state, home, and scaled clock settings for one test."""

    root: Path
    conf_dir: Path
    state_dir: Path
    home_dir: Path
    scale: float
    epoch: float
    pass_s: float

    def env(
        self,
        agent: str | None = None,
        *,
        admin: bool = False,
        extra: Mapping[str, str] | None = None,
    ) -> dict[str, str]:
        """Build a clean subprocess environment for this fake cluster."""
        out = dict(os.environ)
        for key in _AMBIENT_CLEAR:
            out.pop(key, None)
        out["HOME"] = str(self.home_dir)
        out["BOX_HOME"] = str(self.home_dir)
        out["BOX_CONF_DIR"] = str(self.conf_dir)
        out["BOX_STATE_DIR"] = str(self.state_dir)
        out["BOX_CLOCK_SCALE"] = repr(self.scale)
        out["BOX_CLOCK_EPOCH"] = repr(self.epoch)
        out["BOX_PASS_S"] = repr(self.pass_s)
        out["PYTHONPATH"] = _with_repo_pythonpath(out.get("PYTHONPATH"))
        if agent is not None:
            out["BOX_AGENT"] = agent
        if admin:
            out["BOX_LEAD_ADMIN"] = "1"
        if extra:
            out.update(extra)
        return out

    def clock(self) -> Clock:
        """Return a Clock that matches this test environment."""
        return Clock(scale=self.scale, epoch=self.epoch)

    def run_cli(
        self,
        cmd_name: str,
        args: Sequence[str],
        *,
        agent: str | None = None,
        admin: bool = False,
        timeout: float = 30.0,
        extra_env: Mapping[str, str] | None = None,
    ) -> subprocess.CompletedProcess[str]:
        """Run boxq CLI cmd_name args with a timeout."""
        return subprocess.run(
            cli_argv(cmd_name, *args),
            cwd=str(self.root),
            env=self.env(agent=agent, admin=admin, extra=extra_env),
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )

    def read_queue_json(self) -> dict[str, Any]:
        """Read queue.json from state_dir, or return an empty dict."""
        path = self.state_dir / "queue.json"
        if not path.is_file():
            return {}
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return {}
        return data if isinstance(data, dict) else {}

    def queue_requests(self) -> list[dict[str, Any]]:
        """Return the raw requests list from queue.json."""
        data = self.read_queue_json()
        raw = data.get("requests")
        if not isinstance(raw, list):
            return []
        return [item for item in raw if isinstance(item, dict)]

    def queue_json_cmd(self, timeout: float = 15.0) -> dict[str, Any]:
        """Run box-queue --json and return the parsed dictionary."""
        res = self.run_cli("box-queue", ["--json"], agent="probe", timeout=timeout)
        if res.returncode != 0:
            raise RuntimeError(
                f"box-queue --json failed ({res.returncode}): {res.stderr}"
            )
        data = json.loads(res.stdout)
        assert isinstance(data, dict)
        return data

    def read_history(self) -> list[dict[str, Any]]:
        """Read all JSON entries from history.jsonl."""
        path = self.state_dir / "history.jsonl"
        if not path.is_file():
            return []
        out: list[dict[str, Any]] = []
        for raw_line in path.read_text(encoding="utf-8").splitlines():
            stripped = raw_line.strip()
            if not stripped:
                continue
            try:
                item = json.loads(stripped)
            except ValueError:
                continue
            if isinstance(item, dict):
                out.append(item)
        return out

    def box_slot_busy(self, box_name: str, slot_num: int) -> bool:
        """Return True when slot_num on box_name has a held flock."""
        return liveness.slot_busy(self.state_dir / box_name, slot_num)

    def boxes(self) -> dict[str, config.BoxConfig]:
        """Load the current box configs from conf_dir."""
        return config.load_boxes(self.conf_dir)


def make_fake_env(
    root: Path,
    boxes: Mapping[str, Mapping[str, Any]] | None = None,
    *,
    scale: float = 600.0,
    epoch: float | None = None,
    pass_s: float = 0.2,
    queue_conf: Mapping[str, str] | None = None,
) -> FakeEnv:
    """Create temporary conf, state, and home folders with transport=local boxes."""
    root_path = Path(root)
    conf_dir = root_path / "conf"
    state_dir = root_path / "state"
    home_dir = root_path / "home"
    conf_dir.mkdir(parents=True, exist_ok=True)
    state_dir.mkdir(parents=True, exist_ok=True)
    home_dir.mkdir(parents=True, exist_ok=True)

    box_specs = DEFAULT_BOXES if boxes is None else boxes
    for name, spec in box_specs.items():
        write_box_conf(conf_dir, name, **dict(spec))

    if queue_conf is not None:
        write_queue_conf(conf_dir, queue_conf)

    chosen_epoch = time.time() if epoch is None else float(epoch)
    return FakeEnv(
        root=root_path,
        conf_dir=conf_dir,
        state_dir=state_dir,
        home_dir=home_dir,
        scale=float(scale),
        epoch=chosen_epoch,
        pass_s=float(pass_s),
    )


def wait_for(
    predicate: Callable[[], _T],
    timeout_s: float,
    *,
    poll_s: float = 0.03,
    desc: str = "condition",
) -> _T:
    """Wait until predicate returns a truthy value or timeout_s ends."""
    deadline = time.monotonic() + timeout_s
    while True:
        value = predicate()
        if value:
            return value
        rem = deadline - time.monotonic()
        if rem <= 0:
            raise TimeoutError(f"timed out after {timeout_s:.2f}s for {desc}")
        time.sleep(min(poll_s, rem))


def pid_exists(pid: int) -> bool:
    """Return True when pid exists and is not a zombie."""
    if pid <= 0:
        return False
    state = liveness.pid_state(pid)
    if state is not None:
        return state != "Z"
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


def kill_pid_or_group(pid: int, sig: int = signal.SIGKILL) -> None:
    """Send sig to the process group of pid (if it is the leader) and to pid."""
    if pid <= 0 or pid == os.getpid():
        return
    try:
        if os.getpgid(pid) == pid:
            os.killpg(pid, sig)
    except OSError:
        pass
    try:
        os.kill(pid, sig)
    except OSError:
        pass


def _pids_in_sessions(sids: set[int]) -> list[int]:
    """Return all live pids in /proc whose session id is in sids."""
    if not sids:
        return []
    proc_root = Path("/proc")
    if not proc_root.is_dir():
        return []
    my_pid = os.getpid()
    found: list[int] = []
    try:
        entries = list(proc_root.iterdir())
    except OSError:
        return []
    for entry in entries:
        if not entry.name.isdigit():
            continue
        pid = int(entry.name)
        if pid == my_pid:
            continue
        try:
            raw = (entry / "stat").read_text(encoding="utf-8", errors="replace")
        except OSError:
            continue
        rparen = raw.rfind(")")
        if rparen < 0:
            continue
        fields = raw[rparen + 1 :].split()
        if len(fields) < 4:
            continue
        try:
            sid = int(fields[3])
        except ValueError:
            continue
        if sid in sids:
            found.append(pid)
    return found


def kill_children(
    procs: Sequence[subprocess.Popen[Any]],
    *,
    extra_pids: Sequence[int] = (),
) -> None:
    """Stop and reap all child processes, their sessions, and extra pids."""
    sids = {proc.pid for proc in procs if proc.pid > 0}
    for pid in extra_pids:
        kill_pid_or_group(pid, signal.SIGKILL)

    for proc in procs:
        if proc.poll() is None:
            kill_pid_or_group(proc.pid, signal.SIGKILL)

    for pid in _pids_in_sessions(sids):
        kill_pid_or_group(pid, signal.SIGKILL)

    for proc in procs:
        try:
            proc.wait(timeout=5.0)
        except subprocess.TimeoutExpired:
            kill_pid_or_group(proc.pid, signal.SIGKILL)
            try:
                proc.wait(timeout=2.0)
            except subprocess.TimeoutExpired:
                pass

    # Sweep once more in case a process forked during termination.
    for pid in _pids_in_sessions(sids):
        kill_pid_or_group(pid, signal.SIGKILL)
