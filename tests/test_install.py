"""Tests for install.sh, config/queue.conf, and config/install-keys."""

from __future__ import annotations

import contextlib
import fcntl
import io
import json
import os
from pathlib import Path
import stat
import subprocess
import sys
import tempfile
import unittest

from boxq import config

REPO_ROOT = Path(__file__).resolve().parent.parent
INSTALL_SH = REPO_ROOT / "install.sh"
LEGACY_COMMANDS = ("box-run", "box-cp", "box-status", "box-mode")
ALL_COMMANDS = (
    "box-run",
    "box-cp",
    "box-status",
    "box-mode",
    "box-queue",
    "box-config",
)
NEW_ONLY_COMMANDS = ("box-queue", "box-config")


def _snapshot_tree(root: Path) -> dict[str, tuple[str, bytes | str, int]]:
    """Return a deterministic snapshot of every entry under root."""
    snap: dict[str, tuple[str, bytes | str, int]] = {}
    for current, dirs, files in os.walk(root, followlinks=False):
        dirs.sort()
        files.sort()
        cur_path = Path(current)
        for name in dirs:
            entry = cur_path / name
            rel = entry.relative_to(root).as_posix()
            if entry.is_symlink():
                snap[rel] = ("link", os.readlink(entry), 0)
            else:
                mode = stat.S_IMODE(entry.lstat().st_mode)
                snap[rel] = ("dir", "", mode)
        for name in files:
            entry = cur_path / name
            rel = entry.relative_to(root).as_posix()
            if entry.is_symlink():
                snap[rel] = ("link", os.readlink(entry), 0)
            else:
                mode = stat.S_IMODE(entry.lstat().st_mode)
                snap[rel] = ("file", entry.read_bytes(), mode)
    return snap


def _parse_manifest(manifest_path: Path) -> list[tuple[str, str]]:
    """Read non-comment tab-separated lines from a backup MANIFEST."""
    rows: list[tuple[str, str]] = []
    for raw in manifest_path.read_text(encoding="utf-8").splitlines():
        if not raw or raw.startswith("#"):
            continue
        rel_path, orig_path = raw.split("\t", 1)
        rows.append((rel_path, orig_path))
    return rows


class TestQueueConfFile(unittest.TestCase):
    """Tests for config/queue.conf defaults and structure."""

    def test_queue_conf_has_all_design_keys_and_matches_defaults(self) -> None:
        """config/queue.conf loads cleanly and matches QueueConfig defaults."""
        qconf_path = REPO_ROOT / "config" / "queue.conf"
        self.assertTrue(qconf_path.is_file())

        expected_keys = [
            "grace_factor",
            "grace_min",
            "freeze_window",
            "overrun_step",
            "require_est",
            "local_guard",
            "default_est_shared",
            "default_est_exclusive",
            "max_slots_per_agent",
            "max_queued_per_agent",
            "max_exclusive_per_agent",
            "heartbeat_timeout",
            "light_timeout",
            "light_rate",
            "copy_timeout",
            "copy_max",
        ]

        lines = qconf_path.read_text(encoding="utf-8").splitlines()
        found_keys: list[str] = []
        for idx, line in enumerate(lines):
            stripped = line.strip()
            if not stripped or stripped.startswith("#"):
                continue
            self.assertIn("=", stripped)
            key = stripped.split("=", 1)[0].strip()
            found_keys.append(key)
            self.assertGreater(idx, 0, f"{key} has no comment line above it")
            self.assertTrue(
                lines[idx - 1].strip().startswith("#"),
                f"{key} does not have a comment line directly above it",
            )

        self.assertEqual(found_keys, expected_keys)

        err_buf = io.StringIO()
        with contextlib.redirect_stderr(err_buf):
            loaded = config.load_queue_config(REPO_ROOT / "config")
        self.assertEqual(err_buf.getvalue(), "")
        self.assertEqual(loaded, config.QueueConfig())
        self.assertEqual(loaded.extra, {})


class TestInstallScript(unittest.TestCase):
    """Subprocess tests for install.sh in a temporary fake home."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.home = self.root / "home"
        self.home.mkdir()

        self.bin_dir = self.home / ".local" / "bin"
        self.lib_dir = self.home / ".local" / "lib"
        self.hook_dir = self.home / ".claude" / "hooks"
        self.conf_dir = self.home / ".config" / "box-locks"
        self.state_dir = self.home / ".local" / "state" / "box-locks"
        self.backup_base = self.home / ".local" / "share" / "box-locks"

        self.fake_repo = self.root / "repo"
        (self.fake_repo / "config" / "install-keys").mkdir(parents=True)
        for sub in ("bin", "boxq", "hooks"):
            os.symlink(REPO_ROOT / sub, self.fake_repo / sub)
        (self.fake_repo / "config" / "queue.conf").write_bytes(
            (REPO_ROOT / "config" / "queue.conf").read_bytes()
        )
        (self.fake_repo / "config" / "install-keys" / "worker-01.keys").write_text(
            "# Default keys for worker-01.conf.\n"
            "hosts=worker-01 worker 192.0.2.11\n"
            "class=worker\n"
            "tags=gpu\n",
            encoding="utf-8",
        )
        (self.fake_repo / "config" / "install-keys" / "macos-01.keys").write_text(
            "# Default keys for macos-01.conf.\n"
            "hosts=macos-01 macos-box 192.0.2.20\n"
            "class=macos\n"
            "os=darwin\n"
            "copy_tool=rsync\n",
            encoding="utf-8",
        )

        for folder in (
            self.bin_dir,
            self.lib_dir,
            self.hook_dir,
            self.conf_dir,
            self.state_dir / "worker-01",
            self.state_dir / "macos-01",
        ):
            folder.mkdir(parents=True)

        self.original_bytes: dict[Path, bytes] = {}
        for name in LEGACY_COMMANDS:
            path = self.bin_dir / name
            data = f"#!/usr/bin/env bash\n# legacy {name}\necho legacy-{name}\n".encode(
                "utf-8"
            )
            path.write_bytes(data)
            path.chmod(0o755)
            self.original_bytes[path] = data

        self.lib_file = self.lib_dir / "box-lock.sh"
        lib_data = b"# legacy box-lock library\nbox_legacy() { :; }\n"
        self.lib_file.write_bytes(lib_data)
        self.lib_file.chmod(0o644)
        self.original_bytes[self.lib_file] = lib_data

        self.hook_file = self.hook_dir / "box-guard.sh"
        hook_data = b"#!/usr/bin/env bash\n# legacy box-guard hook\nexit 0\n"
        self.hook_file.write_bytes(hook_data)
        self.hook_file.chmod(0o755)
        self.original_bytes[self.hook_file] = hook_data

        self.worker_conf = self.conf_dir / "worker-01.conf"
        worker_data = (
            b"# worker-01 legacy config.\n"
            b"ssh=worker-01\n"
            b"slots=2\n"
            b"mode=off\n"
        )
        self.worker_conf.write_bytes(worker_data)
        self.original_bytes[self.worker_conf] = worker_data

        self.macos_conf = self.conf_dir / "macos-01.conf"
        macos_data = (
            b"# macOS legacy config.\n"
            b"ssh=192.0.2.20\n"
            b"slots=2\n"
            b"mode=shared\n"
        )
        self.macos_conf.write_bytes(macos_data)
        self.original_bytes[self.macos_conf] = macos_data

        (self.state_dir / "worker-01" / "slot1.lock").touch()
        (self.state_dir / "worker-01" / "slot2.lock").touch()
        (self.state_dir / "macos-01" / "slot1.lock").touch()

    def _clean_env(self) -> dict[str, str]:
        """Build an isolated environment rooted at self.home."""
        py_bin = str(Path(sys.executable).resolve().parent)
        base_path = os.environ.get("PATH", "/usr/bin:/bin")
        parts = [py_bin] if py_bin not in base_path.split(":") else []
        parts.append(base_path)
        return {
            "PATH": ":".join(parts),
            "HOME": str(self.home),
            "LC_ALL": "C.UTF-8",
        }

    def _run_install(self, *args: str) -> subprocess.CompletedProcess[str]:
        """Execute install.sh with the given arguments and a timeout."""
        return subprocess.run(
            [str(INSTALL_SH), *args],
            cwd=str(REPO_ROOT),
            env=self._clean_env(),
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )

    def _spawn_sleeper(self) -> subprocess.Popen[str]:
        """Start a short-lived background child and register cleanup."""
        proc = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(60)"],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            text=True,
        )

        def _stop() -> None:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)

        self.addCleanup(_stop)
        return proc

    def _spawn_lock_holder(self, lock_file: Path) -> subprocess.Popen[str]:
        """Start a child process that holds flock on lock_file until stopped."""
        script = (
            "import fcntl, sys, time\n"
            "fh = open(sys.argv[1], 'a+')\n"
            "fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)\n"
            "print('LOCKED', flush=True)\n"
            "time.sleep(60)\n"
        )
        proc = subprocess.Popen(
            [sys.executable, "-c", script, str(lock_file)],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )

        def _stop() -> None:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)
            if proc.stdout is not None:
                proc.stdout.close()
            if proc.stderr is not None:
                proc.stderr.close()

        self.addCleanup(_stop)
        assert proc.stdout is not None
        ready = proc.stdout.readline().strip()
        self.assertEqual(ready, "LOCKED")
        return proc

    def test_install_script_is_executable(self) -> None:
        """install.sh exists with mode 0755."""
        self.assertTrue(INSTALL_SH.is_file())
        mode = stat.S_IMODE(INSTALL_SH.stat().st_mode)
        self.assertEqual(mode, 0o755, f"install.sh has mode {oct(mode)}")

    def test_dry_run_lists_actions_and_changes_nothing(self) -> None:
        """Dry run exits 0, lists backup, links, and keys, and changes no file."""
        before = _snapshot_tree(self.home)

        res = self._run_install(
            "--dry-run", "--repo", str(self.fake_repo), "--home", str(self.home)
        )
        self.assertEqual(
            res.returncode,
            0,
            f"dry run failed:\nstdout={res.stdout}\nstderr={res.stderr}",
        )

        after = _snapshot_tree(self.home)
        self.assertEqual(before, after)

        out = res.stdout
        self.assertIn("check 1 (legacy waiters): ok", out)
        self.assertIn("check 2 (slot locks): ok", out)
        self.assertIn("check 3 (queue.json): ok", out)
        self.assertIn("check 4 (box-config check --no-ssh): ok", out)

        self.assertIn("would create backup folder:", out)
        for path in self.original_bytes:
            self.assertIn(f"would back up {path}", out)
        for name in ALL_COMMANDS:
            self.assertIn(
                f"would link {self.bin_dir / name} -> {self.fake_repo / 'bin' / name}",
                out,
            )
        self.assertIn(
            f"would link {self.hook_file} -> {self.fake_repo / 'hooks' / 'box-guard.sh'}",
            out,
        )
        self.assertIn(f"would remove {self.lib_file}", out)
        self.assertIn(
            f"would add key to {self.worker_conf}: hosts=worker-01 worker 192.0.2.11",
            out,
        )
        self.assertIn(f"would add key to {self.worker_conf}: class=worker", out)
        self.assertIn(f"would add key to {self.worker_conf}: tags=gpu", out)
        self.assertIn(
            f"would add key to {self.macos_conf}: hosts=macos-01 macos-box 192.0.2.20",
            out,
        )
        self.assertIn(f"would add key to {self.macos_conf}: class=macos", out)
        self.assertIn(f"would add key to {self.macos_conf}: os=darwin", out)
        self.assertIn(f"would add key to {self.macos_conf}: copy_tool=rsync", out)
        self.assertIn(
            f"would copy {self.fake_repo / 'config' / 'queue.conf'} -> {self.conf_dir / 'queue.conf'}",
            out,
        )

    def test_real_run_and_second_run_idempotence(self) -> None:
        """Real run installs links, backs up old files, updates confs, and stays idempotent."""
        res = self._run_install("--repo", str(self.fake_repo), "--home", str(self.home))
        self.assertEqual(
            res.returncode,
            0,
            f"real install failed:\nstdout={res.stdout}\nstderr={res.stderr}",
        )

        # Links point into the repository.
        for name in ALL_COMMANDS:
            link = self.bin_dir / name
            self.assertTrue(link.is_symlink(), f"{link} is not a symlink")
            self.assertEqual(Path(os.readlink(link)), self.fake_repo / "bin" / name)
        self.assertTrue(self.hook_file.is_symlink())
        self.assertEqual(
            Path(os.readlink(self.hook_file)), self.fake_repo / "hooks" / "box-guard.sh"
        )

        # Legacy library is gone.
        self.assertFalse(self.lib_file.exists())
        self.assertFalse(self.lib_file.is_symlink())

        # Backup folder holds all old files and MANIFEST.
        backups = sorted(self.backup_base.glob("backup-*"))
        self.assertEqual(len(backups), 1)
        backup_dir = backups[0]
        self.assertIn(f"backup folder: {backup_dir}", res.stdout)

        manifest = backup_dir / "MANIFEST"
        self.assertTrue(manifest.is_file())
        rows = _parse_manifest(manifest)
        orig_set = {Path(orig) for _, orig in rows}
        self.assertEqual(orig_set, set(self.original_bytes.keys()))
        for rel_path, orig_path in rows:
            backed = backup_dir / rel_path
            self.assertTrue(backed.is_file())
            self.assertEqual(backed.read_bytes(), self.original_bytes[Path(orig_path)])

        # worker-01.conf has the new keys and keeps mode=off.
        worker_text = self.worker_conf.read_text(encoding="utf-8")
        self.assertIn("mode=off\n", worker_text)
        self.assertIn("slots=2\n", worker_text)
        self.assertIn("ssh=worker-01\n", worker_text)
        self.assertIn("hosts=worker-01 worker 192.0.2.11\n", worker_text)
        self.assertIn("class=worker\n", worker_text)
        self.assertIn("tags=gpu\n", worker_text)

        # macos-01.conf has the new keys and keeps mode=shared.
        macos_text = self.macos_conf.read_text(encoding="utf-8")
        self.assertIn("mode=shared\n", macos_text)
        self.assertIn("hosts=macos-01 macos-box 192.0.2.20\n", macos_text)
        self.assertIn("class=macos\n", macos_text)
        self.assertIn("os=darwin\n", macos_text)
        self.assertIn("copy_tool=rsync\n", macos_text)

        # queue.conf exists and matches the repo copy.
        qconf = self.conf_dir / "queue.conf"
        self.assertTrue(qconf.is_file())
        self.assertEqual(
            qconf.read_bytes(), (self.fake_repo / "config" / "queue.conf").read_bytes()
        )

        # A second run adds no key twice and copies symlinks as symlinks.
        worker_before_second = self.worker_conf.read_bytes()
        macos_before_second = self.macos_conf.read_bytes()
        res2 = self._run_install("--repo", str(self.fake_repo), "--home", str(self.home))
        self.assertEqual(
            res2.returncode,
            0,
            f"second install failed:\nstdout={res2.stdout}\nstderr={res2.stderr}",
        )
        self.assertEqual(self.worker_conf.read_bytes(), worker_before_second)
        self.assertEqual(self.macos_conf.read_bytes(), macos_before_second)
        self.assertNotIn("added key to", res2.stdout)

        backups_after = sorted(self.backup_base.glob("backup-*"))
        self.assertEqual(len(backups_after), 2)
        second_backup = [b for b in backups_after if b != backup_dir][0]
        backed_link = second_backup / ".local" / "bin" / "box-run"
        self.assertTrue(backed_link.is_symlink())
        self.assertEqual(Path(os.readlink(backed_link)), self.fake_repo / "bin" / "box-run")

    def test_current_keys_and_no_trailing_newline(self) -> None:
        """Install adds only absent keys, keeps current keys, and adds a newline."""
        self.worker_conf.write_text(
            "ssh=worker-01\nslots=2\nmode=hold\ntags=custom-tag",
            encoding="utf-8",
        )
        res = self._run_install("--repo", str(self.fake_repo), "--home", str(self.home))
        self.assertEqual(res.returncode, 0, res.stderr)
        lines = self.worker_conf.read_text(encoding="utf-8").splitlines()
        self.assertIn("mode=hold", lines)
        self.assertIn("tags=custom-tag", lines)
        self.assertNotIn("tags=gpu", lines)
        self.assertIn("hosts=worker-01 worker 192.0.2.11", lines)
        self.assertIn("class=worker", lines)

    def test_refused_with_busy_slot_lock(self) -> None:
        """Install refuses when a child holds a slot lock, and dry run continues."""
        lock_file = self.state_dir / "worker-01" / "slot1.lock"
        self._spawn_lock_holder(lock_file)

        # Verify the lock is truly busy from our process too.
        with open(lock_file, "a+", encoding="utf-8") as fh:
            with self.assertRaises(BlockingIOError):
                fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)

        before = _snapshot_tree(self.home)
        res = self._run_install("--repo", str(self.fake_repo), "--home", str(self.home))
        self.assertEqual(res.returncode, 1)
        self.assertIn("check 2 (slot locks): FAIL", res.stdout)
        self.assertIn(str(lock_file), res.stdout)
        self.assertIn("refused", res.stderr)
        self.assertEqual(_snapshot_tree(self.home), before)

        # Dry run reports the failed check and still lists planned actions.
        dry = self._run_install(
            "--dry-run", "--repo", str(self.fake_repo), "--home", str(self.home)
        )
        self.assertEqual(dry.returncode, 1)
        self.assertIn("check 2 (slot locks): FAIL", dry.stdout)
        self.assertIn("would link", dry.stdout)
        self.assertIn("would add key", dry.stdout)
        self.assertEqual(_snapshot_tree(self.home), before)

    def test_refused_with_live_pending_exclusive(self) -> None:
        """Install refuses when pending-exclusive names a live pid."""
        proc = self._spawn_sleeper()
        pend = self.state_dir / "worker-01" / "pending-exclusive"
        pend.write_text(f"{proc.pid}\n", encoding="utf-8")

        before = _snapshot_tree(self.home)
        res = self._run_install("--repo", str(self.fake_repo), "--home", str(self.home))
        self.assertEqual(res.returncode, 1)
        self.assertIn("check 1 (legacy waiters): FAIL", res.stdout)
        self.assertIn(str(proc.pid), res.stdout)
        self.assertIn("refused", res.stderr)
        self.assertEqual(_snapshot_tree(self.home), before)

        # Once the pid exits, install is no longer refused.
        proc.terminate()
        proc.wait(timeout=5)
        res_ok = self._run_install(
            "--dry-run", "--repo", str(self.fake_repo), "--home", str(self.home)
        )
        self.assertEqual(res_ok.returncode, 0, res_ok.stdout + res_ok.stderr)
        self.assertIn("check 1 (legacy waiters): ok", res_ok.stdout)

    def test_refused_with_waiting_or_running_request_in_queue_json(self) -> None:
        """Install refuses when queue.json has a request in state 'waiting' or 'running'."""
        qjson = self.state_dir / "queue.json"
        for state_name in ("waiting", "running"):
            with self.subTest(state=state_name):
                payload = {
                    "version": 1,
                    "next_seq": 2,
                    "reset_epoch": 0,
                    "requests": [{"id": "q1", "state": state_name}],
                    "tombstones": [],
                }
                qjson.write_text(json.dumps(payload), encoding="utf-8")
                before = _snapshot_tree(self.home)
                res = self._run_install(
                    "--repo", str(self.fake_repo), "--home", str(self.home)
                )
                self.assertEqual(res.returncode, 1)
                self.assertIn("check 3 (queue.json): FAIL", res.stdout)
                self.assertIn(f"q1 ({state_name})", res.stdout)
                self.assertIn("refused", res.stderr)
                self.assertEqual(_snapshot_tree(self.home), before)

        # An empty request list passes check 3.
        qjson.write_text(
            json.dumps(
                {
                    "version": 1,
                    "next_seq": 2,
                    "reset_epoch": 0,
                    "requests": [],
                    "tombstones": [],
                }
            ),
            encoding="utf-8",
        )
        res_ok = self._run_install(
            "--dry-run", "--repo", str(self.fake_repo), "--home", str(self.home)
        )
        self.assertEqual(res_ok.returncode, 0, res_ok.stdout + res_ok.stderr)
        self.assertIn("check 3 (queue.json): ok", res_ok.stdout)

    def test_agy_ssh_config_refused_with_key_and_allowed_without_key(self) -> None:
        """Install refuses agy ssh config with a key file and allows it without."""
        agy_ssh_dir = self.home / ".agy-docker" / "ssh"
        agy_ssh_dir.mkdir(parents=True)
        (agy_ssh_dir / "config").write_text(
            "Host worker-01\n  IdentityFile ~/.ssh/worker_ed25519\n",
            encoding="utf-8",
        )
        key_file = agy_ssh_dir / "worker_ed25519"
        key_file.write_text("fake-key\n", encoding="utf-8")

        before = _snapshot_tree(self.home)
        res_fail = self._run_install(
            "--repo", str(self.fake_repo), "--home", str(self.home)
        )
        self.assertEqual(res_fail.returncode, 1)
        self.assertIn("check 4 (box-config check --no-ssh): FAIL", res_fail.stdout)
        self.assertIn("worker-01", res_fail.stdout)
        self.assertIn("refused", res_fail.stderr)
        self.assertEqual(_snapshot_tree(self.home), before)

        # With an enabled agy box-guard hook, install succeeds even with the key.
        hooks_json = self.home / ".gemini" / "config" / "hooks.json"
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
        res_guarded = self._run_install(
            "--dry-run", "--repo", str(self.fake_repo), "--home", str(self.home)
        )
        self.assertEqual(
            res_guarded.returncode,
            0,
            f"install failed with agy box-guard hook:\nstdout={res_guarded.stdout}\nstderr={res_guarded.stderr}",
        )
        hooks_json.unlink()

        # Remove the key file: only a note remains, so install succeeds.
        key_file.unlink()
        res_ok = self._run_install(
            "--repo", str(self.fake_repo), "--home", str(self.home)
        )
        self.assertEqual(
            res_ok.returncode,
            0,
            f"install failed without agy key:\nstdout={res_ok.stdout}\nstderr={res_ok.stderr}",
        )
        self.assertIn("check 4 (box-config check --no-ssh): ok", res_ok.stdout)
        self.assertIn("its key is not there", res_ok.stdout)

    def test_restore_recovers_original_files_and_removes_new_links(self) -> None:
        """--restore puts back original bytes and removes box-queue and box-config."""
        repo_run_bytes = (REPO_ROOT / "bin" / "box-run").read_bytes()
        repo_hook_bytes = (REPO_ROOT / "hooks" / "box-guard.sh").read_bytes()

        res = self._run_install("--repo", str(self.fake_repo), "--home", str(self.home))
        self.assertEqual(res.returncode, 0, res.stdout + res.stderr)

        backups = sorted(self.backup_base.glob("backup-*"))
        self.assertEqual(len(backups), 1)
        backup_dir = backups[0]

        res_restore = self._run_install(
            "--restore", str(backup_dir), "--home", str(self.home)
        )
        self.assertEqual(
            res_restore.returncode,
            0,
            f"restore failed:\nstdout={res_restore.stdout}\nstderr={res_restore.stderr}",
        )

        # Every original file returns as a regular file with identical bytes.
        for path, expected in self.original_bytes.items():
            self.assertFalse(path.is_symlink(), f"{path} is still a symlink")
            self.assertTrue(path.is_file(), f"{path} was not restored")
            self.assertEqual(path.read_bytes(), expected)

        # New links that were absent before install are removed.
        for name in NEW_ONLY_COMMANDS:
            link = self.bin_dir / name
            self.assertFalse(link.exists(), f"{link} still exists")
            self.assertFalse(link.is_symlink(), f"{link} is still a symlink")
            self.assertIn(f"removed link {link}", res_restore.stdout)

        # Repository targets were not modified by restore.
        self.assertEqual((REPO_ROOT / "bin" / "box-run").read_bytes(), repo_run_bytes)
        self.assertEqual(
            (REPO_ROOT / "hooks" / "box-guard.sh").read_bytes(), repo_hook_bytes
        )

    def test_backup_and_restore_keep_symlink_target(self) -> None:
        """Backup copies a link itself without dereference and --restore puts it back."""
        legacy_target = self.root / "legacy-box-run.sh"
        legacy_target.write_text("#!/usr/bin/env bash\necho old\n", encoding="utf-8")
        legacy_target.chmod(0o755)
        box_run = self.bin_dir / "box-run"
        box_run.unlink()
        os.symlink(legacy_target, box_run)

        res = self._run_install("--repo", str(self.fake_repo), "--home", str(self.home))

        backups = sorted(self.backup_base.glob("backup-*"))
        self.assertEqual(len(backups), 1)
        backup_dir = backups[0]
        backed = backup_dir / ".local" / "bin" / "box-run"
        self.assertTrue(backed.is_symlink())
        self.assertEqual(Path(os.readlink(backed)), legacy_target)

        res_restore = self._run_install(
            "--restore", str(backup_dir), "--home", str(self.home)
        )
        self.assertEqual(res_restore.returncode, 0, res_restore.stdout + res_restore.stderr)
        self.assertTrue(box_run.is_symlink())
        self.assertEqual(Path(os.readlink(box_run)), legacy_target)


if __name__ == "__main__":
    unittest.main()
