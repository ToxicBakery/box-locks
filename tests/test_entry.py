"""Tests for bin entry scripts and --help/-h CLI handlers."""

from __future__ import annotations

import os
from pathlib import Path
import stat
import subprocess
import sys
import tempfile
import unittest

REPO_ROOT = Path(__file__).resolve().parent.parent
BIN_DIR = REPO_ROOT / "bin"
COMMANDS = (
    "box-run",
    "box-cp",
    "box-status",
    "box-mode",
    "box-queue",
    "box-config",
)


class TestEntryScripts(unittest.TestCase):
    """Subprocess tests for the six bin/ entry scripts through links."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        root = Path(self._tmp.name)

        self.links_dir = root / "links"
        self.links_dir.mkdir()
        self.work_dir = root / "work"
        self.work_dir.mkdir()
        self.home_dir = root / "home"
        self.home_dir.mkdir()
        self.conf_dir = root / "conf"
        self.conf_dir.mkdir()
        self.state_dir = root / "state"
        self.state_dir.mkdir()

        for name in COMMANDS:
            os.symlink(BIN_DIR / name, self.links_dir / name)

        (self.conf_dir / "local1.conf").write_text(
            "\n".join(
                [
                    "ssh=local1",
                    "hosts=local1",
                    "class=local",
                    "tags=fast",
                    "slots=2",
                    "mode=shared",
                    "transport=local",
                ]
            )
            + "\n",
            encoding="utf-8",
        )

    def _clean_env(self, extra: dict[str, str] | None = None) -> dict[str, str]:
        """Build a clean environment without PYTHONPATH."""
        py_bin = str(Path(sys.executable).resolve().parent)
        base_path = os.environ.get("PATH", "/usr/bin:/bin")
        path_parts = [py_bin] if py_bin not in base_path.split(":") else []
        path_parts.append(base_path)
        env: dict[str, str] = {
            "PATH": ":".join(path_parts),
            "HOME": str(self.home_dir),
            "LC_ALL": "C.UTF-8",
        }
        if extra:
            env.update(extra)
        self.assertNotIn("PYTHONPATH", env)
        return env

    def _run_link(
        self,
        link_name: str,
        args: list[str],
        *,
        env: dict[str, str] | None = None,
    ) -> subprocess.CompletedProcess[str]:
        """Run one link from self.work_dir with a timeout."""
        run_env = self._clean_env() if env is None else env
        return subprocess.run(
            [str(self.links_dir / link_name), *args],
            cwd=str(self.work_dir),
            env=run_env,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )

    def test_scripts_are_executable_and_legacy_lib_is_gone(self) -> None:
        """All six entry scripts have mode 0755 and lib/box-lock.sh is absent."""
        for name in COMMANDS:
            path = BIN_DIR / name
            self.assertTrue(path.is_file(), f"{path} is absent")
            mode = stat.S_IMODE(path.stat().st_mode)
            self.assertEqual(mode, 0o755, f"{name} has mode {oct(mode)}")
        self.assertFalse((REPO_ROOT / "lib" / "box-lock.sh").exists())

    def test_all_links_help_and_short_h(self) -> None:
        """Each link handles --help and -h from another folder without PYTHONPATH."""
        expected_snippets: dict[str, tuple[str, ...]] = {
            "box-run": (
                "usage: box-run",
                "<box>",
                "@<class>",
                "--any",
                "--tag",
                "--est DUR",
                "bare number is minutes",
                "--wait DUR",
                "bare number is seconds",
                "inf",
                "--exclusive",
                "--light",
                "--label",
                "--allow-io",
                "--settle",
                "--prefer",
                "--push",
                "--pull",
                "--agent",
                "grace_factor",
                "25%",
                "10m",
                "background task",
                "64",
                "75",
                "76",
                "77",
            ),
            "box-cp": (
                "usage: box-cp",
                "rsync|scp",
                "--",
                "64",
                "75",
                "76",
                "77",
            ),
            "box-status": (
                "usage: box-status",
                "--json",
            ),
            "box-mode": (
                "usage: box-mode",
                "shared|exclusive-only|drain|off|hold|release",
                "--until",
                "--note",
                "--slots",
                "--cancel-queue",
                "--stop-running",
            ),
            "box-queue": (
                "box-queue [TARGET] [--json]",
                "--what-if",
                "--history",
                "cancel <id>",
                "bump <id>",
                "move <id> --before <id2>",
                "retarget <id> --box <name>|@class",
                "set <id>",
                "--limit-free",
                "--est DUR",
            ),
            "box-config": (
                "box-config check [--no-ssh]",
                "box-config show",
            ),
        }

        for name in COMMANDS:
            for flag in ("--help", "-h"):
                with self.subTest(cmd=name, flag=flag):
                    res = self._run_link(name, [flag])
                    self.assertEqual(
                        res.returncode,
                        0,
                        f"{name} {flag} failed:\nstdout={res.stdout}\nstderr={res.stderr}",
                    )
                    self.assertEqual(res.stderr, "")
                    for snippet in expected_snippets[name]:
                        self.assertIn(snippet, res.stdout)

    def test_renamed_link_keeps_fixed_command_name(self) -> None:
        """A link with another name still calls its fixed boxq.cli command."""
        os.symlink(BIN_DIR / "box-status", self.links_dir / "custom-status-link")
        res = self._run_link("custom-status-link", ["--help"])
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertEqual(res.stderr, "")
        self.assertIn("usage: box-status", res.stdout)

    def test_box_status_through_link(self) -> None:
        """box-status through the link reads the temporary config and state dirs."""
        env = self._clean_env(
            {
                "BOX_CONF_DIR": str(self.conf_dir),
                "BOX_STATE_DIR": str(self.state_dir),
            }
        )
        res = self._run_link("box-status", [], env=env)
        self.assertEqual(
            res.returncode,
            0,
            f"box-status failed:\nstdout={res.stdout}\nstderr={res.stderr}",
        )
        self.assertEqual(res.stderr, "")
        self.assertIn("local1:", res.stdout)
        self.assertIn("mode=shared", res.stdout)
        self.assertIn("slots=2", res.stdout)
        self.assertIn("slot 1: free", res.stdout)
        self.assertIn("slot 2: free", res.stdout)

    def test_box_run_through_link(self) -> None:
        """box-run through the link runs a local job and prints its output."""
        env = self._clean_env(
            {
                "BOX_CONF_DIR": str(self.conf_dir),
                "BOX_STATE_DIR": str(self.state_dir),
            }
        )
        res = self._run_link(
            "box-run",
            ["local1", "--est", "1m", "--", "echo", "ok"],
            env=env,
        )
        self.assertEqual(
            res.returncode,
            0,
            f"box-run failed:\nstdout={res.stdout}\nstderr={res.stderr}",
        )
        self.assertIn("ok", res.stdout.splitlines())

    def test_help_flag_after_double_dash_goes_to_command(self) -> None:
        """A --help or -h token after -- runs inside the remote command."""
        env = self._clean_env(
            {
                "BOX_CONF_DIR": str(self.conf_dir),
                "BOX_STATE_DIR": str(self.state_dir),
            }
        )
        res = self._run_link(
            "box-run",
            ["local1", "--est", "1m", "--", "printf", "%s", "--help"],
            env=env,
        )
        self.assertEqual(res.returncode, 0, res.stderr)
        lines = res.stdout.splitlines()
        self.assertIn("--help", lines)
        self.assertNotIn("usage: box-run", res.stdout)

    def test_existing_pythonpath_is_preserved(self) -> None:
        """The entry script keeps a caller PYTHONPATH when it adds the repo root."""
        env = self._clean_env()
        env["PYTHONPATH"] = "/nonexistent/extra/path"
        res = self._run_link("box-config", ["--help"], env=env)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn("box-config check [--no-ssh]", res.stdout)


if __name__ == "__main__":
    unittest.main()
