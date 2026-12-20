"""Unit tests for boxq.guard quote-aware shell parser and local default-deny."""

from __future__ import annotations

import contextlib
import io
import json
from pathlib import Path
import tempfile
import unittest

from boxq import guard


class TestGuardParserAndPolicy(unittest.TestCase):
    """Tests for boxq.guard under off, warn, and enforce local_guard modes."""

    def _make_conf(self, local_guard: str = "enforce") -> Path:
        td = tempfile.TemporaryDirectory()
        self.addCleanup(td.cleanup)
        conf_dir = Path(td.name)
        (conf_dir / "workstation.conf").write_text(
            "ssh=workstation\n"
            "hosts=workstation localhost 127.0.0.1\n"
            "class=workstation\n"
            "slots=4\n"
            "mode=shared\n",
            encoding="utf-8",
        )
        (conf_dir / "worker-01.conf").write_text(
            "ssh=worker-01\n"
            "hosts=worker-01 192.0.2.11\n"
            "class=worker\n"
            "slots=2\n"
            "mode=shared\n",
            encoding="utf-8",
        )
        (conf_dir / "queue.conf").write_text(
            f"local_guard={local_guard}\n"
            "local_box=workstation\n"
            "owner_commands=box-admin\n"
            "local_guard_exempt=orchestrator-docker orchestrator-pick orchestrator-tasks\n"
            "local_guard_eval_exempt=orchestrator-pick\n",
            encoding="utf-8",
        )
        return conf_dir

    def test_enforce_allows_box_commands_and_quoted_shell(self) -> None:
        cfg = guard.load_guard_config(self._make_conf("enforce"))
        allowed = [
            "box-status",
            "box-status workstation",
            "box-queue --what-if @worker --est 20m",
            "box-config show",
            "box-cp worker-01 -- rsync -a src/ worker-01:dst/",
            "box-run workstation --light -- git status",
            "box-run workstation --light -- 'git status && git diff | head -n 20'",
            "box-run workstation --light -- 'echo $(date); ls | wc -l'",
            'box-run workstation --light -- "echo \\$(date)"',
            "box-run workstation --light -- ls > /tmp/out.log 2>&1",
            "box-status workstation && box-run workstation --light -- pwd",
            "BOX_AGENT=test-1 box-run workstation --est 5m -- cargo test",
            "BOX_LEAD_ADMIN=1 box-mode workstation drain --note maint",
            "BOX_LEAD_ADMIN=1 box-config check",
            "BOX_LEAD_ADMIN=1 box-admin reboot",
            "orchestrator-pick impl",
            "orchestrator-tasks /home/alice/workspace",
            "orchestrator-docker --account 1 -C /home/alice/workspace --prompt-file /tmp/p.txt",
            'eval "$(orchestrator-pick impl)"',
            'eval "$(orchestrator-pick impl --prefer 2)" && orchestrator-docker --account "$PICK_ACCOUNT" -C /w --prompt-file /tmp/p.txt',
        ]
        for cmd in allowed:
            with self.subTest(cmd=cmd):
                res = guard.check_command(cmd, cfg)
                self.assertFalse(res.blocked, f"unexpected block: {res.reason}")

    def test_enforce_blocks_direct_local_commands_and_bypasses(self) -> None:
        cfg = guard.load_guard_config(self._make_conf("enforce"))
        blocked = [
            ("ls -la", "direct local command 'ls'"),
            ("git status", "direct local command 'git'"),
            ("cargo test -p myapp", "direct local command 'cargo'"),
            ("box-run workstation --light -- git log | head -n 10", "direct local command 'head'"),
            ("cd /tmp && box-run workstation --light -- pwd", "direct local command 'cd'"),
            ('box-run workstation --light -- "echo $(date)"', "direct local command 'date'"),
            ("box-run workstation --light -- `whoami`", "direct local command 'whoami'"),
            ("bash -c 'box-run workstation --light -- ls'", "direct local command 'bash'"),
            ("sudo box-run workstation --light -- ls", "direct local command 'box-run'"),
            ('eval "ls"', "direct local command 'eval'"),
            ('eval "$(ls)"', "direct local command 'ls'"),
            ('eval "$(orchestrator-pick impl); ls"', "direct local command 'eval'"),
            ("box-run workstation --light -- ssh worker-01 uptime", "direct ssh"),
            ("box-run workstation --light -- 'ssh worker-01 uptime'", "direct ssh"),
            ("box-run workstation --light -- box-mode worker-01 off", "owner and the lead only"),
            ("box-admin reboot", "owner and the lead only"),
            ("ssh workstation ls", "direct ssh"),
            ("ssh 127.0.0.1 ls", "direct ssh"),
            ("ssh localhost ls", "direct ssh"),
            ("box-mode workstation off", "owner and the lead only"),
        ]
        for cmd, needle in blocked:
            with self.subTest(cmd=cmd):
                res = guard.check_command(cmd, cfg)
                self.assertTrue(res.blocked, f"expected block for {cmd!r}")
                self.assertIn(needle, res.reason)

    def test_subst_hint_suggests_single_quotes(self) -> None:
        cfg = guard.load_guard_config(self._make_conf("enforce"))
        res = guard.check_command('box-run workstation --light -- "echo $(date)"', cfg)
        self.assertTrue(res.blocked)
        self.assertIn("single quotes", res.hint)

    def test_warn_mode_warns_without_blocking_local_commands(self) -> None:
        cfg = guard.load_guard_config(self._make_conf("warn"))
        res = guard.check_command("git status", cfg)
        self.assertFalse(res.blocked)
        self.assertEqual(len(res.warnings), 1)
        self.assertIn("git", res.warnings[0])

        # Owner and direct SSH rules still block in warn mode.
        ssh_res = guard.check_command("ssh worker-01 ls", cfg)
        self.assertTrue(ssh_res.blocked)

    def test_cli_json_for_claude_and_agy(self) -> None:
        conf_dir = self._make_conf("enforce")
        old_env = guard.os.environ.get("BOX_CONF_DIR")
        guard.os.environ["BOX_CONF_DIR"] = str(conf_dir)
        try:
            # Claude mode blocks with exit 2.
            buf_in = io.StringIO(json.dumps({"tool_input": {"command": "ls"}}))
            buf_err = io.StringIO()
            with contextlib.redirect_stderr(buf_err):
                orig_stdin = guard.sys.stdin
                guard.sys.stdin = buf_in
                try:
                    rc = guard.main([])
                finally:
                    guard.sys.stdin = orig_stdin
            self.assertEqual(rc, 2)
            self.assertIn("box-run workstation --light", buf_err.getvalue())

            # Agy mode denies with JSON decision.
            buf_in = io.StringIO(
                json.dumps({"toolCall": {"args": {"CommandLine": "ls"}}})
            )
            buf_out = io.StringIO()
            with contextlib.redirect_stdout(buf_out):
                orig_stdin = guard.sys.stdin
                guard.sys.stdin = buf_in
                try:
                    rc = guard.main(["--agy"])
                finally:
                    guard.sys.stdin = orig_stdin
            self.assertEqual(rc, 0)
            parsed = json.loads(buf_out.getvalue())
            self.assertEqual(parsed["decision"], "deny")
            self.assertIn("box-run workstation --light", parsed["reason"])

            # Agy mode allows valid box-run.
            buf_in = io.StringIO(
                json.dumps(
                    {
                        "toolCall": {
                            "args": {
                                "CommandLine": "box-run workstation --light -- 'ls | head -n 5'"
                            }
                        }
                    }
                )
            )
            buf_out = io.StringIO()
            with contextlib.redirect_stdout(buf_out):
                orig_stdin = guard.sys.stdin
                guard.sys.stdin = buf_in
                try:
                    rc = guard.main(["--agy"])
                finally:
                    guard.sys.stdin = orig_stdin
            self.assertEqual(rc, 0)
            self.assertEqual(json.loads(buf_out.getvalue()), {})
        finally:
            if old_env is None:
                guard.os.environ.pop("BOX_CONF_DIR", None)
            else:
                guard.os.environ["BOX_CONF_DIR"] = old_env


if __name__ == "__main__":
    unittest.main()
