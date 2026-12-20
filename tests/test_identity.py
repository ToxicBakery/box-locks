"""Unit tests for boxq.identity."""

from __future__ import annotations

import os
from pathlib import Path
import tempfile
import unittest

from boxq.errors import BoxError, EX_USAGE
from boxq.identity import default_agent, resolve_agent, valid_agent


class TestIdentity(unittest.TestCase):
    """Tests for valid_agent, default_agent, and resolve_agent."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.proc_dir = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _add_proc(
        self, pid: int, comm: str, ppid: int, session: int, stat_comm: str | None = None
    ) -> None:
        pdir = self.proc_dir / str(pid)
        pdir.mkdir(parents=True, exist_ok=True)
        name_in_stat = comm if stat_comm is None else stat_comm
        (pdir / "stat").write_text(
            f"{pid} ({name_in_stat}) S {ppid} {session} {session} 0 -1 4194304\n",
            encoding="utf-8",
        )
        (pdir / "comm").write_text(f"{comm}\n", encoding="utf-8")

    def test_valid_agent(self) -> None:
        self.assertTrue(valid_agent("bench-1"))
        self.assertTrue(valid_agent("a.b_c-0"))
        self.assertTrue(valid_agent("a" * 32))
        self.assertFalse(valid_agent(""))
        self.assertFalse(valid_agent("a" * 33))
        self.assertFalse(valid_agent("bad space"))
        self.assertFalse(valid_agent("bad/slash"))
        self.assertFalse(valid_agent("bad@at"))

    def test_box_agent_wins_and_validates(self) -> None:
        self._add_proc(500, "bash", 400, 1234)
        self._add_proc(400, "claude", 1, 1234)
        env = {
            "BOX_AGENT": "bench-1",
            "CLAUDE_CODE_SESSION_ID": "52daad76-922a-4000-8000-000000000000",
            "AGY_CONVERSATION_ID": "0f1e2d3c4b5a",
        }
        self.assertEqual(
            default_agent(env, 500, proc=str(self.proc_dir)),
            "bench-1",
        )

        with self.assertRaises(BoxError) as ctx:
            default_agent({"BOX_AGENT": "bad name"}, 500, proc=str(self.proc_dir))
        self.assertEqual(ctx.exception.code, EX_USAGE)
        self.assertIn("BOX_AGENT 'bad name' is not valid", ctx.exception.message)

    def test_session_env_ids(self) -> None:
        self._add_proc(500, "bash", 400, 1234)
        self._add_proc(400, "claude", 1, 1234)

        cc_env = {
            "CLAUDE_CODE_SESSION_ID": "52daad76-922a-4000-8000-000000000000",
            "AGY_CONVERSATION_ID": "0f1e2d3c4b5a",
        }
        self.assertEqual(
            default_agent(cc_env, 500, proc=str(self.proc_dir)),
            "cc-52daad76",
        )

        agy_env = {"AGY_CONVERSATION_ID": "0f1e2d3c4b5a"}
        self.assertEqual(
            default_agent(agy_env, 500, proc=str(self.proc_dir)),
            "agy-0f1e2d3c",
        )

    def test_proc_tree_claude_and_agy(self) -> None:
        self._add_proc(500, "bash", 400, 2222)
        self._add_proc(400, "claude", 1, 2222)
        self.assertEqual(
            default_agent({}, 500, proc=str(self.proc_dir)),
            "cc-p400",
        )

        self._add_proc(400, "agy", 1, 2222)
        self.assertEqual(
            default_agent({}, 500, proc=str(self.proc_dir)),
            "agy-p400",
        )

        self._add_proc(400, "antigravity", 1, 2222)
        self.assertEqual(
            default_agent({}, 500, proc=str(self.proc_dir)),
            "agy-p400",
        )

    def test_stat_name_with_spaces_and_parens(self) -> None:
        self._add_proc(500, "odd", 400, 3333, stat_comm="my (odd) name")
        self._add_proc(400, "sh", 300, 3333, stat_comm="a ) b ( c")
        self._add_proc(300, "claude", 1, 3333)
        self.assertEqual(
            default_agent({}, 500, proc=str(self.proc_dir)),
            "cc-p300",
        )

    def test_no_marker_and_missing_stat(self) -> None:
        self._add_proc(500, "bash", 400, 7777)
        self._add_proc(400, "tmux", 1, 7777)
        self.assertEqual(
            default_agent({}, 500, proc=str(self.proc_dir)),
            "user-7777",
        )

        self.assertEqual(
            default_agent({}, 99999, proc=str(self.proc_dir)),
            "user-unknown",
        )

    def test_proc_loop_terminates(self) -> None:
        self._add_proc(500, "bash", 400, 8888)
        self._add_proc(400, "sh", 300, 8888)
        self._add_proc(300, "zsh", 400, 8888)
        self.assertEqual(
            default_agent({}, 500, proc=str(self.proc_dir)),
            "user-8888",
        )

    def test_resolve_agent(self) -> None:
        env = {"CLAUDE_CODE_SESSION_ID": "52daad76-922a-4000"}
        self.assertEqual(
            resolve_agent(None, env, 500, proc=str(self.proc_dir)),
            "cc-52daad76",
        )
        self.assertEqual(
            resolve_agent("cc-52daad76", env, 500, proc=str(self.proc_dir)),
            "cc-52daad76",
        )

        with self.assertRaises(BoxError) as ctx:
            resolve_agent("other-agent", env, 500, proc=str(self.proc_dir))
        self.assertEqual(ctx.exception.code, EX_USAGE)
        self.assertEqual(
            ctx.exception.message,
            "--agent NAME needs BOX_LEAD_ADMIN=1 (default agent: cc-52daad76)",
        )

        admin_env = dict(env, BOX_LEAD_ADMIN="1")
        self.assertEqual(
            resolve_agent("other-agent", admin_env, 500, proc=str(self.proc_dir)),
            "other-agent",
        )

        with self.assertRaises(BoxError) as bad_ctx:
            resolve_agent("bad/name", admin_env, 500, proc=str(self.proc_dir))
        self.assertEqual(bad_ctx.exception.code, EX_USAGE)

    def test_real_proc_call(self) -> None:
        name = default_agent({}, os.getpid())
        self.assertTrue(len(name) > 0)
        self.assertTrue(valid_agent(name))


if __name__ == "__main__":
    unittest.main()
