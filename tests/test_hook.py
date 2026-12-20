"""Unittest wrapper for tests/test_hook.sh."""

from __future__ import annotations

from pathlib import Path
import subprocess
import unittest

_TEST_SCRIPT = Path(__file__).resolve().with_name("test_hook.sh")


class HookTest(unittest.TestCase):
    """Run the box-guard hook shell test suite."""

    def test_hook_script(self) -> None:
        """Run test_hook.sh and check that its exit code is 0."""
        result = subprocess.run(
            ["bash", str(_TEST_SCRIPT)],
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )
        self.assertEqual(
            result.returncode,
            0,
            f"test_hook.sh failed (rc={result.returncode}):\n"
            f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}",
        )


if __name__ == "__main__":
    unittest.main()
