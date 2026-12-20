"""Unit tests for boxq.history."""

from __future__ import annotations

from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from boxq.history import History


class TestHistory(unittest.TestCase):
    """Tests for History append, entries, max_seq, ratio, and concurrency."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.state_dir = Path(self._tmp.name) / "state"

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_append_and_entries(self) -> None:
        hist = History(self.state_dir)
        self.assertTrue(self.state_dir.is_dir())
        self.assertEqual(hist.entries(), [])
        self.assertEqual(hist.max_seq(), 0)

        e1 = {"id": "q1", "seq": 1, "label": "build", "est_s": 600, "real_s": 500}
        e2 = {"id": "q2", "seq": 2, "label": "sim", "est_s": 1200, "real_s": 1500}
        hist.append(e1)
        hist.append(e2)

        self.assertEqual(hist.entries(), [e1, e2])
        self.assertEqual(hist.max_seq(), 2)

    def test_max_seq_and_half_line_skipped(self) -> None:
        hist = History(self.state_dir)
        hist.append({"id": "q10", "seq": 10})
        hist.append({"id": "q4", "seq": 4})
        hist.append({"id": "qbad", "seq": True})
        hist.append({"id": "qstr", "seq": "999"})

        with open(hist.path, "a", encoding="utf-8") as fh:
            fh.write("[1, 2, 3]\n")
            fh.write('{"id": "q99", "seq": 99')  # half line at the end

        entries = hist.entries()
        self.assertEqual(len(entries), 4)
        self.assertEqual(hist.max_seq(), 10)

    def test_ratio(self) -> None:
        hist = History(self.state_dir)

        # Two entries are not enough.
        hist.append({"label": "quiet", "est_s": 100, "real_s": 120})
        hist.append({"label": "quiet", "est_s": 100, "real_s": 140})
        self.assertIsNone(hist.ratio("quiet"))

        # Other labels and invalid est_s / real_s do not count.
        hist.append({"label": "other", "est_s": 100, "real_s": 500})
        hist.append({"label": "quiet", "est_s": 0, "real_s": 50})
        hist.append({"label": "quiet", "est_s": -10, "real_s": 50})
        hist.append({"label": "quiet", "est_s": 100, "real_s": None})
        self.assertIsNone(hist.ratio("quiet"))

        # Third valid entry gives median of [1.2, 1.4, 2.0] = 1.4.
        hist.append({"label": "quiet", "est_s": 100, "real_s": 200})
        self.assertAlmostEqual(hist.ratio("quiet"), 1.4)

        # Add four more valid entries (total 7 valid: 1.2, 1.4, 2.0, 0.5, 0.8, 1.0, 1.6).
        # Last 5 are [2.0, 0.5, 0.8, 1.0, 1.6], whose median is 1.0.
        hist.append({"label": "quiet", "est_s": 100, "real_s": 50})
        hist.append({"label": "quiet", "est_s": 100, "real_s": 80})
        hist.append({"label": "other", "est_s": 100, "real_s": 900})
        hist.append({"label": "quiet", "est_s": 100, "real_s": 100})
        hist.append({"label": "quiet", "est_s": 100, "real_s": 160})
        self.assertAlmostEqual(hist.ratio("quiet"), 1.0)
        self.assertAlmostEqual(hist.ratio("quiet", n=3), 1.0)

    def test_concurrent_appends(self) -> None:
        hist = History(self.state_dir)
        repo_root = Path(__file__).resolve().parent.parent
        worker_code = (
            "from pathlib import Path\n"
            "import sys\n"
            "from boxq.history import History\n"
            "h = History(Path(sys.argv[1]))\n"
            "wid = int(sys.argv[2])\n"
            "for i in range(200):\n"
            "    h.append({'worker': wid, 'idx': i, 'seq': wid * 1000 + i})\n"
        )

        procs: list[subprocess.Popen[str]] = []
        try:
            for wid in range(4):
                proc = subprocess.Popen(
                    [sys.executable, "-c", worker_code, str(self.state_dir), str(wid)],
                    cwd=str(repo_root),
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                )
                procs.append(proc)

            for proc in procs:
                stdout, stderr = proc.communicate(timeout=60)
                self.assertEqual(proc.returncode, 0, msg=f"{stdout}\n{stderr}")
        finally:
            for proc in procs:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait(timeout=5)

        raw_lines = hist.path.read_text(encoding="utf-8").splitlines()
        self.assertEqual(len(raw_lines), 800)

        parsed = hist.entries()
        self.assertEqual(len(parsed), 800)
        pairs = {(item["worker"], item["idx"]) for item in parsed}
        self.assertEqual(len(pairs), 800)
        self.assertEqual(hist.max_seq(), 3199)


if __name__ == "__main__":
    unittest.main()
