"""Unit tests for boxq.config."""

from __future__ import annotations

import contextlib
import io
import os
from pathlib import Path
import stat
import tempfile
import time
import unittest

from boxq.clock import parse_iso
from boxq.config import (
    BoxConfig,
    QueueConfig,
    check_boxes,
    conf_dir,
    drain_message,
    drain_refusal,
    home_dir,
    host_names,
    load_boxes,
    load_queue_config,
    set_box_keys,
    state_dir,
)
from boxq.model import Target


class TestConfig(unittest.TestCase):
    """Tests for box config, queue config, checks, and atomic edits."""

    def setUp(self) -> None:
        self._old_tz = os.environ.get("TZ")
        os.environ["TZ"] = "America/Los_Angeles"
        time.tzset()
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()
        if self._old_tz is None:
            os.environ.pop("TZ", None)
        else:
            os.environ["TZ"] = self._old_tz
        time.tzset()

    def test_env_dirs(self) -> None:
        env = {"HOME": "/tmp/fakehome"}
        self.assertEqual(home_dir(env), Path("/tmp/fakehome"))
        self.assertEqual(conf_dir(env), Path("/tmp/fakehome/.config/box-locks"))
        self.assertEqual(state_dir(env), Path("/tmp/fakehome/.local/state/box-locks"))

        env2 = {
            "HOME": "/tmp/fakehome",
            "BOX_HOME": "/tmp/boxhome",
            "BOX_CONF_DIR": "/tmp/myconf",
            "BOX_STATE_DIR": "/tmp/mystate",
        }
        self.assertEqual(home_dir(env2), Path("/tmp/boxhome"))
        self.assertEqual(conf_dir(env2), Path("/tmp/myconf"))
        self.assertEqual(state_dir(env2), Path("/tmp/mystate"))

        env3 = {"HOME": "/tmp/fakehome", "BOX_HOME": "/tmp/boxhome"}
        self.assertEqual(conf_dir(env3), Path("/tmp/boxhome/.config/box-locks"))
        self.assertEqual(state_dir(env3), Path("/tmp/boxhome/.local/state/box-locks"))

    def test_legacy_files_load_with_defaults(self) -> None:
        (self.tmp_dir / "worker-01.conf").write_text(
            "# worker-01 (Linux worker, 192.0.2.11). Owner rules: see box-mode.\n"
            "ssh=worker-01\n"
            "slots=2\n"
            "mode=off\n",
            encoding="utf-8",
        )
        (self.tmp_dir / "macos-01.conf").write_text(
            "# macOS build host (192.0.2.20, macOS arm64). Owner rules: see box-mode.\n"
            "ssh=192.0.2.20\n"
            "slots=2\n"
            "mode=shared\n",
            encoding="utf-8",
        )

        boxes = load_boxes(self.tmp_dir)
        self.assertEqual(list(boxes.keys()), ["macos-01", "worker-01"])

        worker = boxes["worker-01"]
        self.assertEqual(worker.name, "worker-01")
        self.assertEqual(worker.ssh, "worker-01")
        self.assertEqual(worker.hosts, ["worker-01"])
        self.assertEqual(worker.cls, "worker-01")
        self.assertEqual(worker.tags, [])
        self.assertEqual(worker.slots, 2)
        self.assertEqual(worker.mode, "off")
        self.assertIsNone(worker.mode_until)
        self.assertEqual(worker.mode_note, "")
        self.assertEqual(worker.os, "linux")
        self.assertIsNone(worker.threads)
        self.assertEqual(worker.perf_epoch, "")
        self.assertEqual(worker.light_max, 3)
        self.assertEqual(worker.max_est("shared"), 43200)
        self.assertEqual(worker.max_est("exclusive"), 10800)
        self.assertEqual(worker.transport, "ssh")
        self.assertEqual(worker.copy_tool, "rsync")
        self.assertEqual(worker.problems, [])
        self.assertEqual(worker.extra, {})

        macos_box = boxes["macos-01"]
        self.assertEqual(macos_box.name, "macos-01")
        self.assertEqual(macos_box.ssh, "192.0.2.20")
        self.assertEqual(macos_box.hosts, ["192.0.2.20", "macos-01"])
        self.assertEqual(macos_box.cls, "macos-01")
        self.assertEqual(macos_box.tags, [])
        self.assertEqual(macos_box.slots, 2)
        self.assertEqual(macos_box.mode, "shared")
        self.assertEqual(macos_box.problems, [])
        self.assertEqual(check_boxes(boxes), [])

    def test_full_d23_example_and_comments(self) -> None:
        (self.tmp_dir / "worker-02.conf").write_text(
            "# worker-02 (Linux worker, 192.0.2.12).\n"
            "ssh=worker-02                     # ssh alias or address (required)\n"
            "hosts=worker-02 192.0.2.12      # all names and addresses\n"
            "class=worker                      # hardware class\n"
            "tags=cpu, fast             # free tags\n"
            "slots=2                         # shared slots\n"
            "mode=shared                     # shared | exclusive-only | hold | off\n"
            "mode_until=2026-12-14T13:00:00-08:00  # optional ISO time\n"
            "mode_note=ticket#42             # hash without space stays in value\n"
            "os=linux                        # linux | darwin\n"
            "threads=32                      # information for agents\n"
            "perf_epoch=2026-12-13b          # timing epoch\n"
            "light_max=4                     # concurrent light jobs\n"
            "max_est_shared=12h              # longest shared estimate\n"
            "max_est_exclusive=3h            # longest exclusive estimate\n"
            "transport=local                 # ssh | local\n"
            "copy_tool=scp                   # rsync | scp\n"
            "custom_note=keep#me\t# tab comment\n",
            encoding="utf-8",
        )

        boxes = load_boxes(self.tmp_dir)
        box = boxes["worker-02"]
        self.assertEqual(box.ssh, "worker-02")
        self.assertEqual(box.hosts, ["worker-02", "192.0.2.12"])
        self.assertEqual(box.cls, "worker")
        self.assertEqual(box.tags, ["cpu", "fast"])
        self.assertEqual(box.slots, 2)
        self.assertEqual(box.mode, "shared")
        self.assertEqual(box.mode_until, parse_iso("2026-12-14T13:00:00-08:00"))
        self.assertEqual(box.mode_note, "ticket#42")
        self.assertEqual(box.os, "linux")
        self.assertEqual(box.threads, 32)
        self.assertEqual(box.perf_epoch, "2026-12-13b")
        self.assertEqual(box.light_max, 4)
        self.assertEqual(box.max_est_shared, 43200)
        self.assertEqual(box.max_est_exclusive, 10800)
        self.assertEqual(box.transport, "local")
        self.assertEqual(box.copy_tool, "scp")
        self.assertEqual(box.extra, {"custom_note": "keep#me"})
        self.assertEqual(box.problems, [])
        self.assertEqual(check_boxes(boxes), [])

        with self.assertRaises(ValueError):
            box.max_est("light")

    def test_queue_conf_defaults_and_all_keys(self) -> None:
        defaults = load_queue_config(self.tmp_dir)
        self.assertEqual(defaults, QueueConfig())

        (self.tmp_dir / "queue.conf").write_text(
            "# Global queue settings\n"
            "grace_factor=0.30          # factor\n"
            "grace_min=5m\n"
            "freeze_window=20m\n"
            "overrun_step=0.15\n"
            "overrun_min=3m\n"
            "stop_margin=100s\n"
            "require_est=error\n"
            "default_est_shared=45m\n"
            "default_est_exclusive=90m\n"
            "max_slots_per_agent=3\n"
            "max_queued_per_agent=6\n"
            "max_exclusive_per_agent=2\n"
            "heartbeat_timeout=45s\n"
            "light_timeout=90s\n"
            "light_rate=30/5m\n"
            "copy_timeout=20m\n"
            "copy_max=4\n"
            "tombstone_keep=2h\n"
            "future_key=hello\n",
            encoding="utf-8",
        )

        # queue.conf must not load as a box.
        self.assertEqual(load_boxes(self.tmp_dir), {})

        cfg = load_queue_config(self.tmp_dir)
        self.assertAlmostEqual(cfg.grace_factor, 0.30)
        self.assertEqual(cfg.grace_min, 300)
        self.assertEqual(cfg.freeze_window, 1200)
        self.assertAlmostEqual(cfg.overrun_step, 0.15)
        self.assertEqual(cfg.overrun_min, 180)
        self.assertEqual(cfg.stop_margin, 100)
        self.assertEqual(cfg.require_est, "error")
        self.assertEqual(cfg.default_est_shared, 2700)
        self.assertEqual(cfg.default_est_exclusive, 5400)
        self.assertEqual(cfg.max_slots_per_agent, 3)
        self.assertEqual(cfg.max_queued_per_agent, 6)
        self.assertEqual(cfg.max_exclusive_per_agent, 2)
        self.assertEqual(cfg.heartbeat_timeout, 45)
        self.assertEqual(cfg.light_timeout, 90)
        self.assertEqual(cfg.light_rate_count, 30)
        self.assertEqual(cfg.light_rate_window, 300)
        self.assertEqual(cfg.copy_timeout, 1200)
        self.assertEqual(cfg.copy_max, 4)
        self.assertEqual(cfg.tombstone_keep, 7200)
        self.assertEqual(cfg.extra, {"future_key": "hello"})

    def test_hard_s(self) -> None:
        cfg = QueueConfig()
        self.assertEqual(cfg.hard_s(1800), 2400)
        self.assertEqual(cfg.hard_s(5100), 6375)
        self.assertEqual(cfg.hard_s(7200), 9000)
        self.assertEqual(cfg.hard_s(60), 660)

    def test_set_box_keys(self) -> None:
        path = self.tmp_dir / "worker-01.conf"
        path.write_text(
            "# Header comment\n"
            "\n"
            "ssh=worker-01 # keep ssh\n"
            "mode=shared # old comment\n"
            "# Middle comment\n"
            "slots=2\n"
            "mode_note=old note\n",
            encoding="utf-8",
        )
        os.chmod(path, 0o640)

        set_box_keys(
            self.tmp_dir,
            "worker-01",
            mode="hold",
            mode_note=None,
            mode_until="2026-12-14T14:00:00-08:00",
        )

        expected = (
            "# Header comment\n"
            "\n"
            "ssh=worker-01 # keep ssh\n"
            "mode=hold\n"
            "# Middle comment\n"
            "slots=2\n"
            "mode_until=2026-12-14T14:00:00-08:00\n"
        )
        self.assertEqual(path.read_text(encoding="utf-8"), expected)
        self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o640)
        self.assertEqual([p.name for p in self.tmp_dir.iterdir()], ["worker-01.conf"])

    def test_check_boxes(self) -> None:
        (self.tmp_dir / "a.conf").write_text(
            "ssh=a\nhosts=a shared-host\nmode=shared\n",
            encoding="utf-8",
        )
        (self.tmp_dir / "b.conf").write_text(
            "ssh=b-ssh\nhosts=b shared-host\nmode=shared\n",
            encoding="utf-8",
        )

        boxes = load_boxes(self.tmp_dir)
        names = host_names(boxes)
        self.assertEqual(names["shared-host"], ["a", "b"])
        self.assertEqual(names["b-ssh"], ["b"])

        issues = check_boxes(boxes)
        self.assertIn("host name 'shared-host' is in more than one box: a, b", issues)
        self.assertTrue(any("b-ssh" in item and "hosts" in item for item in issues))

    def test_bad_values_use_defaults_and_report_problems(self) -> None:
        (self.tmp_dir / "bad.conf").write_text(
            "slots=x\n"
            "mode=warp\n"
            "mode_until=not-a-date\n"
            "os=plan9\n"
            "threads=zero\n"
            "light_max=-1\n"
            "max_est_shared=bogus\n"
            "max_est_exclusive=0s\n"
            "transport=carrier-pigeon\n"
            "copy_tool=ftp\n"
            "class=two words\n",
            encoding="utf-8",
        )
        boxes = load_boxes(self.tmp_dir)
        box = boxes["bad"]
        self.assertEqual(box.ssh, "bad")
        self.assertEqual(box.hosts, ["bad"])
        self.assertEqual(box.cls, "bad")
        self.assertEqual(box.slots, 2)
        self.assertEqual(box.mode, "off")
        self.assertIsNone(box.mode_until)
        self.assertEqual(box.os, "linux")
        self.assertIsNone(box.threads)
        self.assertEqual(box.light_max, 3)
        self.assertEqual(box.max_est_shared, 43200)
        self.assertEqual(box.max_est_exclusive, 10800)
        self.assertEqual(box.transport, "ssh")
        self.assertEqual(box.copy_tool, "rsync")
        self.assertGreaterEqual(len(box.problems), 12)
        self.assertEqual(len(check_boxes(boxes)), len(box.problems))

        (self.tmp_dir / "queue.conf").write_text(
            "grace_factor=-1\n"
            "grace_min=nope\n"
            "require_est=maybe\n"
            "max_slots_per_agent=0\n"
            "light_rate=bad\n",
            encoding="utf-8",
        )
        stderr_buf = io.StringIO()
        with contextlib.redirect_stderr(stderr_buf):
            qcfg = load_queue_config(self.tmp_dir)
        self.assertEqual(qcfg, QueueConfig())
        warnings = stderr_buf.getvalue()
        self.assertIn("grace_factor", warnings)
        self.assertIn("grace_min", warnings)
        self.assertIn("require_est", warnings)
        self.assertIn("max_slots_per_agent", warnings)
        self.assertIn("light_rate", warnings)

    def test_mode_drain_loads_without_problem(self) -> None:
        (self.tmp_dir / "worker-02.conf").write_text(
            "ssh=worker-02\n"
            "slots=2\n"
            "mode=drain\n"
            "mode_note=BIOS update\n",
            encoding="utf-8",
        )
        boxes = load_boxes(self.tmp_dir)
        box = boxes["worker-02"]
        self.assertEqual(box.mode, "drain")
        self.assertEqual(box.mode_note, "BIOS update")
        self.assertEqual(box.problems, [])
        self.assertEqual(check_boxes(boxes), [])

    def test_drain_refusal_and_message(self) -> None:
        b1 = BoxConfig(
            name="worker-01",
            ssh="worker-01",
            hosts=["worker-01"],
            cls="worker",
            tags=[],
            mode="drain",
            mode_note="fans",
        )
        b2_note = BoxConfig(
            name="worker-02",
            ssh="worker-02",
            hosts=["worker-02"],
            cls="worker",
            tags=[],
            mode="drain",
            mode_note="BIOS update",
        )
        b2_plain = BoxConfig(
            name="worker-02",
            ssh="worker-02",
            hosts=["worker-02"],
            cls="worker",
            tags=[],
            mode="drain",
            mode_note="",
        )
        b1_shared = BoxConfig(
            name="worker-01",
            ssh="worker-01",
            hosts=["worker-01"],
            cls="worker",
            tags=[],
            mode="shared",
        )

        # Check the three exact drain_message forms.
        self.assertEqual(
            drain_message(["worker-02"], {"worker-02": b2_note}),
            "worker-02 is draining for maintenance (BIOS update); "
            "it takes no new jobs; use a different box",
        )
        self.assertEqual(
            drain_message(["worker-02"], {"worker-02": b2_plain}),
            "worker-02 is draining for maintenance; "
            "it takes no new jobs; use a different box",
        )
        self.assertEqual(
            drain_message(
                ["worker-01", "worker-02"], {"worker-01": b1, "worker-02": b2_plain}
            ),
            "worker-01 (fans), worker-02 are draining for maintenance; "
            "they take no new jobs; use a different box",
        )

        # Class target with one drain box and one shared box gives None.
        mixed = {"worker-01": b1_shared, "worker-02": b2_note}
        self.assertIsNone(drain_refusal(Target(cls="worker"), mixed))

        # Class target where all boxes drain gives the multi-box message.
        all_drain = {"worker-01": b1, "worker-02": b2_plain}
        self.assertEqual(
            drain_refusal(Target(cls="worker"), all_drain),
            "worker-01 (fans), worker-02 are draining for maintenance; "
            "they take no new jobs; use a different box",
        )

        # Target that matches no box gives None.
        self.assertIsNone(drain_refusal(Target(tags=["missing"]), all_drain))

        # Pinned target on a drain box gives the one-box message.
        self.assertEqual(
            drain_refusal(Target(boxes=["worker-02"]), mixed),
            "worker-02 is draining for maintenance (BIOS update); "
            "it takes no new jobs; use a different box",
        )


if __name__ == "__main__":
    unittest.main()
