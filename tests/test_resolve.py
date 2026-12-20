"""Unit tests for target and box name resolution in boxq.config."""

from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from boxq.config import (
    BoxConfig,
    candidates,
    load_boxes,
    resolve_box,
    resolve_target,
)
from boxq.errors import BoxError, EX_USAGE
from boxq.model import Target


class TestResolve(unittest.TestCase):
    """Tests for resolve_box, resolve_target, and candidates."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _write_standard_boxes(self, worker_alias: bool = False) -> dict[str, BoxConfig]:
        worker_01_hosts = (
            "worker-01 worker 192.0.2.11" if worker_alias else "worker-01 192.0.2.11"
        )
        (self.tmp_dir / "worker-01.conf").write_text(
            f"ssh=worker-01\nhosts={worker_01_hosts}\nclass=worker\ntags=gpu\nmode=shared\n",
            encoding="utf-8",
        )
        (self.tmp_dir / "worker-02.conf").write_text(
            "ssh=worker-02\nhosts=worker-02 192.0.2.12\nclass=worker\ntags=cpu\nmode=off\n",
            encoding="utf-8",
        )
        (self.tmp_dir / "macos-01.conf").write_text(
            "ssh=macos-01\nhosts=macos-01 macos-box 192.0.2.20\nclass=macos\nmode=shared\n",
            encoding="utf-8",
        )
        return load_boxes(self.tmp_dir)

    def test_box_name_and_host_aliases(self) -> None:
        boxes = self._write_standard_boxes()
        self.assertEqual(resolve_box("worker-01", boxes), "worker-01")
        self.assertEqual(resolve_box("192.0.2.11", boxes), "worker-01")
        self.assertEqual(resolve_box("macos-box", boxes), "macos-01")

        target = resolve_target("192.0.2.11", None, [], boxes)
        self.assertEqual(target, Target(boxes=["worker-01"], cls=None, tags=[]))
        self.assertTrue(target.pinned())
        self.assertEqual(candidates(target, boxes), ["worker-01"])

    def test_class_and_tags(self) -> None:
        boxes = self._write_standard_boxes()

        t_cls = resolve_target("@worker", None, [], boxes)
        self.assertEqual(t_cls, Target(boxes=None, cls="worker", tags=[]))
        # Mode is not checked by candidates, so worker-02 (mode=off) matches.
        self.assertEqual(candidates(t_cls, boxes), ["worker-01", "worker-02"])

        t_cls_tag = resolve_target("@worker", None, ["gpu", "gpu"], boxes)
        self.assertEqual(t_cls_tag, Target(boxes=None, cls="worker", tags=["gpu"]))
        self.assertEqual(candidates(t_cls_tag, boxes), ["worker-01"])

        t_tag = resolve_target(None, None, ["cpu"], boxes)
        self.assertEqual(t_tag, Target(boxes=None, cls=None, tags=["cpu"]))
        self.assertEqual(candidates(t_tag, boxes), ["worker-02"])

    def test_any_list_order_and_dedup(self) -> None:
        boxes = self._write_standard_boxes()
        target = resolve_target(None, ["worker-01", "macos-box", "192.0.2.11"], [], boxes)
        self.assertEqual(target, Target(boxes=["worker-01", "macos-01"], cls=None, tags=[]))
        self.assertEqual(candidates(target, boxes), ["macos-01", "worker-01"])

    def test_positional_and_any_refused(self) -> None:
        boxes = self._write_standard_boxes()
        with self.assertRaises(BoxError) as ctx:
            resolve_target("worker-01", ["macos-01"], [], boxes)
        self.assertEqual(ctx.exception.code, EX_USAGE)

    def test_no_target_refused(self) -> None:
        boxes = self._write_standard_boxes()
        with self.assertRaises(BoxError) as ctx:
            resolve_target(None, None, [], boxes)
        self.assertEqual(ctx.exception.code, EX_USAGE)
        self.assertEqual(
            ctx.exception.message,
            "no target: give a box, @class, --any, or --tag",
        )

    def test_unknown_box_and_unknown_class(self) -> None:
        boxes = self._write_standard_boxes()

        with self.assertRaises(BoxError) as ctx:
            resolve_box("nope", boxes)
        self.assertEqual(ctx.exception.code, EX_USAGE)
        self.assertEqual(
            ctx.exception.message,
            "unknown box 'nope' (known: macos-01, worker-01, worker-02)",
        )

        with self.assertRaises(BoxError) as ctx:
            resolve_target("@gpu", None, [], boxes)
        self.assertEqual(ctx.exception.code, EX_USAGE)
        self.assertEqual(
            ctx.exception.message,
            "unknown class 'gpu' (known: macos, worker)",
        )

    def test_worker_class_ambiguity_and_host_alias(self) -> None:
        boxes = self._write_standard_boxes(worker_alias=False)
        with self.assertRaises(BoxError) as ctx:
            resolve_box("worker", boxes)
        self.assertEqual(ctx.exception.code, EX_USAGE)
        self.assertEqual(
            ctx.exception.message,
            "'worker' is not a box; use @worker for any box of class worker, or worker-01 or worker-02",
        )

        # When worker-01.conf has worker in hosts, worker resolves to worker-01.
        boxes_alias = self._write_standard_boxes(worker_alias=True)
        self.assertEqual(resolve_box("worker", boxes_alias), "worker-01")

    def test_single_box_class_message(self) -> None:
        (self.tmp_dir / "worker-01.conf").write_text(
            "ssh=worker-01\nhosts=worker-01 192.0.2.11\nclass=worker\nmode=shared\n",
            encoding="utf-8",
        )
        boxes = load_boxes(self.tmp_dir)
        with self.assertRaises(BoxError) as ctx:
            resolve_box("worker", boxes)
        self.assertEqual(ctx.exception.code, EX_USAGE)
        self.assertEqual(
            ctx.exception.message,
            "'worker' is not a box; use @worker for any box of class worker, or worker-01",
        )

    def test_duplicate_host_in_two_boxes(self) -> None:
        (self.tmp_dir / "a.conf").write_text(
            "ssh=a\nhosts=a dup\nmode=shared\n",
            encoding="utf-8",
        )
        (self.tmp_dir / "b.conf").write_text(
            "ssh=b\nhosts=b dup\nmode=shared\n",
            encoding="utf-8",
        )
        boxes = load_boxes(self.tmp_dir)
        with self.assertRaises(BoxError) as ctx:
            resolve_box("dup", boxes)
        self.assertEqual(ctx.exception.code, EX_USAGE)
        self.assertEqual(ctx.exception.message, "'dup' names more than one box: a, b")

    def test_unmatched_tag(self) -> None:
        boxes = self._write_standard_boxes()
        with self.assertRaises(BoxError) as ctx:
            resolve_target(None, None, ["no-such-tag"], boxes)
        self.assertEqual(ctx.exception.code, EX_USAGE)
        self.assertEqual(ctx.exception.message, "no box matches +no-such-tag")

        with self.assertRaises(BoxError) as ctx2:
            resolve_target("@worker", None, ["gpu", "cpu"], boxes)
        self.assertEqual(ctx2.exception.code, EX_USAGE)
        self.assertEqual(
            ctx2.exception.message,
            "no box matches @worker +cpu +gpu",
        )


if __name__ == "__main__":
    unittest.main()
