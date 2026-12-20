"""Tests for local host box features: per-box quotas, cgroup commands, and cwd."""

from __future__ import annotations

import os
from pathlib import Path
import tempfile
import unittest

from boxq import cli, config, light, liveness, remote, runner, schedule
from boxq.clock import Clock
from boxq.errors import BoxError, EX_REFUSED
from boxq.model import Request, RunningJob, Target
from boxq.store import QueueStore


class TestLocalBoxConfigAndCgroupCommands(unittest.TestCase):
    """Tests for local box config fields, CPU math, and systemd-run command lines."""

    def test_local_box_config_parses_and_checks_cleanly(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cdir = Path(tmp)
            (cdir / "workstation.conf").write_text(
                "ssh=workstation\n"
                "hosts=workstation localhost 127.0.0.1\n"
                "class=workstation\n"
                "transport=ssh\n"
                "mode=shared\n"
                "slots=4\n"
                "threads=32\n"
                "light_max=16\n"
                "light_rate=120/10m\n"
                "preserve_cwd=true\n"
                "cgroup_slice=box-local.slice\n"
                "slot_cpus=0-3,24-27;4-7,28-31;8-11,32-35;12-15,36-39\n"
                "slot_cpu_quota=800%\n"
                "light_cpu_quota=800%\n",
                encoding="utf-8",
            )
            (cdir / "queue.conf").write_text(
                "local_guard=enforce\n"
                "local_box=workstation\n"
                "owner_commands=box-admin\n"
                "local_guard_exempt=orchestrator-tasks\n"
                "local_guard_eval_exempt=orchestrator-pick\n",
                encoding="utf-8",
            )

            boxes = config.load_boxes(cdir)
            qconf = config.load_queue_config(cdir)
            self.assertEqual(config.check_boxes(boxes), [])
            self.assertEqual(qconf.local_guard, "enforce")
            self.assertEqual(qconf.local_box, "workstation")
            self.assertEqual(qconf.owner_commands, ["box-admin"])
            self.assertEqual(qconf.local_guard_exempt, ["orchestrator-tasks"])
            self.assertEqual(qconf.local_guard_eval_exempt, ["orchestrator-pick"])

            host = boxes["workstation"]
            self.assertEqual(host.effective_light_rate(qconf), (120, 600))
            self.assertTrue(host.preserve_cwd)
            self.assertEqual(host.cgroup_slice, "box-local.slice")
            self.assertEqual(len(host.slot_cpus), 4)
            self.assertEqual(host.slot_cpu_quota, "800%")
            self.assertEqual(host.light_cpu_quota, "800%")

    def test_slot_cpus_short_list_fails_check(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cdir = Path(tmp)
            (cdir / "workstation.conf").write_text(
                "ssh=workstation\n"
                "hosts=workstation\n"
                "slots=4\n"
                "slot_cpus=0-3;4-7\n",
                encoding="utf-8",
            )
            boxes = config.load_boxes(cdir)
            issues = config.check_boxes(boxes)
            self.assertTrue(any("slot_cpus has 2 entries for 4 slots" in x for x in issues))

    def test_local_transport_without_ssh_has_no_problem(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cdir = Path(tmp)
            (cdir / "localbox.conf").write_text(
                "transport=local\nmode=shared\nslots=2\n",
                encoding="utf-8",
            )
            boxes = config.load_boxes(cdir)
            self.assertEqual(config.check_boxes(boxes), [])

    def test_slot_resources_and_systemd_run_command(self) -> None:
        box = config.BoxConfig(
            name="workstation",
            ssh="workstation",
            hosts=["workstation"],
            cls="workstation",
            tags=[],
            slots=4,
            mode="shared",
            transport="ssh",
            preserve_cwd=True,
            cgroup_slice="box-local.slice",
            slot_cpus=["0-3,24-27", "4-7,28-31", "8-11,32-35", "12-15,36-39"],
            slot_cpu_quota="800%",
            light_cpu_quota="800%",
        )

        # Shared slot 2: 4 cores / 8 threads, 800% quota.
        cpus_s, quota_s, threads_s = remote.slot_resources(box, [2], light=False)
        self.assertEqual(cpus_s, "4-7,28-31")
        self.assertEqual(quota_s, "800%")
        self.assertEqual(threads_s, 8)

        # Exclusive slots 1..4: 16 cores / 32 threads, 3200% quota.
        cpus_x, quota_x, threads_x = remote.slot_resources(box, [1, 2, 3, 4], light=False)
        self.assertEqual(cpus_x, "0-15,24-39")
        self.assertEqual(quota_x, "3200%")
        self.assertEqual(threads_x, 32)

        # Light job: full 16-core pool, 800% quota.
        cpus_l, quota_l, threads_l = remote.slot_resources(box, None, light=True)
        self.assertEqual(cpus_l, "0-15,24-39")
        self.assertEqual(quota_l, "800%")
        self.assertEqual(threads_l, 8)

        # Generated SSH command uses systemd-run, slice, quota, taskset, and cwd.
        env = remote.job_env(
            "workstation", "q1", 60, 660, slots=[2], cpus=cpus_s, threads=threads_s
        )
        argv = remote.remote_command(
            box,
            "pwd",
            env,
            660,
            cwd="/home/alice/work dir",
            cpus=cpus_s,
            cpu_quota=quota_s,
        )
        self.assertEqual(argv[0], "ssh")
        remote_cmd = argv[-1]
        self.assertIn("--slice=box-local.slice", remote_cmd)
        self.assertIn("CPUQuota=800%", remote_cmd)
        self.assertIn("taskset -c 4-7,28-31", remote_cmd)
        self.assertIn("cd --", remote_cmd)
        self.assertIn("BOX_THREADS=8", remote_cmd)
        self.assertIn("BOX_SLOTS=2", remote_cmd)


class TestPerBoxQuotasAndLightRate(unittest.TestCase):
    """Tests for per-box light_rate and per-box agent quotas."""

    def test_light_rate_is_per_box_and_supports_box_override(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            sdir = Path(tmp)
            qconf = config.QueueConfig(light_rate_count=2, light_rate_window=600)
            macos = config.BoxConfig(
                name="macos-01", ssh="macos-01", hosts=["macos-01"], cls="macos", tags=[]
            )
            host = config.BoxConfig(
                name="workstation",
                ssh="workstation",
                hosts=["workstation"],
                cls="workstation",
                tags=[],
                light_rate_count=4,
                light_rate_window=600,
            )
            now = 1_800_000_000.0

            # Agent uses its 2 macos-01 light calls; 3rd on macos-01 refuses.
            light.rate_check(sdir, "agent-a", now, qconf, box=macos)
            light.rate_check(sdir, "agent-a", now + 1, qconf, box=macos)
            with self.assertRaises(BoxError) as ctx:
                light.rate_check(sdir, "agent-a", now + 2, qconf, box=macos)
            self.assertEqual(ctx.exception.code, EX_REFUSED)

            # Same agent still has all 4 workstation light calls available.
            for idx in range(4):
                light.rate_check(sdir, "agent-a", now + idx, qconf, box=host)
            with self.assertRaises(BoxError) as ctx2:
                light.rate_check(sdir, "agent-a", now + 10, qconf, box=host)
            self.assertEqual(ctx2.exception.code, EX_REFUSED)
            self.assertIn("light_rate=4/10m", ctx2.exception.message)

    def test_per_box_shared_slot_limit_does_not_block_other_box(self) -> None:
        qconf = config.QueueConfig(max_slots_per_agent=2)
        boxes = {
            "worker-01": config.BoxConfig(
                name="worker-01",
                ssh="worker-01",
                hosts=["worker-01"],
                cls="worker",
                tags=[],
                slots=2,
                mode="shared",
            ),
            "workstation": config.BoxConfig(
                name="workstation",
                ssh="workstation",
                hosts=["workstation"],
                cls="workstation",
                tags=[],
                slots=4,
                mode="shared",
            ),
        }
        now = 1_800_000_000.0
        running = [
            RunningJob("q1", "A", "shared", "", "worker-01", 1, now - 600, 1800, 2400),
            RunningJob("q2", "A", "shared", "", "worker-01", 1, now - 300, 1800, 2400),
        ]
        req_worker = Request(
            id="q3", seq=3, agent="A", label="", kind="shared", slots=1,
            est_s=600, hard_s=1200, target=Target(boxes=["worker-01"]),
            prefer=None, allow_io=False, limit_free=False, settle_s=0,
            pid=100, pid_start=1, cwd="/tmp", cmd="true", submitted=now,
            wait_until=None, heartbeat=now, priority=0, round=0,
            frozen=False, sub=0, reserved_box=None, state="waiting",
            box=None, started=None,
        )
        req_host = Request(
            id="q4", seq=4, agent="A", label="", kind="shared", slots=1,
            est_s=600, hard_s=1200, target=Target(boxes=["workstation"]),
            prefer=None, allow_io=False, limit_free=False, settle_s=0,
            pid=101, pid_start=1, cwd="/tmp", cmd="true", submitted=now,
            wait_until=None, heartbeat=now, priority=0, round=0,
            frozen=False, sub=0, reserved_box=None, state="waiting",
            box=None, started=None,
        )
        res = schedule.full_plan(now, boxes, running, [req_worker, req_host], qconf)
        self.assertIsNone(res.entries["q3"].box)
        self.assertIn("agent limit", res.entries["q3"].reason or "")
        self.assertEqual(res.entries["q4"].box, "workstation")
        self.assertTrue(schedule.starts_now(res, "q4", now))

    def test_per_box_exclusive_and_queued_limits_in_submit(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            sdir = Path(tmp)
            store = QueueStore(sdir)
            qconf = config.QueueConfig(max_queued_per_agent=2, max_exclusive_per_agent=1)
            boxes = {
                "worker-01": config.BoxConfig(
                    name="worker-01",
                    ssh="worker-01",
                    hosts=["worker-01"],
                    cls="worker",
                    tags=[],
                    slots=2,
                    mode="shared",
                    transport="local",
                ),
                "workstation": config.BoxConfig(
                    name="workstation",
                    ssh="workstation",
                    hosts=["workstation"],
                    cls="workstation",
                    tags=[],
                    slots=4,
                    mode="shared",
                    transport="local",
                ),
            }
            clock = Clock(scale=1.0)

            my_pid = os.getpid()
            my_start = liveness.pid_start(my_pid) or 0

            def do_submit(argv: list[str]) -> Request:
                args = cli.parse_run_args(argv)
                val = runner.validate(args, boxes, qconf)
                return runner.submit(
                    store=store, boxes=boxes, qconf=qconf, v=val, args=args,
                    agent="agent-A", clock=clock, pid=my_pid, pid_start=my_start,
                    cwd="/tmp", state_dir=sdir,
                )

            do_submit(["worker-01", "--exclusive", "--est", "10m", "--", "true"])
            # Second exclusive on worker-01 refuses.
            with self.assertRaises(BoxError) as ctx:
                do_submit(["worker-01", "--exclusive", "--est", "10m", "--", "true"])
            self.assertEqual(ctx.exception.code, EX_REFUSED)
            self.assertIn("max_exclusive_per_agent=1", ctx.exception.message)

            # Exclusive on workstation succeeds because quotas are per box.
            host_req = do_submit(["workstation", "--exclusive", "--est", "10m", "--", "true"])
            self.assertEqual(host_req.target.boxes, ["workstation"])

    def test_cli_cwd_and_quiet_flags(self) -> None:
        args = cli.parse_run_args(["workstation", "-C", "/tmp/work", "-q", "--est", "2m", "--", "pwd"])
        self.assertEqual(args.cwd, "/tmp/work")
        self.assertTrue(args.quiet)


if __name__ == "__main__":
    unittest.main()
