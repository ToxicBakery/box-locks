"""Unit tests for boxq.clock."""

from __future__ import annotations

import os
import time
import unittest
from unittest import mock

from boxq.clock import Clock, FakeClock, hhmm, hhmmss, iso, parse_iso


class TestClock(unittest.TestCase):
    """Tests for Clock, FakeClock, and time format helpers."""

    def setUp(self) -> None:
        self._old_tz = os.environ.get("TZ")
        os.environ["TZ"] = "America/Los_Angeles"
        time.tzset()

    def tearDown(self) -> None:
        if self._old_tz is None:
            os.environ.pop("TZ", None)
        else:
            os.environ["TZ"] = self._old_tz
        time.tzset()

    def test_default_clock(self) -> None:
        clock = Clock()
        self.assertEqual(clock.scale, 1.0)
        before = time.time()
        now = clock.now()
        after = time.time()
        self.assertGreaterEqual(now, before)
        self.assertLessEqual(now, after)
        self.assertEqual(clock.real(12.5), 12.5)

    def test_scaled_clock_rate(self) -> None:
        epoch = time.time() - 1.0
        clock = Clock(scale=600.0, epoch=epoch)
        self.assertEqual(clock.scale, 600.0)
        self.assertAlmostEqual(clock.real(600.0), 1.0)

        t0_real = time.monotonic()
        t0_queue = clock.now()
        time.sleep(0.05)
        t1_queue = clock.now()
        t1_real = time.monotonic()

        ratio = (t1_queue - t0_queue) / (t1_real - t0_real)
        self.assertGreater(ratio, 400.0)
        self.assertLess(ratio, 800.0)

    def test_scaled_sleep(self) -> None:
        clock = Clock(scale=600.0, epoch=time.time())
        t0 = time.monotonic()
        clock.sleep(60.0)
        elapsed = time.monotonic() - t0
        self.assertGreaterEqual(elapsed, 0.07)
        self.assertLess(elapsed, 0.5)

        t1 = time.monotonic()
        clock.sleep(0.0)
        clock.sleep(-10.0)
        self.assertLess(time.monotonic() - t1, 0.05)

    def test_value_errors(self) -> None:
        with self.assertRaises(ValueError):
            Clock(scale=0.0, epoch=1000.0)
        with self.assertRaises(ValueError):
            Clock(scale=-2.0, epoch=1000.0)
        with self.assertRaises(ValueError):
            Clock(scale=float("nan"), epoch=1000.0)
        with self.assertRaises(ValueError):
            Clock(scale=float("inf"), epoch=1000.0)
        with self.assertRaises(ValueError):
            Clock(scale=600.0)
        with self.assertRaises(ValueError):
            Clock(scale=1.0, epoch=float("inf"))

    def test_from_env(self) -> None:
        default_clock = Clock.from_env({})
        self.assertEqual(default_clock.scale, 1.0)

        scaled = Clock.from_env(
            {"BOX_CLOCK_SCALE": "600", "BOX_CLOCK_EPOCH": "1800000000"}
        )
        self.assertEqual(scaled.scale, 600.0)

        with mock.patch.dict(
            os.environ,
            {"BOX_CLOCK_SCALE": "10", "BOX_CLOCK_EPOCH": "1800000000"},
            clear=False,
        ):
            from_os = Clock.from_env()
            self.assertEqual(from_os.scale, 10.0)

        bad_envs = [
            {"BOX_CLOCK_SCALE": "abc"},
            {"BOX_CLOCK_SCALE": "0", "BOX_CLOCK_EPOCH": "1000"},
            {"BOX_CLOCK_SCALE": "-5", "BOX_CLOCK_EPOCH": "1000"},
            {"BOX_CLOCK_SCALE": "600"},
            {"BOX_CLOCK_SCALE": "1", "BOX_CLOCK_EPOCH": "nope"},
        ]
        for env in bad_envs:
            with self.subTest(env=env):
                with self.assertRaises(ValueError):
                    Clock.from_env(env)

    def test_fake_clock(self) -> None:
        clock = FakeClock(start=1_800_000_000.0, scale=600.0)
        self.assertEqual(clock.scale, 600.0)
        self.assertEqual(clock.now(), 1_800_000_000.0)
        self.assertAlmostEqual(clock.real(600.0), 1.0)

        time.sleep(0.02)
        self.assertEqual(clock.now(), 1_800_000_000.0)

        clock.advance(45.0)
        self.assertEqual(clock.now(), 1_800_000_045.0)

        t0 = time.monotonic()
        clock.sleep(120.0)
        self.assertLess(time.monotonic() - t0, 0.05)
        self.assertEqual(clock.now(), 1_800_000_165.0)

        clock.sleep(0.0)
        clock.sleep(-5.0)
        self.assertEqual(clock.now(), 1_800_000_165.0)

    def test_iso_round_trip(self) -> None:
        # 2026-12-14T10:00:05-08:00 in America/Los_Angeles (PST).
        ts = parse_iso("2026-12-14T10:00:05-08:00")
        self.assertEqual(iso(ts), "2026-12-14T10:00:05-08:00")
        self.assertEqual(parse_iso(iso(ts)), ts)
        self.assertEqual(parse_iso("2026-12-14T10:00:05"), ts)

        # Summer daylight time in America/Los_Angeles (PDT, -07:00).
        ts_summer = parse_iso("2026-07-04T15:30:45-07:00")
        self.assertEqual(iso(ts_summer), "2026-07-04T15:30:45-07:00")
        self.assertEqual(parse_iso("2026-07-04T15:30:45"), ts_summer)

    def test_hhmm_and_hhmmss(self) -> None:
        ts = parse_iso("2026-12-14T11:06:35-08:00")
        self.assertEqual(hhmm(ts), "11:06")
        self.assertEqual(hhmmss(ts), "11:06:35")

        ts2 = parse_iso("2026-12-14T10:40:00-08:00")
        self.assertEqual(hhmm(ts2), "10:40")
        self.assertEqual(hhmmss(ts2), "10:40:00")


if __name__ == "__main__":
    unittest.main()
