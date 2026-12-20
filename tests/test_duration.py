"""Unit tests for boxq.duration."""

from __future__ import annotations

import unittest

from boxq.duration import format_duration, parse_duration


class TestParseDuration(unittest.TestCase):
    """Tests for parse_duration."""

    def test_valid_components(self) -> None:
        cases = [
            ("1h30m", "s", 5400),
            ("85m", "s", 5100),
            ("90s", "m", 90),
            ("2h", "m", 7200),
            ("1d2h", "s", 93600),
            ("1.5h", "s", 5400),
            (" 30M ", "s", 1800),
            ("1D2H3M4S", "s", 93784),
            ("0", "s", 0),
            ("0", "m", 0),
            ("0s", "m", 0),
        ]
        for text, bare_unit, expected in cases:
            with self.subTest(text=text, bare_unit=bare_unit):
                self.assertEqual(parse_duration(text, bare_unit), expected)

    def test_bare_numbers(self) -> None:
        self.assertEqual(parse_duration("30", "s"), 30)
        self.assertEqual(parse_duration("30", "m"), 1800)
        self.assertEqual(parse_duration(" 1.5 ", "m"), 90)
        self.assertEqual(parse_duration("2.5", "s"), 3)
        self.assertEqual(parse_duration("0.5", "s"), 1)
        self.assertEqual(parse_duration("0.4", "s"), 0)

    def test_round_half_up(self) -> None:
        self.assertEqual(parse_duration("0.5s", "s"), 1)
        self.assertEqual(parse_duration("1.5s", "s"), 2)
        self.assertEqual(parse_duration("2.5s", "s"), 3)
        self.assertEqual(parse_duration("0.025m", "s"), 2)

    def test_inf(self) -> None:
        self.assertIsNone(parse_duration("inf", "s", allow_inf=True))
        self.assertIsNone(parse_duration(" INF ", "m", allow_inf=True))
        with self.assertRaises(ValueError):
            parse_duration("inf", "s", allow_inf=False)
        with self.assertRaises(ValueError):
            parse_duration("inf", "s")

    def test_bad_bare_unit(self) -> None:
        for unit in ("", "h", "d", "ms"):
            with self.subTest(unit=unit):
                with self.assertRaises(ValueError):
                    parse_duration("30", unit)

    def test_bad_text(self) -> None:
        bad_cases = [
            "",
            "   ",
            "-5m",
            "-1",
            "5x",
            "5m5m",
            "5m1h",
            "1h5m1h",
            "abc",
            "1h 30m",
            "1h30",
            "1.2.3h",
            ".5h",
            "5.h",
        ]
        for text in bad_cases:
            with self.subTest(text=text):
                with self.assertRaises(ValueError):
                    parse_duration(text, "s")


class TestFormatDuration(unittest.TestCase):
    """Tests for format_duration."""

    def test_examples(self) -> None:
        cases = [
            (0, "0s"),
            (45, "45s"),
            (59, "59s"),
            (60, "1m"),
            (600, "10m"),
            (3600, "1h"),
            (3605, "1h5s"),
            (3725, "1h2m5s"),
            (5400, "1h30m"),
            (6375, "1h46m15s"),
            (7200, "2h"),
            (90000, "25h"),
        ]
        for seconds, expected in cases:
            with self.subTest(seconds=seconds):
                self.assertEqual(format_duration(seconds), expected)

    def test_negative_and_round(self) -> None:
        self.assertEqual(format_duration(-45), "-45s")
        self.assertEqual(format_duration(-5400), "-1h30m")
        self.assertEqual(format_duration(-3725), "-1h2m5s")
        self.assertEqual(format_duration(-0.4), "0s")
        self.assertEqual(format_duration(-0.5), "-1s")
        self.assertEqual(format_duration(59.5), "1m")
        self.assertEqual(format_duration(2.5), "3s")

    def test_non_finite_raises(self) -> None:
        with self.assertRaises(ValueError):
            format_duration(float("inf"))
        with self.assertRaises(ValueError):
            format_duration(float("nan"))

    def test_round_trip(self) -> None:
        values = list(range(0, 200)) + [
            599,
            600,
            601,
            3599,
            3600,
            3601,
            3660,
            3725,
            5400,
            6375,
            7200,
            86399,
            86400,
            90061,
        ]
        for n in values:
            with self.subTest(n=n):
                text = format_duration(n)
                self.assertEqual(parse_duration(text, "s"), n)


if __name__ == "__main__":
    unittest.main()
