"""Tests for bounded historical execution windows."""

import json
import unittest

from datetime import timezone

from src.operations.execution_windows import (
    resolve_historical_request,
    plan_backfill,
)


CONFIG = {
    "start_date_inclusive": "2024-07-01",
    "end_date_exclusive": "2024-07-09",
}


class TestExecutionWindows(unittest.TestCase):

    def resolve(self, **conf):

        return resolve_historical_request(
            json.dumps(conf),
            CONFIG,
        )

    def test_default_pilot_window(self):

        window = self.resolve()

        self.assertEqual(
            window.start.isoformat(),
            "2024-07-01",
        )

        self.assertEqual(
            window.end.isoformat(),
            "2024-07-02",
        )

        self.assertEqual(
            window.trigger_type,
            "MANUAL",
        )

    def test_explicit_utc_window(self):

        window = self.resolve(
            window_start="2024-07-02",
            window_end="2024-07-03",
        )

        self.assertEqual(
            window.window_start.tzinfo,
            timezone.utc,
        )

        self.assertEqual(
            window.window_end.tzinfo,
            timezone.utc,
        )

        self.assertEqual(
            window.window_start.hour,
            0,
        )

    def test_partial_window_rejected(self):

        with self.assertRaises(ValueError):

            self.resolve(
                window_start="2024-07-02"
            )

    def test_invalid_dates_rejected(self):

        for value in (
            "2024-07-32",
            "2024-7-2",
            "2024-07-02T12:00:00",
        ):

            with self.subTest(value=value):

                with self.assertRaises(ValueError):

                    self.resolve(
                        window_start=value,
                        window_end="2024-07-03",
                    )

    def test_invalid_window_length_rejected(self):

        for end in (
            "2024-07-01",
            "2024-06-30",
            "2024-07-03",
        ):

            with self.subTest(end=end):

                with self.assertRaises(ValueError):

                    self.resolve(
                        window_start="2024-07-01",
                        window_end=end,
                    )

    def test_out_of_range_rejected(self):

        with self.assertRaises(ValueError):

            self.resolve(
                window_start="2024-06-30",
                window_end="2024-07-01",
            )

        with self.assertRaises(ValueError):

            self.resolve(
                window_start="2024-07-09",
                window_end="2024-07-10",
            )

    def test_unknown_parameters_rejected(self):

        with self.assertRaises(ValueError):

            self.resolve(unexpected=True)

    def test_unsupported_trigger_rejected(self):

        with self.assertRaises(ValueError):

            self.resolve(
                trigger_type="SCHEDULED"
            )

    def test_backfill_requires_explicit_dates(self):

        with self.assertRaises(ValueError):

            self.resolve(
                trigger_type="BACKFILL"
            )

    def test_backfill_contiguous_windows(self):

        windows = plan_backfill(
            "2024-07-01",
            "2024-07-04",
            CONFIG,
        )

        self.assertEqual(len(windows), 3)

        for previous, following in zip(
            windows,
            windows[1:],
        ):

            self.assertEqual(
                previous.end,
                following.start,
            )

        self.assertTrue(
            all(
                window.trigger_type == "BACKFILL"
                for window in windows
            )
        )

    def test_backfill_limit_rejected(self):

        with self.assertRaises(ValueError):

            plan_backfill(
                "2024-07-01",
                "2024-07-09",
                CONFIG,
            )


if __name__ == "__main__":

    unittest.main()
