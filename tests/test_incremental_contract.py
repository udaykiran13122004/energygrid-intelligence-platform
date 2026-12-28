"""Tests for deterministic incremental batch planning."""

import unittest

from datetime import date, datetime, timezone

from src.operations.incremental_contract import (
    IncrementalBatch,
    decode_position,
    encode_position,
    parse_day,
    plan_next_batch,
)


class IncrementalContractTests(unittest.TestCase):

    def test_initial_batch(self):

        batch = plan_next_batch(
            "2024-07-01",
            "2024-07-04",
        )

        self.assertEqual(batch.start, date(2024, 7, 1))
        self.assertEqual(batch.end, date(2024, 7, 2))

    def test_checkpoint_resume(self):

        batch = plan_next_batch(
            "2024-07-01",
            "2024-07-04",
            encode_position(date(2024, 7, 2)),
        )

        self.assertEqual(batch.start, date(2024, 7, 2))
        self.assertEqual(batch.end, date(2024, 7, 3))

    def test_contiguous_windows(self):

        first = plan_next_batch(
            "2024-07-01",
            "2024-07-04",
        )

        second = plan_next_batch(
            "2024-07-01",
            "2024-07-04",
            first.next_position,
        )

        self.assertEqual(first.end, second.start)

    def test_deterministic_batch_identity(self):

        first = plan_next_batch(
            "2024-07-01",
            "2024-07-04",
        )

        second = plan_next_batch(
            "2024-07-01",
            "2024-07-04",
        )

        self.assertEqual(first.batch_key, second.batch_key)

    def test_utc_window(self):

        batch = plan_next_batch(
            "2024-07-01",
            "2024-07-02",
        )

        self.assertEqual(
            batch.window_start,
            datetime(2024, 7, 1, tzinfo=timezone.utc),
        )

        self.assertEqual(
            batch.window_end,
            datetime(2024, 7, 2, tzinfo=timezone.utc),
        )

    def test_no_available_data(self):

        batch = plan_next_batch(
            "2024-07-01",
            "2024-07-02",
            encode_position(date(2024, 7, 2)),
        )

        self.assertIsNone(batch)

    def test_invalid_dates(self):

        for value in (
            "2024-7-01",
            "2024-02-30",
            "20240701",
            None,
        ):

            with self.subTest(value=value):

                with self.assertRaises(ValueError):

                    parse_day(value)

    def test_checkpoint_before_bootstrap(self):

        with self.assertRaises(ValueError):

            plan_next_batch(
                "2024-07-02",
                "2024-07-04",
                encode_position(date(2024, 7, 1)),
            )

    def test_checkpoint_beyond_availability(self):

        with self.assertRaises(ValueError):

            plan_next_batch(
                "2024-07-01",
                "2024-07-02",
                encode_position(date(2024, 7, 3)),
            )

    def test_checkpoint_roundtrip(self):

        day = date(2024, 7, 2)

        self.assertEqual(
            decode_position(encode_position(day)),
            day,
        )

    def test_invalid_checkpoint_version(self):

        with self.assertRaises(ValueError):

            decode_position({
                "version": 2,
                "next_window_start": "2024-07-02",
            })

    def test_invalid_batch_length(self):

        with self.assertRaises(ValueError):

            IncrementalBatch(
                date(2024, 7, 1),
                date(2024, 7, 3),
            )

    def test_leap_day_boundary(self):

        batch = plan_next_batch(
            "2024-02-29",
            "2024-03-02",
        )

        self.assertEqual(batch.end, date(2024, 3, 1))

    def test_year_boundary(self):

        batch = plan_next_batch(
            "2024-12-31",
            "2025-01-02",
        )

        self.assertEqual(batch.end, date(2025, 1, 1))

    def test_inverted_availability(self):

        with self.assertRaises(ValueError):

            plan_next_batch(
                "2024-07-02",
                "2024-07-01",
            )


if __name__ == "__main__":
    unittest.main()
