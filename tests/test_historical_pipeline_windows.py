"""Tests for historical pipeline window reconciliation."""

import json
import unittest

from unittest.mock import MagicMock
from uuid import uuid4

from src.operations.execution_windows import (
    resolve_historical_request,
)

from src.operations.historical_pipeline import (
    resolve_run,
)


CONFIG = {
    "start_date_inclusive": "2024-07-01",
    "end_date_exclusive": "2024-07-08",
}


class TestHistoricalPipelineWindows(unittest.TestCase):

    def setUp(self):

        self.db = MagicMock()

        self.conn = (
            self.db.transaction.return_value
            .__enter__.return_value
        )

        self.run_id = uuid4()

        self.external_id = "manual__test"

        self.window = resolve_historical_request(
            json.dumps({
                "window_start": "2024-07-02",
                "window_end": "2024-07-03",
                "trigger_type": "BACKFILL",
            }),
            CONFIG,
        )

        self.row = {
            "run_id": self.run_id,
            "logical_window_start": self.window.window_start,
            "logical_window_end": self.window.window_end,
            "trigger_type": "BACKFILL",
        }

        self.conn.execute.return_value.fetchone.return_value = (
            self.row
        )

    def test_matching_window_accepted(self):

        result = resolve_run(
            self.db,
            self.external_id,
            self.window,
        )

        self.assertEqual(result, self.run_id)

    def test_start_mismatch_rejected(self):

        self.row["logical_window_start"] = (
            self.window.window_end
        )

        with self.assertRaises(RuntimeError):

            resolve_run(
                self.db,
                self.external_id,
                self.window,
            )

    def test_end_mismatch_rejected(self):

        self.row["logical_window_end"] = (
            self.window.window_start
        )

        with self.assertRaises(RuntimeError):

            resolve_run(
                self.db,
                self.external_id,
                self.window,
            )

    def test_trigger_mismatch_rejected(self):

        self.row["trigger_type"] = "MANUAL"

        with self.assertRaises(RuntimeError):

            resolve_run(
                self.db,
                self.external_id,
                self.window,
            )

    def test_missing_run_rejected(self):

        self.conn.execute.return_value.fetchone.return_value = (
            None
        )

        with self.assertRaises(RuntimeError):

            resolve_run(
                self.db,
                self.external_id,
                self.window,
            )


if __name__ == "__main__":

    unittest.main()
