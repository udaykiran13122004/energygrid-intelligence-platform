"""Unit tests for revision-aware watermark management."""

import unittest

from unittest.mock import MagicMock
from uuid import uuid4

from src.operations.incremental_contract import (
    PIPELINE_KEY,
    plan_next_batch,
)

from src.operations.incremental_watermark import (
    IncrementalWatermarkStore,
    WatermarkPlan,
)

from src.operations.runs import OperationalConflictError


class IncrementalWatermarkTests(unittest.TestCase):

    def setUp(self):

        self.conn = MagicMock()

        self.store = IncrementalWatermarkStore(self.conn)

        self.store.checkpoints = MagicMock()

        self.store.checkpoints.get_checkpoint.return_value = None

        self.run_id = uuid4()

        self.batch = plan_next_batch(
            "2024-07-01",
            "2024-07-04",
        )

        self.plan = WatermarkPlan(
            self.batch,
            0,
            "2024-07-01",
        )

        self.run = {
            "run_id": self.run_id,
            "pipeline_key": PIPELINE_KEY,
            "status": "SUCCEEDED",
            "logical_window_start": self.batch.window_start,
            "logical_window_end": self.batch.window_end,
        }

        self.conn.execute.return_value.fetchone.return_value = (
            self.run
        )

    def test_initial_revision(self):

        plan = self.store.plan(
            "2024-07-01",
            "2024-07-04",
        )

        self.assertEqual(plan.expected_revision, 0)

    def test_resume_from_checkpoint(self):

        self.store.checkpoints.get_checkpoint.return_value = {
            "position": self.batch.next_position,
            "revision": 1,
        }

        plan = self.store.plan(
            "2024-07-01",
            "2024-07-04",
        )

        self.assertEqual(plan.expected_revision, 1)
        self.assertEqual(plan.batch.start, self.batch.end)

    def test_successful_advancement(self):

        self.store.checkpoints.advance_checkpoint.return_value = (
            {"revision": 1},
            True,
        )

        result, changed = self.store.advance_completed_batch(
            self.run_id,
            self.plan,
        )

        self.assertTrue(changed)
        self.assertEqual(result["revision"], 1)

    def test_failed_run_rejected(self):

        self.run["status"] = "FAILED"

        with self.assertRaises(OperationalConflictError):

            self.store.advance_completed_batch(
                self.run_id,
                self.plan,
            )

        self.store.checkpoints.advance_checkpoint.assert_not_called()

    def test_running_run_rejected(self):

        self.run["status"] = "RUNNING"

        with self.assertRaises(OperationalConflictError):

            self.store.advance_completed_batch(
                self.run_id,
                self.plan,
            )

    def test_wrong_pipeline_rejected(self):

        self.run["pipeline_key"] = "unrelated_pipeline"

        with self.assertRaises(OperationalConflictError):

            self.store.advance_completed_batch(
                self.run_id,
                self.plan,
            )

    def test_wrong_window_rejected(self):

        self.run["logical_window_end"] = self.batch.window_start

        with self.assertRaises(OperationalConflictError):

            self.store.advance_completed_batch(
                self.run_id,
                self.plan,
            )

    def test_stale_revision_rejected(self):

        self.store.checkpoints.get_checkpoint.return_value = {
            "revision": 1,
            "position": self.batch.next_position,
            "updated_by_run_id": uuid4(),
        }

        with self.assertRaises(OperationalConflictError):

            self.store.advance_completed_batch(
                self.run_id,
                self.plan,
            )

    def test_idempotent_replay(self):

        self.store.checkpoints.get_checkpoint.return_value = {
            "revision": 1,
            "position": self.batch.next_position,
            "updated_by_run_id": self.run_id,
        }

        self.store.checkpoints.advance_checkpoint.return_value = (
            {"revision": 1},
            False,
        )

        result, changed = self.store.advance_completed_batch(
            self.run_id,
            self.plan,
        )

        self.assertFalse(changed)
        self.assertEqual(result["revision"], 1)

    def test_missing_run_rejected(self):

        self.conn.execute.return_value.fetchone.return_value = None

        with self.assertRaises(OperationalConflictError):

            self.store.advance_completed_batch(
                self.run_id,
                self.plan,
            )

    def test_invalid_initial_window(self):

        later = plan_next_batch(
            "2024-07-02",
            "2024-07-04",
        )

        with self.assertRaises(ValueError):

            WatermarkPlan(
                later,
                0,
                "2024-07-01",
            )


if __name__ == "__main__":
    unittest.main()
