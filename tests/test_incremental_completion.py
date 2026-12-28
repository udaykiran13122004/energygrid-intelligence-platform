"""Unit tests for atomic incremental completion contracts."""

import unittest

from unittest.mock import MagicMock, patch
from uuid import uuid4

from src.operations.incremental_completion import (
    finalize_incremental_batch,
    validate_required_keys,
)

from src.operations.incremental_contract import (
    plan_next_batch,
)

from src.operations.incremental_watermark import WatermarkPlan

from src.operations.runs import OperationalConflictError


class IncrementalCompletionTests(unittest.TestCase):

    def setUp(self):

        self.db = MagicMock()

        self.conn = (
            self.db.transaction.return_value
            .__enter__.return_value
        )

        self.run_id = uuid4()

        batch = plan_next_batch(
            "2024-07-01",
            "2024-07-03",
        )

        self.plan = WatermarkPlan(
            batch,
            0,
            "2024-07-01",
        )

        self.conn.execute.return_value.fetchone.return_value = {
            "run_id": self.run_id,
            "status": "RUNNING",
        }

    def finalize(self):

        return finalize_incremental_batch(
            self.db,
            self.run_id,
            self.plan,
            required_tasks=("transform",),
            required_checks=("reconciliation",),
        )

    def test_valid_required_keys(self):

        self.assertEqual(
            validate_required_keys(
                ["extract", "transform"],
                "tasks",
            ),
            ("extract", "transform"),
        )

    def test_empty_required_keys_rejected(self):

        with self.assertRaises(ValueError):

            validate_required_keys([], "tasks")

    def test_duplicate_required_keys_rejected(self):

        with self.assertRaises(ValueError):

            validate_required_keys(
                ["extract", "extract"],
                "tasks",
            )

    def test_invalid_required_keys_rejected(self):

        for keys in (
            "extract",
            [None],
            [""],
            [" extract "],
        ):

            with self.subTest(keys=keys):

                with self.assertRaises(ValueError):

                    validate_required_keys(keys, "tasks")

    def test_missing_run_rejected(self):

        self.conn.execute.return_value.fetchone.return_value = None

        with self.assertRaises(OperationalConflictError):

            self.finalize()

    @patch(
        "src.operations.incremental_completion."
        "IncrementalWatermarkStore"
    )
    @patch(
        "src.operations.incremental_completion."
        "RunCompletionStore"
    )
    def test_successful_atomic_completion(
        self,
        completion_class,
        watermark_class,
    ):

        completion_class.return_value.finish_run.return_value = (
            {
                "run_id": self.run_id,
                "status": "SUCCEEDED",
            },
            True,
        )

        watermark_class.return_value.advance_completed_batch.return_value = (
            {
                "revision": 1,
                "position": self.plan.batch.next_position,
            },
            True,
        )

        result = self.finalize()

        self.assertEqual(result["status"], "SUCCEEDED")
        self.assertEqual(result["checkpoint_revision"], 1)
        self.assertTrue(result["run_changed"])
        self.assertTrue(result["checkpoint_changed"])

        completion_class.assert_called_once_with(self.conn)
        watermark_class.assert_called_once_with(self.conn)

        self.db.transaction.assert_called_once_with()

    @patch(
        "src.operations.incremental_completion."
        "IncrementalWatermarkStore"
    )
    @patch(
        "src.operations.incremental_completion."
        "RunCompletionStore"
    )
    def test_checkpoint_failure_propagates(
        self,
        completion_class,
        watermark_class,
    ):

        completion_class.return_value.finish_run.return_value = (
            {
                "run_id": self.run_id,
                "status": "SUCCEEDED",
            },
            True,
        )

        watermark_class.return_value.advance_completed_batch.side_effect = (
            OperationalConflictError("Stale checkpoint")
        )

        with self.assertRaises(OperationalConflictError):

            self.finalize()

        self.db.transaction.return_value.__exit__.assert_called_once()

        exit_args = (
            self.db.transaction.return_value.__exit__
            .call_args.args
        )

        self.assertIs(exit_args[0], OperationalConflictError)

    @patch(
        "src.operations.incremental_completion."
        "IncrementalWatermarkStore"
    )
    @patch(
        "src.operations.incremental_completion."
        "RunCompletionStore"
    )
    def test_quality_failure_blocks_advancement(
        self,
        completion_class,
        watermark_class,
    ):

        completion_class.return_value.finish_run.side_effect = (
            OperationalConflictError("Quality gate failed")
        )

        with self.assertRaises(OperationalConflictError):

            self.finalize()

        watermark_class.return_value.advance_completed_batch.assert_not_called()


if __name__ == "__main__":
    unittest.main()
