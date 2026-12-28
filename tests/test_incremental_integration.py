"""Live PostgreSQL tests for incremental watermark atomicity."""

import os
import unittest

from contextlib import contextmanager
from unittest.mock import patch
from uuid import uuid4

from src.operations.db import OpsDatabase

from src.operations.runs import (
    PipelineRunStore,
    OperationalConflictError,
    InvalidTransitionError,
)

from src.operations.tasks import TaskAttemptStore
from src.operations.completion import RunCompletionStore

from src.operations.incremental_watermark import (
    IncrementalWatermarkStore,
    WatermarkPlan,
)

from src.operations.incremental_contract import plan_next_batch

from src.operations.incremental_completion import (
    finalize_incremental_batch,
)


class TransactionFixture:

    """Use real PostgreSQL savepoints inside a test transaction."""

    def __init__(self, conn):
        self.conn = conn

    @contextmanager
    def transaction(self):

        with self.conn.transaction():

            yield self.conn


@unittest.skipUnless(
    os.environ.get("ENERGYGRID_OPS_RUN_INTEGRATION") == "1",
    "PostgreSQL integration tests require explicit activation.",
)
class IncrementalIntegrationTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):

        if (
            os.environ.get("ENERGYGRID_OPS_DATABASE")
            != "energygrid_ops_test"
        ):

            raise RuntimeError(
                "Incremental tests require isolated test database."
            )

        cls.db = OpsDatabase()

        health = cls.db.healthcheck()

        if (
            health["database_name"] != "energygrid_ops_test"
            or health["database_user"] != "energygrid_ops_app"
            or cls.db.config.host != "127.0.0.1"
            or cls.db.config.port != 55432
        ):

            raise RuntimeError(
                "Unsafe PostgreSQL integration configuration."
            )

    def setUp(self):

        self.pipeline_key = "__m12_fixture_" + uuid4().hex

        self.addCleanup(self.verify_cleanup)

        self.conn = self.enterContext(
            self.db.transaction()
        )

        self.addCleanup(self.conn.rollback)

        self.enterContext(
            patch(
                "src.operations.incremental_watermark.PIPELINE_KEY",
                self.pipeline_key,
            )
        )

        self.runs = PipelineRunStore(self.conn)
        self.tasks = TaskAttemptStore(self.conn)
        self.completion = RunCompletionStore(self.conn)
        self.watermark = IncrementalWatermarkStore(self.conn)

        self.fixture = TransactionFixture(self.conn)

        self.runs.register_pipeline(
            self.pipeline_key,
            "Incremental Integration Fixture",
        )

    def verify_cleanup(self):

        with self.db.transaction() as conn:

            row = conn.execute(
                """
                SELECT COUNT(*) AS total
                FROM ops.pipeline_registry
                WHERE pipeline_key = %s
                """,
                (self.pipeline_key,),
            ).fetchone()

            self.assertEqual(row["total"], 0)

    def plan(self):

        return self.watermark.plan(
            "2024-07-01",
            "2024-07-04",
        )

    def create_run(self, batch, pass_quality=True):

        run, created = self.runs.create_run(
            pipeline_key=self.pipeline_key,
            idempotency_key=uuid4().hex,
            window_start=batch.window_start,
            window_end=batch.window_end,
        )

        self.assertTrue(created)

        run_id = run["run_id"]

        self.runs.start_run(run_id)

        task, _ = self.tasks.start_attempt(
            run_id,
            "fixture_transform",
            1,
        )

        self.tasks.finish_attempt(
            run_id,
            task["task_attempt_id"],
            "SUCCEEDED",
            records_read=100,
            records_written=100,
        )

        if pass_quality:

            self.completion.record_quality_check(
                run_id,
                "fixture_reconciliation",
                "PASSED",
                expected_value=100,
                observed_value=100,
            )

        return run_id

    def finalize(self, run_id, plan):

        return finalize_incremental_batch(
            self.fixture,
            run_id,
            plan,
            required_tasks=("fixture_transform",),
            required_checks=("fixture_reconciliation",),
        )

    def test_initial_checkpoint_creation(self):

        plan = self.plan()

        run_id = self.create_run(plan.batch)

        result = self.finalize(run_id, plan)

        self.assertEqual(result["status"], "SUCCEEDED")
        self.assertEqual(result["checkpoint_revision"], 1)

        checkpoint = self.watermark.current_checkpoint()

        self.assertEqual(
            checkpoint["position"],
            {"version": 1, "next_window_start": "2024-07-02"},
        )

    def test_second_batch_advancement(self):

        first = self.plan()

        self.finalize(
            self.create_run(first.batch),
            first,
        )

        second = self.plan()

        self.assertEqual(second.expected_revision, 1)

        result = self.finalize(
            self.create_run(second.batch),
            second,
        )

        self.assertEqual(result["checkpoint_revision"], 2)

        self.assertEqual(
            result["checkpoint_position"]["next_window_start"],
            "2024-07-03",
        )

    def test_idempotent_completion(self):

        plan = self.plan()

        run_id = self.create_run(plan.batch)

        first = self.finalize(run_id, plan)
        second = self.finalize(run_id, plan)

        self.assertTrue(first["checkpoint_changed"])
        self.assertFalse(second["checkpoint_changed"])
        self.assertFalse(second["run_changed"])

        count = self.conn.execute(
            """
            SELECT COUNT(*) AS total
            FROM ops.run_events
            WHERE run_id = %s
              AND event_type = 'CHECKPOINT_ADVANCED'
            """,
            (run_id,),
        ).fetchone()["total"]

        self.assertEqual(count, 1)

    def test_quality_failure_blocks_completion(self):

        plan = self.plan()

        run_id = self.create_run(
            plan.batch,
            pass_quality=False,
        )

        with self.assertRaises(InvalidTransitionError):

            self.finalize(run_id, plan)

        run = self.runs.get_run(run_id)

        self.assertEqual(run["status"], "RUNNING")
        self.assertIsNone(
            self.watermark.current_checkpoint()
        )

    def test_stale_checkpoint_rolls_back_completion(self):

        first = self.plan()

        self.finalize(
            self.create_run(first.batch),
            first,
        )

        second = self.plan()

        stale = WatermarkPlan(
            batch=second.batch,
            expected_revision=0,
            bootstrap_start="2024-07-02",
        )

        run_id = self.create_run(second.batch)

        with self.assertRaises(OperationalConflictError):

            self.finalize(run_id, stale)

        run = self.runs.get_run(run_id)

        self.assertEqual(run["status"], "RUNNING")

        checkpoint = self.watermark.current_checkpoint()

        self.assertEqual(checkpoint["revision"], 1)

        self.assertEqual(
            checkpoint["position"]["next_window_start"],
            "2024-07-02",
        )

        count = self.conn.execute(
            """
            SELECT COUNT(*) AS total
            FROM ops.run_events
            WHERE run_id = %s
              AND event_type = 'PIPELINE_SUCCEEDED'
            """,
            (run_id,),
        ).fetchone()["total"]

        self.assertEqual(count, 0)


if __name__ == "__main__":
    unittest.main()
