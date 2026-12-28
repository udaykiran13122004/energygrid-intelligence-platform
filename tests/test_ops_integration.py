"""PostgreSQL integration tests for EnergyGrid operations."""

import os
import unittest

from uuid import uuid4

from psycopg.errors import InsufficientPrivilege

from src.operations.db import OpsDatabase
from src.operations.artifacts import ArtifactCheckpointStore
from src.operations.tasks import TaskAttemptStore
from src.operations.runs import (
    InvalidTransitionError,
    OperationalConflictError,
)


@unittest.skipUnless(
    os.environ.get("ENERGYGRID_OPS_RUN_INTEGRATION") == "1",
    "PostgreSQL integration tests require explicit activation."
)
class TestOperationalIntegration(unittest.TestCase):

    @classmethod
    def setUpClass(cls):

        if os.environ.get(
            "ENERGYGRID_OPS_DATABASE"
        ) != "energygrid_ops_test":

            raise RuntimeError(
                "Integration tests require energygrid_ops_test."
            )

        cls.db = OpsDatabase()

        health = cls.db.healthcheck()

        if (
            health["database_name"] != "energygrid_ops_test"
            or health["database_user"] != "energygrid_ops_app"
        ):

            raise RuntimeError(
                "Unsafe integration database configuration."
            )

    def setUp(self):

        self.pipeline_key = (
            "__m11_fixture_" + uuid4().hex
        )

        self.addCleanup(self.verify_fixture_cleanup)

        self.conn = self.enterContext(
            self.db.transaction()
        )

        self.addCleanup(self.conn.rollback)

        self.store = ArtifactCheckpointStore(self.conn)
        self.tasks = TaskAttemptStore(self.conn)

        self.store.register_pipeline(
            self.pipeline_key,
            "Automated Integration Fixture"
        )

    def verify_fixture_cleanup(self):

        with self.db.transaction() as conn:

            remaining = conn.execute(
                """
                SELECT COUNT(*) AS total
                FROM ops.pipeline_registry
                WHERE pipeline_key = %s
                """,
                (self.pipeline_key,)
            ).fetchone()["total"]

            self.assertEqual(remaining, 0)

    def create_running_run(self, key):

        run, created = self.store.create_run(
            self.pipeline_key,
            key
        )

        self.assertTrue(created)

        run_id = run["run_id"]

        self.store.start_run(run_id)

        return run_id

    def prepare_success(self, run_id):

        task, _ = self.tasks.start_attempt(
            run_id,
            "extract_data",
            1
        )

        self.tasks.finish_attempt(
            run_id,
            task["task_attempt_id"],
            "SUCCEEDED",
            records_read=100,
            records_written=100
        )

        self.store.record_quality_check(
            run_id,
            "row_count",
            "PASSED",
            expected_value=100,
            observed_value=100
        )

    def finish_success(self, run_id):

        return self.store.finish_run(
            run_id,
            "SUCCEEDED",
            required_tasks=("extract_data",),
            required_checks=("row_count",)
        )

    def test_pipeline_run_idempotency(self):

        first, created = self.store.create_run(
            self.pipeline_key,
            "duplicate-run"
        )

        self.assertTrue(created)

        second, created = self.store.create_run(
            self.pipeline_key,
            "duplicate-run"
        )

        self.assertFalse(created)

        self.assertEqual(
            first["run_id"],
            second["run_id"]
        )

        with self.assertRaises(OperationalConflictError):

            self.store.create_run(
                self.pipeline_key,
                "duplicate-run",
                trigger_type="BACKFILL"
            )

        count = self.conn.execute(
            """
            SELECT COUNT(*) AS total
            FROM ops.pipeline_runs
            WHERE pipeline_key = %s
            """,
            (self.pipeline_key,)
        ).fetchone()["total"]

        self.assertEqual(count, 1)

    def test_invalid_pipeline_transition(self):

        run, _ = self.store.create_run(
            self.pipeline_key,
            "invalid-transition"
        )

        run_id = run["run_id"]

        with self.assertRaises(InvalidTransitionError):

            self.finish_success(run_id)

        self.store.start_run(run_id)

        with self.assertRaises(InvalidTransitionError):

            self.finish_success(run_id)

        current = self.store.get_run(run_id)

        self.assertEqual(current["status"], "RUNNING")

    def test_task_failure_and_retry(self):

        run_id = self.create_running_run("retry-run")

        first, _ = self.tasks.start_attempt(
            run_id,
            "extract_data",
            1
        )

        self.tasks.finish_attempt(
            run_id,
            first["task_attempt_id"],
            "FAILED",
            error_code="FIXTURE_FAILURE",
            error_message="Synthetic failure"
        )

        second, _ = self.tasks.start_attempt(
            run_id,
            "extract_data",
            2
        )

        self.tasks.finish_attempt(
            run_id,
            second["task_attempt_id"],
            "SUCCEEDED",
            records_written=100
        )

        attempts = self.tasks.list_attempts(run_id)

        statuses = {
            row["attempt_number"]: row["status"]
            for row in attempts
        }

        self.assertEqual(
            statuses,
            {
                1: "FAILED",
                2: "SUCCEEDED"
            }
        )

    def test_quality_gate_recovery(self):

        run_id = self.create_running_run("quality-run")

        task, _ = self.tasks.start_attempt(
            run_id,
            "extract_data",
            1
        )

        self.tasks.finish_attempt(
            run_id,
            task["task_attempt_id"],
            "SUCCEEDED"
        )

        self.store.record_quality_check(
            run_id,
            "row_count",
            "FAILED",
            expected_value=100,
            observed_value=90
        )

        with self.assertRaises(InvalidTransitionError):

            self.finish_success(run_id)

        self.store.record_quality_check(
            run_id,
            "row_count",
            "PASSED",
            attempt_number=2,
            expected_value=100,
            observed_value=100
        )

        finished, changed = self.finish_success(run_id)

        self.assertTrue(changed)
        self.assertEqual(finished["status"], "SUCCEEDED")

    def test_artifact_idempotency(self):

        run_id = self.create_running_run("artifact-run")

        args = {
            "artifact_key": "raw_extract",
            "data_layer": "RAW",
            "artifact_type": "JSON",
            "artifact_uri": "fixture://energygrid/raw.json",
            "record_count": 100
        }

        first, created = self.store.register_artifact(
            run_id,
            **args
        )

        self.assertTrue(created)

        second, created = self.store.register_artifact(
            run_id,
            **args
        )

        self.assertFalse(created)

        self.assertEqual(
            first["artifact_id"],
            second["artifact_id"]
        )

        with self.assertRaises(OperationalConflictError):

            self.store.register_artifact(
                run_id,
                **{**args, "record_count": 200}
            )

        self.assertEqual(
            len(self.store.list_artifacts(run_id)),
            1
        )

    def test_failed_run_preserves_checkpoint(self):

        first_id = self.create_running_run("successful-run")

        self.prepare_success(first_id)
        self.finish_success(first_id)

        self.store.advance_checkpoint(
            first_id,
            "fixture_stream",
            {"offset": 100},
            expected_revision=0
        )

        failed_id = self.create_running_run("failed-run")

        self.store.finish_run(
            failed_id,
            "FAILED",
            error_code="FIXTURE_FAILURE"
        )

        with self.assertRaises(InvalidTransitionError):

            self.store.advance_checkpoint(
                failed_id,
                "fixture_stream",
                {"offset": 200},
                expected_revision=1
            )

        checkpoint = self.store.get_checkpoint(
            self.pipeline_key,
            "fixture_stream"
        )

        self.assertEqual(checkpoint["revision"], 1)

        self.assertEqual(
            checkpoint["position"],
            {"offset": 100}
        )

    def test_atomic_completion_and_checkpoint(self):

        first_id = self.create_running_run("first-run")

        self.prepare_success(first_id)
        self.finish_success(first_id)

        self.store.advance_checkpoint(
            first_id,
            "fixture_stream",
            {"offset": 100},
            expected_revision=0
        )

        second_id = self.create_running_run("second-run")

        self.prepare_success(second_id)

        with self.assertRaises(OperationalConflictError):

            with self.conn.transaction():

                self.finish_success(second_id)

                self.store.advance_checkpoint(
                    second_id,
                    "fixture_stream",
                    {"offset": 200},
                    expected_revision=0
                )

        current = self.store.get_run(second_id)

        self.assertEqual(
            current["status"],
            "RUNNING"
        )

        checkpoint = self.store.get_checkpoint(
            self.pipeline_key,
            "fixture_stream"
        )

        self.assertEqual(checkpoint["revision"], 1)

        self.assertEqual(
            checkpoint["position"],
            {"offset": 100}
        )

        events = self.conn.execute(
            """
            SELECT COUNT(*) AS total
            FROM ops.run_events
            WHERE run_id = %s
              AND event_type = 'PIPELINE_SUCCEEDED'
            """,
            (second_id,)
        ).fetchone()["total"]

        self.assertEqual(events, 0)

    def test_audit_events_are_append_only(self):

        run_id = self.create_running_run("audit-run")

        with self.assertRaises(InsufficientPrivilege):

            with self.conn.transaction():

                self.conn.execute(
                    """
                    UPDATE ops.run_events
                    SET message = 'Unauthorized update'
                    WHERE run_id = %s
                    """,
                    (run_id,)
                )

        with self.assertRaises(InsufficientPrivilege):

            with self.conn.transaction():

                self.conn.execute(
                    """
                    DELETE FROM ops.run_events
                    WHERE run_id = %s
                    """,
                    (run_id,)
                )

        count = self.conn.execute(
            """
            SELECT COUNT(*) AS total
            FROM ops.run_events
            WHERE run_id = %s
            """,
            (run_id,)
        ).fetchone()["total"]

        self.assertEqual(count, 2)


if __name__ == "__main__":
    unittest.main()
