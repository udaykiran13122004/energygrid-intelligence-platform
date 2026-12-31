"""Integration tests for tracked pipeline orchestration."""

import os
import unittest

from pathlib import Path
from uuid import uuid4

import psycopg

from src.operations.config import OpsDatabaseConfig
from src.operations.db import OpsDatabase
from src.operations.completion import RunCompletionStore
from src.operations.orchestration import TrackedPipeline
from src.operations.recovery import (
    reconcile_confirmed_failure,
    RECOVERY_ERROR_CODE,
)

from src.operations.runs import (
    OperationalConflictError,
    InvalidTransitionError,
)


ROOT = Path(__file__).resolve().parents[1]


@unittest.skipUnless(
    os.environ.get("ENERGYGRID_OPS_RUN_INTEGRATION") == "1",
    "Operational integration tests are disabled.",
)
class TestTrackedPipeline(unittest.TestCase):

    def setUp(self):

        config = OpsDatabaseConfig.from_env()

        if (
            config.database != "energygrid_ops_test"
            or config.host != "127.0.0.1"
            or config.port != 55480
        ):

            raise RuntimeError(
                "Tests require the isolated local test database."
            )

        self.db = OpsDatabase(config)

        self.pipeline = TrackedPipeline(self.db)

        self.pipeline_key = "__m11_orchestration_" + uuid4().hex

        self.external_run_id = "manual__" + uuid4().hex

        self.addCleanup(self.cleanup_fixture)

        self.run_id = self.begin_run()

        self.record_registration_quality_check()

    def begin_run(self):

        return self.pipeline.begin_run(
            pipeline_key=self.pipeline_key,
            pipeline_name="Orchestration Test Fixture",
            external_run_id=self.external_run_id,
        )

    def record_registration_quality_check(self):

        run = self.get_run()

        observed = run["external_run_id"]

        expected = self.external_run_id

        result = (
            "PASSED"
            if observed == expected
            else "FAILED"
        )

        with self.db.transaction() as conn:

            store = RunCompletionStore(conn)

            store.record_quality_check(
                run_id=self.run_id,
                check_key="run_registration",
                result=result,
                severity="ERROR",
                expected_value=expected,
                observed_value=observed,
                message="Pipeline run identity reconciliation",
            )

        self.assertEqual(result, "PASSED")

    def cleanup_fixture(self):

        password = (
            ROOT
            / ".secrets"
            / "energygrid-postgres-password"
        ).read_text(encoding="utf-8").strip()

        with psycopg.connect(
            host="127.0.0.1",
            port=55480,
            dbname="energygrid_ops_test",
            user="energygrid_admin",
            password=password,
            connect_timeout=10,
        ) as conn:

            for table in (
                "run_events",
                "quality_checks",
                "artifacts",
                "task_attempts",
            ):

                conn.execute(
                    psycopg.sql.SQL("""
                        DELETE FROM ops.{}
                        WHERE run_id IN (
                            SELECT run_id
                            FROM ops.pipeline_runs
                            WHERE pipeline_key = %s
                        )
                    """).format(
                        psycopg.sql.Identifier(table)
                    ),
                    (self.pipeline_key,),
                )

            conn.execute(
                """
                DELETE FROM ops.checkpoints
                WHERE pipeline_key = %s
                """,
                (self.pipeline_key,),
            )

            conn.execute(
                """
                DELETE FROM ops.pipeline_runs
                WHERE pipeline_key = %s
                """,
                (self.pipeline_key,),
            )

            conn.execute(
                """
                DELETE FROM ops.pipeline_registry
                WHERE pipeline_key = %s
                """,
                (self.pipeline_key,),
            )

    def get_run(self):

        with self.db.transaction() as conn:

            return conn.execute(
                """
                SELECT *
                FROM ops.pipeline_runs
                WHERE run_id = %s
                """,
                (self.run_id,),
            ).fetchone()

    def get_attempts(self):

        with self.db.transaction() as conn:

            return conn.execute(
                """
                SELECT *
                FROM ops.task_attempts
                WHERE run_id = %s
                ORDER BY task_key, attempt_number
                """,
                (self.run_id,),
            ).fetchall()

    def test_idempotent_pipeline_creation(self):

        duplicate_run_id = self.begin_run()

        self.assertEqual(
            self.run_id,
            duplicate_run_id,
        )

        self.assertEqual(
            self.get_run()["status"],
            "RUNNING",
        )

        with self.db.transaction() as conn:

            count = conn.execute(
                """
                SELECT COUNT(*) AS total
                FROM ops.pipeline_runs
                WHERE pipeline_key = %s
                """,
                (self.pipeline_key,),
            ).fetchone()["total"]

        self.assertEqual(count, 1)

    def test_successful_task_execution(self):

        calls = []

        def action():

            attempts = self.get_attempts()

            self.assertEqual(
                attempts[0]["status"],
                "RUNNING",
            )

            calls.append("executed")

        result = self.pipeline.execute_task(
            run_id=self.run_id,
            task_key="extract",
            attempt_number=1,
            action=action,
        )

        self.assertTrue(result)
        self.assertEqual(calls, ["executed"])

        self.assertEqual(
            self.get_attempts()[0]["status"],
            "SUCCEEDED",
        )

        self.pipeline.finish_success(
            run_id=self.run_id,
            required_tasks=["extract"],
            required_checks=["run_registration"],
        )

        self.assertEqual(
            self.get_run()["status"],
            "SUCCEEDED",
        )

    def test_duplicate_successful_execution(self):

        calls = []

        def action():

            calls.append("executed")

        first = self.pipeline.execute_task(
            self.run_id,
            "extract",
            1,
            action,
        )

        second = self.pipeline.execute_task(
            self.run_id,
            "extract",
            1,
            action,
        )

        self.assertTrue(first)
        self.assertFalse(second)

        self.assertEqual(calls, ["executed"])

        self.assertEqual(
            len(self.get_attempts()),
            1,
        )

    def test_retry_after_failure(self):

        def failing_action():

            raise ValueError(
                "synthetic-sensitive-test-value"
            )

        with self.assertRaises(RuntimeError):

            self.pipeline.execute_task(
                self.run_id,
                "extract",
                1,
                failing_action,
            )

        attempts = self.get_attempts()

        self.assertEqual(
            attempts[0]["status"],
            "FAILED",
        )

        self.assertEqual(
            attempts[0]["error_code"],
            "TASK_EXECUTION_FAILED",
        )

        self.assertEqual(
            attempts[0]["error_message"],
            "ValueError",
        )

        with self.assertRaises(
            OperationalConflictError
        ):

            self.pipeline.execute_task(
                self.run_id,
                "extract",
                1,
                lambda: None,
            )

        result = self.pipeline.execute_task(
            self.run_id,
            "extract",
            2,
            lambda: None,
        )

        self.assertTrue(result)

        attempts = self.get_attempts()

        self.assertEqual(
            [row["status"] for row in attempts],
            ["FAILED", "SUCCEEDED"],
        )

        self.pipeline.finish_success(
            run_id=self.run_id,
            required_tasks=["extract"],
            required_checks=["run_registration"],
        )

        self.assertEqual(
            self.get_run()["status"],
            "SUCCEEDED",
        )

    def test_pipeline_failure(self):

        def failing_action():

            raise RuntimeError("Synthetic failure")

        with self.assertRaises(RuntimeError):

            self.pipeline.execute_task(
                self.run_id,
                "extract",
                1,
                failing_action,
            )

        self.pipeline.finish_failure(
            self.run_id
        )

        self.assertEqual(
            self.get_run()["status"],
            "FAILED",
        )

        with self.assertRaises(
            OperationalConflictError
        ):

            self.begin_run()

    def test_incomplete_pipeline_rejected(self):

        with self.assertRaises((
            InvalidTransitionError,
            OperationalConflictError,
        )):

            self.pipeline.finish_success(
                run_id=self.run_id,
                required_tasks=["extract"],
                required_checks=["run_registration"],
            )

        self.assertEqual(
            self.get_run()["status"],
            "RUNNING",
        )

    def test_running_attempt_cannot_be_reexecuted(self):

        calls = []

        def duplicate_action():

            calls.append("duplicate")

        def original_action():

            with self.assertRaises(
                OperationalConflictError
            ):

                self.pipeline.execute_task(
                    self.run_id,
                    "extract",
                    1,
                    duplicate_action,
                )

            calls.append("original")

        result = self.pipeline.execute_task(
            self.run_id,
            "extract",
            1,
            original_action,
        )

        self.assertTrue(result)

        self.assertEqual(
            calls,
            ["original"],
        )

        self.assertEqual(
            self.get_attempts()[0]["status"],
            "SUCCEEDED",
        )



    def reconcile_failure(self, **overrides):

        evidence = {
            "external_run_id": self.external_run_id,
            "airflow_state": "failed",
            "worker_stopped": True,
        }

        evidence.update(overrides)

        return reconcile_confirmed_failure(
            self.db,
            self.run_id,
            **evidence,
        )

    def simulate_interrupted_task(self):

        def interrupted_action():

            raise KeyboardInterrupt()

        with self.assertRaises(KeyboardInterrupt):

            self.pipeline.execute_task(
                self.run_id,
                "extract",
                1,
                interrupted_action,
            )

    def test_recovery_interrupted_task(self):

        self.pipeline.execute_task(
            self.run_id,
            "prepare",
            1,
            lambda: None,
        )

        self.simulate_interrupted_task()

        self.assertEqual(
            self.get_run()["status"],
            "RUNNING",
        )

        self.assertTrue(self.reconcile_failure())

        self.assertEqual(
            self.get_run()["status"],
            "FAILED",
        )

        self.assertEqual(
            self.get_run()["error_code"],
            RECOVERY_ERROR_CODE,
        )

        attempts = {
            row["task_key"]: row
            for row in self.get_attempts()
        }

        self.assertEqual(
            attempts["prepare"]["status"],
            "SUCCEEDED",
        )

        self.assertEqual(
            attempts["extract"]["status"],
            "FAILED",
        )

        self.assertEqual(
            attempts["extract"]["error_code"],
            RECOVERY_ERROR_CODE,
        )

    def test_recovery_requires_terminal_evidence(self):

        self.simulate_interrupted_task()

        with self.assertRaises(InvalidTransitionError):

            self.reconcile_failure(
                airflow_state="running"
            )

        with self.assertRaises(InvalidTransitionError):

            self.reconcile_failure(
                worker_stopped=False
            )

        self.assertEqual(
            self.get_run()["status"],
            "RUNNING",
        )

        self.assertEqual(
            self.get_attempts()[0]["status"],
            "RUNNING",
        )

    def test_recovery_rejects_identity_mismatch(self):

        self.simulate_interrupted_task()

        with self.assertRaises(OperationalConflictError):

            self.reconcile_failure(
                external_run_id="incorrect-run-id"
            )

        self.assertEqual(
            self.get_run()["status"],
            "RUNNING",
        )

    def test_recovery_duplicate_is_idempotent(self):

        self.simulate_interrupted_task()

        self.assertTrue(self.reconcile_failure())

        before = self.get_run()

        with self.db.transaction() as conn:

            initial_events = conn.execute(
                """
                SELECT COUNT(*) AS total
                FROM ops.run_events
                WHERE run_id = %s
                """,
                (self.run_id,),
            ).fetchone()["total"]

        self.assertFalse(self.reconcile_failure())

        after = self.get_run()

        self.assertEqual(
            before["finished_at"],
            after["finished_at"],
        )

        self.assertEqual(
            len(self.get_attempts()),
            1,
        )

        with self.db.transaction() as conn:

            final_events = conn.execute(
                """
                SELECT COUNT(*) AS total
                FROM ops.run_events
                WHERE run_id = %s
                """,
                (self.run_id,),
            ).fetchone()["total"]

        self.assertEqual(initial_events, final_events)

    def test_recovery_preserves_successful_pipeline(self):

        self.pipeline.execute_task(
            self.run_id,
            "extract",
            1,
            lambda: None,
        )

        self.pipeline.finish_success(
            run_id=self.run_id,
            required_tasks=["extract"],
            required_checks=["run_registration"],
        )

        with self.assertRaises(InvalidTransitionError):

            self.reconcile_failure()

        self.assertEqual(
            self.get_run()["status"],
            "SUCCEEDED",
        )

    def test_recovery_preserves_existing_failure(self):

        self.pipeline.finish_failure(
            self.run_id,
            error_code="ORIGINAL_FAILURE",
        )

        with self.assertRaises(OperationalConflictError):

            self.reconcile_failure()

        self.assertEqual(
            self.get_run()["error_code"],
            "ORIGINAL_FAILURE",
        )



    def test_retry_rejects_attempt_gap(self):

        def failing_action():

            raise ValueError("Synthetic failure")

        with self.assertRaises(RuntimeError):

            self.pipeline.execute_task(
                self.run_id,
                "extract",
                1,
                failing_action,
            )

        with self.assertRaises(OperationalConflictError):

            self.pipeline.execute_task(
                self.run_id,
                "extract",
                3,
                lambda: None,
            )

        self.assertEqual(
            len(self.get_attempts()),
            1,
        )

    def test_retry_rejects_successful_task(self):

        calls = []

        self.pipeline.execute_task(
            self.run_id,
            "extract",
            1,
            lambda: calls.append("original"),
        )

        with self.assertRaises(InvalidTransitionError):

            self.pipeline.execute_task(
                self.run_id,
                "extract",
                2,
                lambda: calls.append("duplicate"),
            )

        self.assertEqual(calls, ["original"])

    def test_retry_rejects_reconciled_pipeline(self):

        self.simulate_interrupted_task()

        self.assertTrue(self.reconcile_failure())

        calls = []

        with self.assertRaises(InvalidTransitionError):

            self.pipeline.execute_task(
                self.run_id,
                "extract",
                2,
                lambda: calls.append("unexpected"),
            )

        self.assertEqual(calls, [])

        self.assertEqual(
            self.get_run()["status"],
            "FAILED",
        )

    def record_integrity_gate(
        self,
        observed,
        attempt_number=1,
    ):

        expected = 100

        result = (
            "PASSED"
            if observed == expected
            else "FAILED"
        )

        with self.db.transaction() as conn:

            store = RunCompletionStore(conn)

            store.record_quality_check(
                run_id=self.run_id,
                check_key="record_integrity",
                result=result,
                severity="ERROR",
                attempt_number=attempt_number,
                expected_value=expected,
                observed_value=observed,
                message="Record count reconciliation",
            )

    def complete_extract_task(self):

        self.pipeline.execute_task(
            self.run_id,
            "extract",
            1,
            lambda: None,
        )

    def finish_integrity_pipeline(self):

        return self.pipeline.finish_success(
            run_id=self.run_id,
            required_tasks=["extract"],
            required_checks=[
                "run_registration",
                "record_integrity",
            ],
        )

    def test_quality_gate_failure_blocks_success(self):

        self.complete_extract_task()

        self.record_integrity_gate(observed=95)

        with self.assertRaises((
            InvalidTransitionError,
            OperationalConflictError,
        )):

            self.finish_integrity_pipeline()

        self.assertEqual(
            self.get_run()["status"],
            "RUNNING",
        )

        self.pipeline.finish_failure(
            self.run_id,
            error_code="QUALITY_GATE_FAILED",
        )

        self.assertEqual(
            self.get_run()["status"],
            "FAILED",
        )

    def test_missing_quality_gate_blocks_success(self):

        self.complete_extract_task()

        with self.assertRaises((
            InvalidTransitionError,
            OperationalConflictError,
        )):

            self.finish_integrity_pipeline()

        self.assertEqual(
            self.get_run()["status"],
            "RUNNING",
        )

    def test_corrected_quality_gate_preserves_history(self):

        self.complete_extract_task()

        self.record_integrity_gate(
            observed=95,
            attempt_number=1,
        )

        with self.assertRaises((
            InvalidTransitionError,
            OperationalConflictError,
        )):

            self.finish_integrity_pipeline()

        self.record_integrity_gate(
            observed=100,
            attempt_number=2,
        )

        self.finish_integrity_pipeline()

        self.assertEqual(
            self.get_run()["status"],
            "SUCCEEDED",
        )

        with self.db.transaction() as conn:

            checks = conn.execute(
                """
                SELECT
                    attempt_number,
                    result
                FROM ops.quality_checks
                WHERE run_id = %s
                  AND check_key = 'record_integrity'
                ORDER BY attempt_number
                """,
                (self.run_id,),
            ).fetchall()

        self.assertEqual(
            [
                (row["attempt_number"], row["result"])
                for row in checks
            ],
            [
                (1, "FAILED"),
                (2, "PASSED"),
            ],
        )



    def test_recovery_records_audit_event(self):

        self.simulate_interrupted_task()

        self.assertTrue(self.reconcile_failure())

        self.assertFalse(self.reconcile_failure())

        with self.db.transaction() as conn:

            events = conn.execute(
                """
                SELECT
                    severity,
                    metadata
                FROM ops.run_events
                WHERE run_id = %s
                  AND event_type = 'RECOVERY_RECONCILED'
                """,
                (self.run_id,),
            ).fetchall()

        self.assertEqual(len(events), 1)

        event = events[0]

        self.assertEqual(
            event["severity"],
            "WARNING",
        )

        metadata = event["metadata"]

        self.assertEqual(
            metadata["external_run_id"],
            self.external_run_id,
        )

        self.assertEqual(
            metadata["reported_airflow_state"],
            "failed",
        )

        self.assertTrue(
            metadata["worker_stopped_attested"]
        )

        self.assertEqual(
            metadata["reconciled_tasks"],
            1,
        )

        self.assertFalse(
            metadata["automatic_retry"]
        )


if __name__ == "__main__":

    unittest.main()
