"""Concurrent execution tests for EnergyGrid operations."""

import os
import unittest

from pathlib import Path
from uuid import uuid4
from threading import Barrier
from concurrent.futures import ThreadPoolExecutor

import psycopg

from src.operations.db import OpsDatabase
from src.operations.artifacts import ArtifactCheckpointStore
from src.operations.tasks import TaskAttemptStore
from src.operations.runs import OperationalConflictError


ROOT = Path(__file__).resolve().parents[1]


@unittest.skipUnless(
    os.environ.get("ENERGYGRID_OPS_RUN_INTEGRATION") == "1",
    "Concurrent database tests require explicit activation."
)
class TestOperationalConcurrency(unittest.TestCase):

    @classmethod
    def setUpClass(cls):

        if os.environ.get(
            "ENERGYGRID_OPS_DATABASE"
        ) != "energygrid_ops_test":

            raise RuntimeError(
                "Concurrency tests require the isolated test database."
            )

        cls.db = OpsDatabase()

        health = cls.db.healthcheck()

        if (
            health["database_name"] != "energygrid_ops_test"
            or health["database_user"] != "energygrid_ops_app"
        ):

            raise RuntimeError(
                "Unsafe concurrency test configuration."
            )

    def setUp(self):

        self.pipeline_key = (
            "__m11_fixture_" + uuid4().hex
        )

        self.addCleanup(self.cleanup_fixture)

        with self.db.transaction() as conn:

            ArtifactCheckpointStore(conn).register_pipeline(
                self.pipeline_key,
                "Concurrency Validation Fixture"
            )

    def cleanup_fixture(self):

        if not self.pipeline_key.startswith("__m11_fixture_"):

            raise RuntimeError("Unsafe fixture cleanup.")

        config = self.db.config

        password = (
            ROOT / ".secrets" / "energygrid-postgres-password"
        ).read_text(encoding="utf-8").strip()

        with psycopg.connect(
            host=config.host,
            port=config.port,
            dbname="energygrid_ops_test",
            user="energygrid_admin",
            password=password,
            sslmode=config.sslmode,
            connect_timeout=10
        ) as conn:

            database = conn.execute(
                "SELECT current_database()"
            ).fetchone()[0]

            if database != "energygrid_ops_test":

                raise RuntimeError("Unsafe cleanup database.")

            conn.execute(
                """
                DELETE FROM ops.checkpoints
                WHERE pipeline_key = %s
                """,
                (self.pipeline_key,)
            )

            for table in (
                "quality_checks",
                "artifacts",
                "run_events",
                "task_attempts"
            ):

                conn.execute(
                    f"""
                    DELETE FROM ops.{table}
                    WHERE run_id IN (
                        SELECT run_id
                        FROM ops.pipeline_runs
                        WHERE pipeline_key = %s
                    )
                    """,
                    (self.pipeline_key,)
                )

            conn.execute(
                """
                DELETE FROM ops.pipeline_runs
                WHERE pipeline_key = %s
                """,
                (self.pipeline_key,)
            )

            conn.execute(
                """
                DELETE FROM ops.pipeline_registry
                WHERE pipeline_key = %s
                """,
                (self.pipeline_key,)
            )

            remaining = conn.execute(
                """
                SELECT COUNT(*)
                FROM ops.pipeline_registry
                WHERE pipeline_key = %s
                """,
                (self.pipeline_key,)
            ).fetchone()[0]

            self.assertEqual(remaining, 0)

    def race(self, operation_one, operation_two):

        barrier = Barrier(2, timeout=10)

        def worker(operation):

            with self.db.transaction() as conn:

                conn.execute(
                    "SET LOCAL lock_timeout = '5s'"
                )

                conn.execute(
                    "SET LOCAL statement_timeout = '15s'"
                )

                barrier.wait()

                return operation(conn)

        with ThreadPoolExecutor(max_workers=2) as executor:

            first = executor.submit(
                worker,
                operation_one
            )

            second = executor.submit(
                worker,
                operation_two
            )

            return [
                first.result(timeout=30),
                second.result(timeout=30)
            ]

    def create_run(self, key, start=False, complete=False):

        with self.db.transaction() as conn:

            store = ArtifactCheckpointStore(conn)

            run, _ = store.create_run(
                self.pipeline_key,
                key
            )

            run_id = run["run_id"]

            if start or complete:

                store.start_run(run_id)

            if complete:

                tasks = TaskAttemptStore(conn)

                task, _ = tasks.start_attempt(
                    run_id,
                    "extract_data",
                    1
                )

                tasks.finish_attempt(
                    run_id,
                    task["task_attempt_id"],
                    "SUCCEEDED",
                    records_written=100
                )

                store.record_quality_check(
                    run_id,
                    "row_count",
                    "PASSED",
                    expected_value=100,
                    observed_value=100
                )

                store.finish_run(
                    run_id,
                    "SUCCEEDED",
                    required_tasks=("extract_data",),
                    required_checks=("row_count",)
                )

            return run_id

    def event_count(self, event_type):

        with self.db.transaction() as conn:

            return conn.execute(
                """
                SELECT COUNT(*) AS total
                FROM ops.run_events e
                JOIN ops.pipeline_runs r
                  ON e.run_id = r.run_id
                WHERE r.pipeline_key = %s
                  AND e.event_type = %s
                """,
                (self.pipeline_key, event_type)
            ).fetchone()["total"]

    def test_concurrent_run_creation(self):

        def create(conn):

            return ArtifactCheckpointStore(conn).create_run(
                self.pipeline_key,
                "shared-idempotency-key"
            )

        results = self.race(create, create)

        self.assertEqual(
            results[0][0]["run_id"],
            results[1][0]["run_id"]
        )

        self.assertCountEqual(
            [result[1] for result in results],
            [True, False]
        )

        with self.db.transaction() as conn:

            count = conn.execute(
                """
                SELECT COUNT(*) AS total
                FROM ops.pipeline_runs
                WHERE pipeline_key = %s
                """,
                (self.pipeline_key,)
            ).fetchone()["total"]

            self.assertEqual(count, 1)

        self.assertEqual(
            self.event_count("PIPELINE_QUEUED"),
            1
        )

    def test_concurrent_run_start(self):

        run_id = self.create_run("shared-run")

        def start(conn):

            return ArtifactCheckpointStore(conn).start_run(
                run_id
            )

        results = self.race(start, start)

        self.assertCountEqual(
            [result[1] for result in results],
            [True, False]
        )

        for row, _ in results:

            self.assertEqual(row["status"], "RUNNING")

        self.assertEqual(
            self.event_count("PIPELINE_STARTED"),
            1
        )

    def test_concurrent_task_start(self):

        run_id = self.create_run(
            "shared-task-run",
            start=True
        )

        def start(conn):

            return TaskAttemptStore(conn).start_attempt(
                run_id,
                "extract_data",
                1
            )

        results = self.race(start, start)

        self.assertEqual(
            results[0][0]["task_attempt_id"],
            results[1][0]["task_attempt_id"]
        )

        self.assertCountEqual(
            [result[1] for result in results],
            [True, False]
        )

        self.assertEqual(
            self.event_count("TASK_STARTED"),
            1
        )

        with self.db.transaction() as conn:

            attempts = TaskAttemptStore(
                conn
            ).list_attempts(run_id)

            self.assertEqual(len(attempts), 1)

    def checkpoint_worker(
        self,
        run_id,
        offset,
        expected_revision
    ):

        def operation(conn):

            store = ArtifactCheckpointStore(conn)

            try:

                with conn.transaction():

                    row, changed = store.advance_checkpoint(
                        run_id,
                        "fixture_stream",
                        {"offset": offset},
                        expected_revision=expected_revision
                    )

                return (
                    "UPDATED" if changed else "REPLAYED",
                    row["updated_by_run_id"]
                )

            except OperationalConflictError:

                return ("CONFLICT", run_id)

        return operation

    def test_concurrent_initial_checkpoint(self):

        first_id = self.create_run(
            "checkpoint-one",
            complete=True
        )

        second_id = self.create_run(
            "checkpoint-two",
            complete=True
        )

        results = self.race(
            self.checkpoint_worker(first_id, 100, 0),
            self.checkpoint_worker(second_id, 200, 0)
        )

        self.assertCountEqual(
            [result[0] for result in results],
            ["UPDATED", "CONFLICT"]
        )

        winner = next(
            result[1]
            for result in results
            if result[0] == "UPDATED"
        )

        with self.db.transaction() as conn:

            checkpoint = ArtifactCheckpointStore(
                conn
            ).get_checkpoint(
                self.pipeline_key,
                "fixture_stream"
            )

            self.assertEqual(checkpoint["revision"], 1)

            self.assertEqual(
                checkpoint["updated_by_run_id"],
                winner
            )

            self.assertEqual(
                checkpoint["position"],
                {"offset": 100 if winner == first_id else 200}
            )

        self.assertEqual(
            self.event_count("CHECKPOINT_ADVANCED"),
            1
        )

    def test_concurrent_checkpoint_revision(self):

        initial_id = self.create_run(
            "checkpoint-initial",
            complete=True
        )

        with self.db.transaction() as conn:

            ArtifactCheckpointStore(conn).advance_checkpoint(
                initial_id,
                "fixture_stream",
                {"offset": 100},
                expected_revision=0
            )

        first_id = self.create_run(
            "revision-one",
            complete=True
        )

        second_id = self.create_run(
            "revision-two",
            complete=True
        )

        results = self.race(
            self.checkpoint_worker(first_id, 200, 1),
            self.checkpoint_worker(second_id, 300, 1)
        )

        self.assertCountEqual(
            [result[0] for result in results],
            ["UPDATED", "CONFLICT"]
        )

        winner = next(
            result[1]
            for result in results
            if result[0] == "UPDATED"
        )

        with self.db.transaction() as conn:

            checkpoint = ArtifactCheckpointStore(
                conn
            ).get_checkpoint(
                self.pipeline_key,
                "fixture_stream"
            )

            self.assertEqual(checkpoint["revision"], 2)

            self.assertEqual(
                checkpoint["updated_by_run_id"],
                winner
            )

            self.assertEqual(
                checkpoint["position"],
                {"offset": 200 if winner == first_id else 300}
            )

        self.assertEqual(
            self.event_count("CHECKPOINT_ADVANCED"),
            2
        )


if __name__ == "__main__":
    unittest.main()
