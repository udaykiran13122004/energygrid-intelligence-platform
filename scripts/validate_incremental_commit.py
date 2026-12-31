"""Test-only durable incremental completion drill."""

from unittest.mock import patch
from uuid import uuid4

from src.operations.db import OpsDatabase
from src.operations.runs import (
    PipelineRunStore,
    OperationalConflictError,
)
from src.operations.tasks import TaskAttemptStore
from src.operations.completion import RunCompletionStore

from src.operations.incremental_watermark import (
    IncrementalWatermarkStore,
    WatermarkPlan,
)

from src.operations.incremental_completion import (
    finalize_incremental_batch,
)


def require(condition, message):

    if not condition:
        raise RuntimeError(message)


def main():

    db = OpsDatabase()

    require(
        db.config.database == "energygrid_ops_test"
        and db.config.host == "127.0.0.1"
        and db.config.port == 55480,
        "Unsafe database configuration.",
    )

    health = db.healthcheck()

    require(
        health["database_name"] == "energygrid_ops_test"
        and health["database_user"] == "energygrid_ops_app",
        "Incorrect test database identity.",
    )

    pipeline_key = "__m12_commit_drill_" + uuid4().hex

    def create_run(plan):

        with db.transaction() as conn:

            runs = PipelineRunStore(conn)
            tasks = TaskAttemptStore(conn)
            completion = RunCompletionStore(conn)

            run, created = runs.create_run(
                pipeline_key=pipeline_key,
                idempotency_key=uuid4().hex,
                window_start=plan.batch.window_start,
                window_end=plan.batch.window_end,
            )

            require(created, "Unexpected existing fixture run.")

            run_id = run["run_id"]

            runs.start_run(run_id)

            task, _ = tasks.start_attempt(
                run_id,
                "synthetic_transform",
                1,
            )

            tasks.finish_attempt(
                run_id,
                task["task_attempt_id"],
                "SUCCEEDED",
                records_read=100,
                records_written=100,
            )

            completion.record_quality_check(
                run_id,
                "synthetic_reconciliation",
                "PASSED",
                expected_value=100,
                observed_value=100,
            )

        return run_id

    def finalize(run_id, plan):

        return finalize_incremental_batch(
            db,
            run_id,
            plan,
            required_tasks=("synthetic_transform",),
            required_checks=("synthetic_reconciliation",),
        )

    with patch(
        "src.operations.incremental_watermark.PIPELINE_KEY",
        pipeline_key,
    ):

        with db.transaction() as conn:

            PipelineRunStore(conn).register_pipeline(
                pipeline_key,
                "Test-only Durable Incremental Commit Drill",
            )

            first = IncrementalWatermarkStore(conn).plan(
                "2024-07-01",
                "2024-07-04",
            )

        first_id = create_run(first)

        finalize(first_id, first)

        with db.transaction() as conn:

            store = IncrementalWatermarkStore(conn)
            checkpoint = store.current_checkpoint()

            require(
                checkpoint["revision"] == 1,
                "Initial checkpoint was not committed.",
            )

            require(
                PipelineRunStore(conn).get_run(first_id)["status"]
                == "SUCCEEDED",
                "Initial run completion was not committed.",
            )

            second = store.plan(
                "2024-07-01",
                "2024-07-04",
            )

        print("PASSED: First batch durable commit")

        second_id = create_run(second)

        stale = WatermarkPlan(
            batch=second.batch,
            expected_revision=0,
            bootstrap_start="2024-07-02",
        )

        try:

            finalize(second_id, stale)

        except OperationalConflictError:

            print("PASSED: Stale revision rejected")

        else:

            raise RuntimeError(
                "Stale checkpoint unexpectedly accepted."
            )

        with db.transaction() as conn:

            checkpoint = (
                IncrementalWatermarkStore(conn)
                .current_checkpoint()
            )

            require(
                checkpoint["revision"] == 1,
                "Failed transaction modified checkpoint.",
            )

            require(
                PipelineRunStore(conn).get_run(second_id)["status"]
                == "RUNNING",
                "Failed transaction modified run status.",
            )

        print("PASSED: Durable transaction rollback")

        result = finalize(second_id, second)

        require(
            result["checkpoint_revision"] == 2,
            "Second checkpoint advancement failed.",
        )

        replay = finalize(second_id, second)

        require(
            not replay["checkpoint_changed"]
            and not replay["run_changed"],
            "Completion replay was not idempotent.",
        )

        print("PASSED: Idempotent completion replay")

        with db.transaction() as conn:

            checkpoint = (
                IncrementalWatermarkStore(conn)
                .current_checkpoint()
            )

            require(
                checkpoint["revision"] == 2,
                "Final checkpoint is not durable.",
            )

            require(
                checkpoint["position"]["next_window_start"]
                == "2024-07-03",
                "Incorrect final coverage position.",
            )

            require(
                PipelineRunStore(conn).get_run(second_id)["status"]
                == "SUCCEEDED",
                "Second run completion was not committed.",
            )

            events = conn.execute(
                """
                SELECT COUNT(*) AS total
                FROM ops.run_events
                WHERE run_id IN (%s, %s)
                  AND event_type = 'CHECKPOINT_ADVANCED'
                """,
                (first_id, second_id),
            ).fetchone()["total"]

            require(
                events == 2,
                "Unexpected checkpoint audit event count.",
            )

        print("PASSED: Cross-connection durability")
        print("PASSED: Exactly two checkpoint audit events")

        print("\n===== DURABLE COMMIT EVIDENCE =====")
        print("Database:", health["database_name"])
        print("Synthetic pipeline:", pipeline_key)
        print("First run:", first_id)
        print("Second run:", second_id)
        print("Final checkpoint revision:", checkpoint["revision"])
        print("Final position:", checkpoint["position"])
        print("FINAL STATUS: PASSED")


if __name__ == "__main__":
    main()
