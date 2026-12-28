"""Incremental pipeline initialization and source extraction."""

import argparse

from src.settings import load_config

from src.operations.config import OpsDatabaseConfig
from src.operations.db import OpsDatabase
from src.operations.runs import PipelineRunStore
from src.operations.completion import RunCompletionStore
from src.operations.orchestration import TrackedPipeline

from src.operations.incremental_contract import (
    PIPELINE_KEY,
    parse_day,
)

from src.operations.incremental_watermark import (
    IncrementalWatermarkStore,
)

from src.operations.historical_context import (
    historical_run_context,
)

from src.operations.historical_tasks import (
    extract_and_register,
)


from src.operations.historical_storage import (
    synchronize_historical,
    verify_historical_storage,
)


PIPELINE_NAME = "EnergyGrid Incremental Pipeline"

PIPELINE_DESCRIPTION = (
    "Checkpoint-driven daily incremental data processing."
)


def plan_metadata(plan):

    return {
        "contract_version": 1,
        "batch_key": plan.batch.batch_key,
        "bootstrap_start": plan.bootstrap_start,
        "expected_revision": plan.expected_revision,
    }


def validate_run_plan(run, plan):

    if run["pipeline_key"] != PIPELINE_KEY:

        raise RuntimeError("Incorrect incremental pipeline.")

    if (
        run["logical_window_start"] != plan.batch.window_start
        or run["logical_window_end"] != plan.batch.window_end
        or run["metadata"] != plan_metadata(plan)
    ):

        raise RuntimeError(
            "Registered incremental execution plan mismatch."
        )


def resolve_plan(conn, available_end):

    config = load_config()["historical_window"]

    bootstrap = config["start_date_inclusive"]
    maximum = config["end_date_exclusive"]

    if parse_day(available_end) > parse_day(maximum):

        raise ValueError(
            "Requested boundary exceeds configured history."
        )

    return IncrementalWatermarkStore(conn).plan(
        bootstrap_start=bootstrap,
        available_end=available_end,
    )


def find_run(conn, external_run_id):

    return conn.execute(
        """
        SELECT *
        FROM ops.pipeline_runs
        WHERE pipeline_key = %s
          AND idempotency_key = %s
          AND external_run_id = %s
        """,
        (
            PIPELINE_KEY,
            external_run_id,
            external_run_id,
        ),
    ).fetchone()


def initialize(db, external_run_id, available_end):

    with db.transaction() as conn:

        conn.execute(
            """
            SELECT pg_advisory_xact_lock(
                hashtext(%s)::bigint
            )
            """,
            (PIPELINE_KEY,),
        )

        plan = resolve_plan(conn, available_end)

        if plan is None:

            raise RuntimeError(
                "No incremental window available."
            )

        runs = PipelineRunStore(conn)

        runs.register_pipeline(
            PIPELINE_KEY,
            PIPELINE_NAME,
            PIPELINE_DESCRIPTION,
        )

        existing = find_run(conn, external_run_id)

        if existing is not None:

            validate_run_plan(existing, plan)

            if existing["status"] != "RUNNING":

                raise RuntimeError(
                    "Existing run is not active."
                )

            return existing["run_id"]

        active = conn.execute(
            """
            SELECT COUNT(*) AS total
            FROM ops.pipeline_runs
            WHERE pipeline_key = %s
              AND status IN ('QUEUED', 'RUNNING')
            """,
            (PIPELINE_KEY,),
        ).fetchone()["total"]

        if active:

            raise RuntimeError(
                "Another incremental execution is active."
            )

        run, created = runs.create_run(
            pipeline_key=PIPELINE_KEY,
            idempotency_key=external_run_id,
            trigger_type="MANUAL",
            window_start=plan.batch.window_start,
            window_end=plan.batch.window_end,
            external_run_id=external_run_id,
            metadata=plan_metadata(plan),
        )

        if not created:

            raise RuntimeError(
                "Unexpected incremental run conflict."
            )

        runs.start_run(run["run_id"])

        print("===== INCREMENTAL RUN INITIALIZED =====")
        print("Run ID:", run["run_id"])
        print("Batch key:", plan.batch.batch_key)
        print("Window start:", plan.batch.window_start)
        print("Window end:", plan.batch.window_end)
        print("Expected revision:", plan.expected_revision)

        return run["run_id"]


def extract(
    db,
    external_run_id,
    available_end,
    attempt_number,
):

    with db.transaction() as conn:

        plan = resolve_plan(conn, available_end)

        run = find_run(conn, external_run_id)

        if run is None or plan is None:

            raise RuntimeError(
                "Incremental execution not initialized."
            )

        validate_run_plan(run, plan)

        if run["status"] != "RUNNING":

            raise RuntimeError(
                "Incremental run is not active."
            )

        run_id = run["run_id"]

    pipeline = TrackedPipeline(db)

    def action():

        with historical_run_context(
            run_id,
            plan.batch.start.isoformat(),
            plan.batch.end.isoformat(),
        ) as config:

            summary = extract_and_register(
                db,
                run_id,
                config,
                attempt_number,
            )

        coverage = summary["coverage"]

        complete = bool(coverage) and all(
            value == 100
            for value in coverage.values()
        )

        with db.transaction() as conn:

            RunCompletionStore(conn).record_quality_check(
                run_id=run_id,
                check_key="incremental_source_coverage",
                result="PASSED" if complete else "FAILED",
                severity="ERROR",
                attempt_number=attempt_number,
                expected_value={
                    key: 100 for key in coverage
                },
                observed_value=coverage,
            )

        if not complete:

            raise RuntimeError(
                "Incremental source coverage is incomplete."
            )

    executed = pipeline.execute_task(
        run_id=run_id,
        task_key="extract_incremental_data",
        attempt_number=attempt_number,
        action=action,
    )

    print(
        "Extraction executed:"
        if executed else "Previously completed extraction preserved:",
        run_id,
    )


def execute_storage_stage(
    db,
    external_run_id,
    available_end,
    attempt_number,
    operation,
):

    stages = {
        "synchronize": (
            "synchronize_incremental_storage",
            synchronize_historical,
            ("extract_incremental_data",),
            (
                "historical_publication_reconciliation",
                "incremental_source_coverage",
            ),
        ),
        "verify": (
            "verify_incremental_storage",
            verify_historical_storage,
            (
                "extract_incremental_data",
                "synchronize_incremental_storage",
            ),
            (
                "historical_publication_reconciliation",
                "incremental_source_coverage",
                "historical_blob_upload_integrity",
            ),
        ),
    }

    if operation not in stages:

        raise ValueError("Unsupported storage operation.")

    (
        task_key,
        storage_action,
        required_tasks,
        required_checks,
    ) = stages[operation]

    with db.transaction() as conn:

        plan = resolve_plan(conn, available_end)

        run = find_run(conn, external_run_id)

        if run is None or plan is None:

            raise RuntimeError(
                "Incremental execution not initialized."
            )

        validate_run_plan(run, plan)

        if run["status"] != "RUNNING":

            raise RuntimeError(
                "Incremental run is not active."
            )

        run_id = run["run_id"]

        task_rows = conn.execute(
            """
            SELECT DISTINCT ON (task_key)
                task_key,
                status
            FROM ops.task_attempts
            WHERE run_id = %s
            ORDER BY task_key, attempt_number DESC
            """,
            (run_id,),
        ).fetchall()

        statuses = {
            row["task_key"]: row["status"]
            for row in task_rows
        }

        if any(
            statuses.get(key) != "SUCCEEDED"
            for key in required_tasks
        ):

            raise RuntimeError(
                "Required storage predecessor task is incomplete."
            )

        check_rows = conn.execute(
            """
            SELECT DISTINCT ON (check_key)
                check_key,
                result
            FROM ops.quality_checks
            WHERE run_id = %s
            ORDER BY check_key, attempt_number DESC
            """,
            (run_id,),
        ).fetchall()

        results = {
            row["check_key"]: row["result"]
            for row in check_rows
        }

        if any(
            results.get(key) != "PASSED"
            for key in required_checks
        ):

            raise RuntimeError(
                "Required storage quality gate has not passed."
            )

    pipeline = TrackedPipeline(db)

    def action():

        with historical_run_context(
            run_id,
            plan.batch.start.isoformat(),
            plan.batch.end.isoformat(),
        ) as config:

            storage_action(
                db,
                run_id,
                config,
                attempt_number,
            )

    executed = pipeline.execute_task(
        run_id=run_id,
        task_key=task_key,
        attempt_number=attempt_number,
        action=action,
    )

    print(
        "Storage stage executed:"
        if executed else "Storage stage already completed:",
        task_key,
    )


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "operation",
        choices=(
            "initialize",
            "extract",
            "synchronize",
            "verify",
        ),
    )

    parser.add_argument("--external-run-id", required=True)

    parser.add_argument("--available-end", required=True)

    parser.add_argument(
        "--attempt-number",
        type=int,
        default=1,
    )

    args = parser.parse_args()

    if not args.external_run_id.strip():

        raise ValueError("Execution identifier is required.")

    if args.attempt_number < 1:

        raise ValueError("Invalid attempt number.")

    config = OpsDatabaseConfig.from_env()

    if (
        config.database != "energygrid_ops"
        or config.host != "127.0.0.1"
        or config.port != 55432
    ):

        raise RuntimeError(
            "Unexpected operational database configuration."
        )

    db = OpsDatabase(config)

    health = db.healthcheck()

    if (
        health["database_name"] != "energygrid_ops"
        or health["database_user"] != "energygrid_ops_app"
    ):

        raise RuntimeError("Unexpected database identity.")

    if args.operation == "initialize":

        initialize(
            db,
            args.external_run_id,
            args.available_end,
        )

    elif args.operation == "extract":

        extract(
            db,
            args.external_run_id,
            args.available_end,
            args.attempt_number,
        )

    else:

        execute_storage_stage(
            db,
            args.external_run_id,
            args.available_end,
            args.attempt_number,
            args.operation,
        )


if __name__ == "__main__":

    main()
