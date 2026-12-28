"""Audited operational smoke-test execution."""

import argparse
import os

from src.operations.config import OpsDatabaseConfig
from src.operations.db import OpsDatabase
from src.operations.orchestration import TrackedPipeline
from src.operations.completion import RunCompletionStore

from src.operations.smoke_check import (
    validate_runtime,
    validate_database,
)


PIPELINE_KEY = "energygrid_audited_smoke_test"

PIPELINE_NAME = "EnergyGrid Audited Operational Smoke Test"

PIPELINE_DESCRIPTION = (
    "Validate project infrastructure with persistent "
    "operational execution tracking."
)

REQUIRED_TASKS = (
    "validate_project_runtime",
    "validate_operational_database",
)

REQUIRED_CHECKS = (
    "project_runtime_health",
    "operational_database_health",
)


def resolve_run(db, external_run_id):

    with db.transaction() as conn:

        result = conn.execute(
            """
            SELECT run_id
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

        if result is None:

            raise RuntimeError(
                "Operational pipeline run was not initialized."
            )

        return result["run_id"]


def execute_validation(
    pipeline,
    run_id,
    task_key,
    check_key,
    attempt_number,
    validation,
):

    def action():

        validation()

        with pipeline.db.transaction() as conn:

            store = RunCompletionStore(conn)

            store.record_quality_check(
                run_id=run_id,
                check_key=check_key,
                result="PASSED",
                severity="ERROR",
                attempt_number=attempt_number,
                expected_value=True,
                observed_value=True,
                message="Operational validation completed successfully.",
            )

    executed = pipeline.execute_task(
        run_id=run_id,
        task_key=task_key,
        attempt_number=attempt_number,
        action=action,
    )

    if executed:

        print("PASSED: Tracked task completed")

    else:

        print("PASSED: Existing successful attempt preserved")


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "operation",
        choices=[
            "initialize",
            "runtime",
            "database",
            "finalize",
        ],
    )

    args = parser.parse_args()

    external_run_id = os.environ.get(
        "ENERGYGRID_AIRFLOW_RUN_ID",
        "",
    ).strip()

    if not external_run_id:

        raise RuntimeError(
            "Airflow run identifier is missing."
        )

    attempt_number = int(
        os.environ.get(
            "ENERGYGRID_AIRFLOW_TRY_NUMBER",
            "1",
        )
    )

    if attempt_number < 1:

        raise ValueError("Invalid Airflow attempt number.")

    db = OpsDatabase(
        OpsDatabaseConfig.from_env({})
    )

    pipeline = TrackedPipeline(db)

    print("===== AUDITED PIPELINE EXECUTION =====")

    print("Pipeline:", PIPELINE_KEY)
    print("Airflow run:", external_run_id)
    print("Operation:", args.operation)
    print("Attempt:", attempt_number)

    if args.operation == "initialize":

        run_id = pipeline.begin_run(
            pipeline_key=PIPELINE_KEY,
            pipeline_name=PIPELINE_NAME,
            external_run_id=external_run_id,
            trigger_type="MANUAL",
            description=PIPELINE_DESCRIPTION,
        )

        print("Operational run:", run_id)

        print("PIPELINE INITIALIZATION: PASSED")

        return

    run_id = resolve_run(
        db,
        external_run_id,
    )

    print("Operational run:", run_id)

    if args.operation == "runtime":

        execute_validation(
            pipeline,
            run_id,
            "validate_project_runtime",
            "project_runtime_health",
            attempt_number,
            validate_runtime,
        )

    elif args.operation == "database":

        execute_validation(
            pipeline,
            run_id,
            "validate_operational_database",
            "operational_database_health",
            attempt_number,
            validate_database,
        )

    else:

        pipeline.finish_success(
            run_id=run_id,
            required_tasks=REQUIRED_TASKS,
            required_checks=REQUIRED_CHECKS,
        )

        print("PIPELINE COMPLETION: PASSED")

    print("FINAL STATUS: PASSED")


if __name__ == "__main__":

    main()
