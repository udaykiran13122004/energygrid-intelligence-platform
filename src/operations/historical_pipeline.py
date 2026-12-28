"""Historical data pipeline orchestration entry point."""

import argparse
import os

from src.settings import load_config

from src.operations.execution_windows import (
    resolve_historical_request,
)

from src.operations.config import OpsDatabaseConfig
from src.operations.db import OpsDatabase
from src.operations.orchestration import TrackedPipeline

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


PIPELINE_KEY = "energygrid_historical_ingestion"

PIPELINE_NAME = "EnergyGrid Historical Data Ingestion"

PIPELINE_DESCRIPTION = (
    "Run-isolated historical EIA and weather ingestion "
    "with immutable storage and operational reconciliation."
)


REQUIRED_TASKS = (
    "extract_historical_data",
    "synchronize_raw_storage",
    "verify_remote_storage",
)

REQUIRED_CHECKS = (
    "historical_publication_reconciliation",
    "historical_blob_upload_integrity",
    "historical_blob_reconciliation",
)


def resolve_run(db, external_run_id, window):

    with db.transaction() as conn:

        row = conn.execute(
            """
            SELECT
                run_id,
                logical_window_start,
                logical_window_end,
                trigger_type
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

        if row is None:

            raise RuntimeError(
                "Historical pipeline run was not initialized."
            )

        if (
            row["logical_window_start"] != window.window_start
            or row["logical_window_end"] != window.window_end
            or row["trigger_type"] != window.trigger_type
        ):

            raise RuntimeError(
                "Historical run window mismatch."
            )

        return row["run_id"]


def execute_tracked_operation(
    pipeline,
    run_id,
    task_key,
    attempt_number,
    operation,
    window,
):

    def action():

        with historical_run_context(
            run_id,
            window.start.isoformat(),
            window.end.isoformat(),
        ) as config:

            operation(
                pipeline.db,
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

    if executed:

        print("PASSED: Historical task executed")

    else:

        print("PASSED: Successful attempt preserved")


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "operation",
        choices=[
            "initialize",
            "extract",
            "synchronize",
            "verify",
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

        raise ValueError(
            "Invalid Airflow attempt number."
        )

    window = resolve_historical_request(
        os.environ.get(
            "ENERGYGRID_HISTORICAL_CONF", "{}"
        ),
        load_config()["historical_window"],
    )

    db = OpsDatabase(
        OpsDatabaseConfig.from_env({})
    )

    pipeline = TrackedPipeline(db)

    print("===== HISTORICAL PIPELINE EXECUTION =====")

    print("Pipeline:", PIPELINE_KEY)
    print("Airflow run:", external_run_id)
    print("Operation:", args.operation)
    print("Attempt:", attempt_number)
    print("Start date:", window.start)
    print("End date exclusive:", window.end)
    print("Trigger type:", window.trigger_type)

    if args.operation == "initialize":

        run_id = pipeline.begin_run(
            pipeline_key=PIPELINE_KEY,
            pipeline_name=PIPELINE_NAME,
            external_run_id=external_run_id,
            trigger_type=window.trigger_type,
            description=PIPELINE_DESCRIPTION,
            window_start=window.window_start,
            window_end=window.window_end,
        )

        print("Operational run:", run_id)
        print("HISTORICAL INITIALIZATION: PASSED")

        return

    run_id = resolve_run(
        db,
        external_run_id,
        window,
    )

    print("Operational run:", run_id)

    operations = {
        "extract": (
            "extract_historical_data",
            extract_and_register,
        ),
        "synchronize": (
            "synchronize_raw_storage",
            synchronize_historical,
        ),
        "verify": (
            "verify_remote_storage",
            verify_historical_storage,
        ),
    }

    if args.operation in operations:

        task_key, operation = operations[args.operation]

        execute_tracked_operation(
            pipeline,
            run_id,
            task_key,
            attempt_number,
            operation,
            window,
        )

    else:

        pipeline.finish_success(
            run_id=run_id,
            required_tasks=REQUIRED_TASKS,
            required_checks=REQUIRED_CHECKS,
        )

        print("HISTORICAL PIPELINE COMPLETION: PASSED")

    print("FINAL STATUS: PASSED")


if __name__ == "__main__":

    main()
