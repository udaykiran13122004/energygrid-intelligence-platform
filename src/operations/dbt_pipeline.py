"""PostgreSQL-tracked Snowflake and dbt orchestration."""

import os
import argparse
import hashlib

from pathlib import Path

from src.operations.db import OpsDatabase
from src.operations.runs import PipelineRunStore
from src.operations.completion import RunCompletionStore
from src.operations.artifacts import ArtifactCheckpointStore
from src.operations.orchestration import TrackedPipeline

from src.operations.dbt_runtime import (
    DEFAULT_TRANSFER_RUN_ID,
    execute_dbt,
    validate_transfer_output,
    validate_build_artifacts,
)


PIPELINE_KEY = "energygrid_dbt_transformation"

PIPELINE_NAME = "EnergyGrid Snowflake dbt Transformation"

TRANSFER_RUN_ID = DEFAULT_TRANSFER_RUN_ID

RUN_ROOT = (
    Path.home()
    / ".local/share/energygrid-dbt/runs"
)

REQUIRED_TASKS = [
    "validate_transfer",
    "build",
    "verify_artifacts",
]

REQUIRED_CHECKS = [
    "snowflake_transfer_reconciliation",
    "dbt_build_execution",
    "dbt_artifact_reconciliation",
]


def initialize(db, external_run_id):

    with db.transaction() as conn:

        store = PipelineRunStore(conn)

        store.register_pipeline(
            pipeline_key=PIPELINE_KEY,
            pipeline_name=PIPELINE_NAME,
            description=(
                "Audited Snowflake and dbt transformations"
            ),
        )

        run, created = store.create_run(
            pipeline_key=PIPELINE_KEY,
            idempotency_key=external_run_id,
            external_run_id=external_run_id,
            trigger_type="MANUAL",
            source_transfer_run_id=TRANSFER_RUN_ID,
        )

        if run["status"] == "QUEUED":

            store.start_run(run["run_id"])

        elif run["status"] not in {
            "RUNNING", "SUCCEEDED"
        }:

            raise RuntimeError(
                "Existing run cannot be resumed."
            )

        run_id = run["run_id"]

    print("Operational run ID:", run_id)
    print("Source transfer:", TRANSFER_RUN_ID)
    print("INITIALIZATION: PASSED")


def load_run(db, external_run_id):

    with db.transaction() as conn:

        run = conn.execute(
            """
            SELECT
                run_id,
                status,
                source_transfer_run_id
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

    if run is None:

        raise RuntimeError(
            "Operational pipeline run not found."
        )

    if run["source_transfer_run_id"] != TRANSFER_RUN_ID:

        raise RuntimeError(
            "Persisted source transfer mismatch."
        )

    return run


def attempt_directory(run_id, stage, attempt_number):

    return (
        RUN_ROOT
        / str(run_id)
        / stage
        / f"attempt-{attempt_number}"
    )


def successful_attempt(db, run_id, task_key):

    with db.transaction() as conn:

        attempt = conn.execute(
            """
            SELECT attempt_number, status
            FROM ops.task_attempts
            WHERE run_id = %s
              AND task_key = %s
            ORDER BY attempt_number DESC
            LIMIT 1
            """,
            (run_id, task_key),
        ).fetchone()

    if (
        attempt is None
        or attempt["status"] != "SUCCEEDED"
    ):

        raise RuntimeError(
            f"Required dependency not successful: {task_key}"
        )

    return attempt["attempt_number"]


def register_file(
    conn,
    run_id,
    artifact_key,
    artifact_type,
    path,
    record_count=None,
):

    path = Path(path)

    if path.is_symlink() or not path.is_file():

        raise RuntimeError(
            "Required artifact file unavailable."
        )

    with path.open("rb") as file:

        checksum = hashlib.file_digest(
            file, "sha256"
        ).hexdigest()

    store = ArtifactCheckpointStore(conn)

    store.register_artifact(
        run_id=run_id,
        artifact_key=artifact_key,
        data_layer="AUDIT",
        artifact_type=artifact_type,
        artifact_uri=path.resolve().as_uri(),
        record_count=record_count,
        size_bytes=path.stat().st_size,
        sha256_checksum=checksum,
    )


def validate_transfer(
    db, run_id, attempt_number
):

    directory = attempt_directory(
        run_id,
        "validate_transfer",
        attempt_number,
    )

    execute_dbt(
        "validate_transfer",
        TRANSFER_RUN_ID,
        directory,
    )

    metrics = validate_transfer_output(
        directory,
        TRANSFER_RUN_ID,
    )

    # Milestone 11 uses the previously reconciled transfer.
    expected = {
        "datasets": 4,
        "files": 25,
        "records": 10285330,
    }

    if metrics != expected:

        raise RuntimeError(
            "Historical transfer baseline mismatch."
        )

    with db.transaction() as conn:

        register_file(
            conn,
            run_id,
            "dbt_transfer_validation_log",
            "DBT_VALIDATION_LOG",
            directory / "console.log",
        )

        store = RunCompletionStore(conn)

        store.record_quality_check(
            run_id=run_id,
            check_key="snowflake_transfer_reconciliation",
            result="PASSED",
            severity="ERROR",
            attempt_number=attempt_number,
            expected_value=expected,
            observed_value=metrics,
            message="Snowflake transfer reconciled.",
        )

    print("TRANSFER QUALITY GATE: PASSED")


def build(db, run_id, attempt_number):

    successful_attempt(
        db, run_id, "validate_transfer"
    )

    with db.transaction() as conn:

        gate = conn.execute(
            """
            SELECT result
            FROM ops.quality_checks
            WHERE run_id = %s
              AND check_key = %s
            ORDER BY attempt_number DESC
            LIMIT 1
            """,
            (
                run_id,
                "snowflake_transfer_reconciliation",
            ),
        ).fetchone()

    if gate is None or gate["result"] != "PASSED":

        raise RuntimeError(
            "Transfer quality gate not satisfied."
        )

    directory = attempt_directory(
        run_id,
        "build",
        attempt_number,
    )

    execute_dbt(
        "build",
        TRANSFER_RUN_ID,
        directory,
    )

    with db.transaction() as conn:

        store = RunCompletionStore(conn)

        store.record_quality_check(
            run_id=run_id,
            check_key="dbt_build_execution",
            result="PASSED",
            severity="ERROR",
            attempt_number=attempt_number,
            expected_value=0,
            observed_value=0,
            message="dbt build returned exit code zero.",
        )

    print("DBT BUILD EXECUTION: PASSED")


def verify_artifacts(
    db, run_id, attempt_number
):

    build_attempt = successful_attempt(
        db, run_id, "build"
    )

    directory = attempt_directory(
        run_id,
        "build",
        build_attempt,
    )

    summary = validate_build_artifacts(
        directory,
        TRANSFER_RUN_ID,
    )

    with db.transaction() as conn:

        register_file(
            conn,
            run_id,
            "dbt_build_console_log",
            "DBT_BUILD_LOG",
            directory / "console.log",
        )

        register_file(
            conn,
            run_id,
            "dbt_manifest",
            "DBT_MANIFEST",
            directory / "target/manifest.json",
        )

        register_file(
            conn,
            run_id,
            "dbt_run_results",
            "DBT_RUN_RESULTS",
            directory / "target/run_results.json",
            summary["total_operations"],
        )

        store = RunCompletionStore(conn)

        store.record_quality_check(
            run_id=run_id,
            check_key="dbt_artifact_reconciliation",
            result="PASSED",
            severity="ERROR",
            attempt_number=attempt_number,
            expected_value={
                "complete_execution_coverage": True,
                "unsuccessful_operations": 0,
            },
            observed_value=summary,
            message=(
                "Manifest and run results reconciled."
            ),
        )

    print("===== DBT EXECUTION SUMMARY =====")

    print(
        "Total operations:",
        summary["total_operations"],
    )

    print(
        "Resource counts:",
        summary["resource_counts"],
    )

    print(
        "Status counts:",
        summary["status_counts"],
    )

    print("ARTIFACT RECONCILIATION: PASSED")


def main():

    os.umask(0o077)

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "stage",
        choices=[
            "initialize",
            "validate_transfer",
            "build",
            "verify_artifacts",
            "finalize",
        ],
    )

    args = parser.parse_args()

    external_run_id = os.environ.get(
        "ENERGYGRID_AIRFLOW_RUN_ID"
    )

    if not external_run_id:

        raise RuntimeError(
            "Airflow run identifier is required."
        )

    db = OpsDatabase()

    pipeline = TrackedPipeline(db)

    if args.stage == "initialize":

        initialize(db, external_run_id)
        return

    run = load_run(db, external_run_id)

    run_id = run["run_id"]

    print("Operational run ID:", run_id)

    try:

        if args.stage == "finalize":

            pipeline.finish_success(
                run_id,
                required_tasks=REQUIRED_TASKS,
                required_checks=REQUIRED_CHECKS,
            )

        else:

            attempt_number = int(
                os.environ.get(
                    "ENERGYGRID_AIRFLOW_TRY_NUMBER",
                    "1",
                )
            )

            if attempt_number < 1:

                raise ValueError(
                    "Invalid attempt number."
                )

            actions = {
                "validate_transfer": validate_transfer,
                "build": build,
                "verify_artifacts": verify_artifacts,
            }

            pipeline.execute_task(
                run_id=run_id,
                task_key=args.stage,
                attempt_number=attempt_number,
                action=lambda: actions[args.stage](
                    db, run_id, attempt_number
                ),
            )

    except Exception:

        try:

            current = load_run(
                db, external_run_id
            )

            if current["status"] == "RUNNING":

                pipeline.finish_failure(run_id)

        except Exception:

            print(
                "Failure finalization pending recovery."
            )

        raise

    print(f"FINAL STATUS: PASSED — {args.stage}")


if __name__ == "__main__":
    main()
