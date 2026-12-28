"""Controlled reconciliation of confirmed failed executions."""

from uuid import uuid4
from psycopg.types.json import Jsonb

from src.operations.tasks import TaskAttemptStore
from src.operations.completion import RunCompletionStore

from src.operations.runs import (
    OperationalConflictError,
    InvalidTransitionError,
)


RECOVERY_ERROR_CODE = "EXECUTION_INTERRUPTED"

RECOVERY_MESSAGE = (
    "Execution failure reconciled after worker termination."
)


def reconcile_confirmed_failure(
    db,
    run_id,
    external_run_id,
    *,
    airflow_state,
    worker_stopped,
):
    """
    Reconcile a failed execution without replaying its work.

    The caller must independently confirm terminal Airflow
    failure and that execution has stopped.

    This function does not verify worker liveness itself.
    """

    if not isinstance(external_run_id, str) or not external_run_id.strip():

        raise ValueError("External run identifier is required.")

    if airflow_state != "failed":

        raise InvalidTransitionError(
            "Recovery requires confirmed Airflow failure."
        )

    if worker_stopped is not True:

        raise InvalidTransitionError(
            "Worker termination must be confirmed."
        )

    with db.transaction() as conn:

        run = conn.execute(
            """
            SELECT *
            FROM ops.pipeline_runs
            WHERE run_id = %s
            FOR UPDATE
            """,
            (run_id,),
        ).fetchone()

        if run is None:

            raise LookupError("Pipeline run not found.")

        if run["external_run_id"] != external_run_id:

            raise OperationalConflictError(
                "External run identity mismatch."
            )

        if run["status"] == "FAILED":

            if (
                run["error_code"] == RECOVERY_ERROR_CODE
                and run["error_message"] == RECOVERY_MESSAGE
            ):

                return False

            raise OperationalConflictError(
                "Existing failure must be preserved."
            )

        if run["status"] != "RUNNING":

            raise InvalidTransitionError(
                "Only running pipelines can be reconciled."
            )

        attempts = conn.execute(
            """
            SELECT
                task_attempt_id,
                task_key,
                attempt_number,
                status
            FROM ops.task_attempts
            WHERE run_id = %s
              AND status IN ('PENDING', 'RUNNING')
            ORDER BY task_key, attempt_number
            FOR UPDATE
            """,
            (run_id,),
        ).fetchall()

        if any(
            attempt["status"] != "RUNNING"
            for attempt in attempts
        ):

            raise InvalidTransitionError(
                "Unexpected pending task requires investigation."
            )

        tasks = TaskAttemptStore(conn)

        for attempt in attempts:

            tasks.finish_attempt(
                run_id=run_id,
                task_attempt_id=attempt["task_attempt_id"],
                status="FAILED",
                error_code=RECOVERY_ERROR_CODE,
                error_message=RECOVERY_MESSAGE,
            )

        completion = RunCompletionStore(conn)

        completion.finish_run(
            run_id=run_id,
            status="FAILED",
            error_code=RECOVERY_ERROR_CODE,
            error_message=RECOVERY_MESSAGE,
        )


        conn.execute(
            """
            INSERT INTO ops.run_events (
                event_id,
                run_id,
                event_type,
                severity,
                message,
                event_at,
                metadata
            )
            VALUES (
                %s,
                %s,
                'RECOVERY_RECONCILED',
                'WARNING',
                %s,
                clock_timestamp(),
                %s
            )
            """,
            (
                uuid4(),
                run_id,
                "Interrupted pipeline execution reconciled.",
                Jsonb({
                    "external_run_id": external_run_id,
                    "reported_airflow_state": airflow_state,
                    "worker_stopped_attested": worker_stopped,
                    "reconciled_tasks": len(attempts),
                    "recovery_error_code": RECOVERY_ERROR_CODE,
                    "automatic_retry": False,
                }),
            ),
        )

    return True
