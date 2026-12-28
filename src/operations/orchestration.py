"""Reusable tracked pipeline execution interface."""

from src.operations.db import OpsDatabase

from src.operations.runs import (
    PipelineRunStore,
    OperationalConflictError,
)

from src.operations.tasks import TaskAttemptStore
from src.operations.completion import RunCompletionStore


class TrackedPipeline:

    def __init__(self, db=None):

        self.db = db if db is not None else OpsDatabase()

    def begin_run(
        self,
        pipeline_key,
        pipeline_name,
        external_run_id,
        trigger_type="MANUAL",
        description=None,
        window_start=None,
        window_end=None,
    ):

        with self.db.transaction() as conn:

            store = PipelineRunStore(conn)

            store.register_pipeline(
                pipeline_key=pipeline_key,
                pipeline_name=pipeline_name,
                description=description,
            )

            run, created = store.create_run(
                pipeline_key=pipeline_key,
                idempotency_key=external_run_id,
                trigger_type=trigger_type,
                external_run_id=external_run_id,
                window_start=window_start,
                window_end=window_end,
            )

            run_id = run["run_id"]

            if run["status"] == "QUEUED":

                store.start_run(run_id)

            elif run["status"] not in {
                "RUNNING",
                "SUCCEEDED",
            }:

                raise OperationalConflictError(
                    "Existing pipeline run cannot be resumed."
                )

            return run_id

    def execute_task(
        self,
        run_id,
        task_key,
        attempt_number,
        action,
    ):

        if not callable(action):

            raise TypeError("Task action must be callable.")

        with self.db.transaction() as conn:

            store = TaskAttemptStore(conn)

            attempt, created = store.start_attempt(
                run_id=run_id,
                task_key=task_key,
                attempt_number=attempt_number,
            )

            attempt_id = attempt["task_attempt_id"]

            if not created:

                if attempt["status"] == "SUCCEEDED":

                    return False

                raise OperationalConflictError(
                    "Existing attempt cannot be executed again."
                )

        try:

            action()

        except Exception as exc:

            error_type = type(exc).__name__

            with self.db.transaction() as conn:

                store = TaskAttemptStore(conn)

                store.finish_attempt(
                    run_id=run_id,
                    task_attempt_id=attempt_id,
                    status="FAILED",
                    error_code="TASK_EXECUTION_FAILED",
                    error_message=error_type,
                )

            raise RuntimeError(
                f"Tracked task failed: {error_type}"
            ) from None

        with self.db.transaction() as conn:

            store = TaskAttemptStore(conn)

            store.finish_attempt(
                run_id=run_id,
                task_attempt_id=attempt_id,
                status="SUCCEEDED",
            )

        return True

    def finish_success(
        self,
        run_id,
        required_tasks,
        required_checks,
    ):

        with self.db.transaction() as conn:

            store = RunCompletionStore(conn)

            return store.finish_run(
                run_id=run_id,
                status="SUCCEEDED",
                required_tasks=required_tasks,
                required_checks=required_checks,
            )

    def finish_failure(
        self,
        run_id,
        error_code="PIPELINE_EXECUTION_FAILED",
    ):

        with self.db.transaction() as conn:

            store = RunCompletionStore(conn)

            return store.finish_run(
                run_id=run_id,
                status="FAILED",
                error_code=error_code,
                error_message="Pipeline execution failed.",
            )
