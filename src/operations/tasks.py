"""Task execution tracking and retry lifecycle management."""

from src.operations.runs import (
    InvalidTransitionError,
    OperationalConflictError,
)


class TaskAttemptStore:

    def __init__(self, conn):
        self.conn = conn

    def _lock_run(self, run_id):

        run = self.conn.execute(
            """
            SELECT run_id, status
            FROM ops.pipeline_runs
            WHERE run_id = %s
            FOR UPDATE
            """,
            (run_id,)
        ).fetchone()

        if run is None:
            raise LookupError("Pipeline run not found.")

        return run

    def _event(
        self,
        run_id,
        task_attempt_id,
        event_type,
        message,
        severity="INFO"
    ):

        self.conn.execute(
            """
            INSERT INTO ops.run_events (
                run_id,
                task_attempt_id,
                event_type,
                severity,
                message
            )
            VALUES (%s, %s, %s, %s, %s)
            """,
            (
                run_id,
                task_attempt_id,
                event_type,
                severity,
                message
            )
        )

    def start_attempt(
        self,
        run_id,
        task_key,
        attempt_number
    ):

        if not isinstance(task_key, str) or not task_key.strip():
            raise ValueError("Task key cannot be empty.")

        if type(attempt_number) is not int or attempt_number < 1:
            raise ValueError(
                "Attempt number must be a positive integer."
            )

        run = self._lock_run(run_id)

        existing = self.conn.execute(
            """
            SELECT *
            FROM ops.task_attempts
            WHERE run_id = %s
              AND task_key = %s
              AND attempt_number = %s
            """,
            (
                run_id,
                task_key,
                attempt_number
            )
        ).fetchone()

        if existing is not None:
            return existing, False

        if run["status"] != "RUNNING":
            raise InvalidTransitionError(
                "Tasks require a running pipeline."
            )

        previous = self.conn.execute(
            """
            SELECT attempt_number, status
            FROM ops.task_attempts
            WHERE run_id = %s
              AND task_key = %s
            ORDER BY attempt_number DESC
            LIMIT 1
            """,
            (
                run_id,
                task_key
            )
        ).fetchone()

        if previous is None:

            if attempt_number != 1:
                raise OperationalConflictError(
                    "First task attempt must be attempt 1."
                )

        else:

            if attempt_number != previous["attempt_number"] + 1:
                raise OperationalConflictError(
                    "Task attempts must be sequential."
                )

            if previous["status"] != "FAILED":
                raise InvalidTransitionError(
                    "Only failed task attempts can be retried."
                )

        attempt = self.conn.execute(
            """
            INSERT INTO ops.task_attempts (
                run_id,
                task_key,
                attempt_number,
                status,
                started_at
            )
            VALUES (
                %s, %s, %s, 'RUNNING', clock_timestamp()
            )
            RETURNING *
            """,
            (
                run_id,
                task_key,
                attempt_number
            )
        ).fetchone()

        self._event(
            run_id,
            attempt["task_attempt_id"],
            "TASK_STARTED",
            f"Task {task_key} attempt {attempt_number} started."
        )

        return attempt, True

    def finish_attempt(
        self,
        run_id,
        task_attempt_id,
        status,
        records_read=None,
        records_written=None,
        error_code=None,
        error_message=None
    ):

        if status not in {"SUCCEEDED", "FAILED"}:
            raise ValueError("Invalid task completion status.")

        for count in (records_read, records_written):

            if count is not None and (
                type(count) is not int or count < 0
            ):
                raise ValueError(
                    "Record counts must be non-negative integers."
                )

        if status == "FAILED" and (
            not isinstance(error_code, str)
            or not error_code.strip()
        ):
            raise ValueError(
                "Failed tasks require an error code."
            )

        if status == "SUCCEEDED" and (
            error_code is not None
            or error_message is not None
        ):
            raise ValueError(
                "Successful tasks cannot contain failure details."
            )

        run = self._lock_run(run_id)

        attempt = self.conn.execute(
            """
            SELECT *
            FROM ops.task_attempts
            WHERE run_id = %s
              AND task_attempt_id = %s
            FOR UPDATE
            """,
            (
                run_id,
                task_attempt_id
            )
        ).fetchone()

        if attempt is None:
            raise LookupError("Task attempt not found.")

        if attempt["status"] == status:

            expected = (
                records_read,
                records_written,
                error_code,
                error_message
            )

            actual = (
                attempt["records_read"],
                attempt["records_written"],
                attempt["error_code"],
                attempt["error_message"]
            )

            if actual != expected:
                raise OperationalConflictError(
                    "Task completion parameters conflict."
                )

            return attempt, False

        if run["status"] != "RUNNING":
            raise InvalidTransitionError(
                "Pipeline is not running."
            )

        if attempt["status"] != "RUNNING":
            raise InvalidTransitionError(
                "Only running task attempts can be completed."
            )

        updated = self.conn.execute(
            """
            UPDATE ops.task_attempts
            SET
                status = %s,
                finished_at = clock_timestamp(),
                records_read = %s,
                records_written = %s,
                error_code = %s,
                error_message = %s
            WHERE run_id = %s
              AND task_attempt_id = %s
              AND status = 'RUNNING'
            RETURNING *
            """,
            (
                status,
                records_read,
                records_written,
                error_code,
                error_message,
                run_id,
                task_attempt_id
            )
        ).fetchone()

        if updated is None:
            raise InvalidTransitionError(
                "Task completion transition failed."
            )

        self._event(
            run_id,
            task_attempt_id,
            f"TASK_{status}",
            f"Task {attempt['task_key']} attempt "
            f"{attempt['attempt_number']} completed: {status}.",
            severity="ERROR" if status == "FAILED" else "INFO"
        )

        return updated, True

    def list_attempts(self, run_id):

        return self.conn.execute(
            """
            SELECT *
            FROM ops.task_attempts
            WHERE run_id = %s
            ORDER BY task_key, attempt_number
            """,
            (run_id,)
        ).fetchall()
