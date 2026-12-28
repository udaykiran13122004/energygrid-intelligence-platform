"""Pipeline completion and operational quality gates."""

from psycopg.types.json import Jsonb

from src.operations.runs import (
    PipelineRunStore,
    OperationalConflictError,
    InvalidTransitionError,
)


class RunCompletionStore(PipelineRunStore):

    def _lock_run(self, run_id):

        row = self.conn.execute(
            """
            SELECT *
            FROM ops.pipeline_runs
            WHERE run_id = %s
            FOR UPDATE
            """,
            (run_id,)
        ).fetchone()

        if row is None:
            raise LookupError("Pipeline run not found.")

        return row

    def record_quality_check(
        self,
        run_id,
        check_key,
        result,
        severity="ERROR",
        attempt_number=1,
        expected_value=None,
        observed_value=None,
        message=None
    ):

        self._require_text(check_key, "check_key")

        if result not in {
            "PASSED", "FAILED", "WARNING", "SKIPPED"
        }:
            raise ValueError("Invalid quality check result.")

        if severity not in {"ERROR", "WARNING"}:
            raise ValueError("Invalid quality check severity.")

        if type(attempt_number) is not int or attempt_number < 1:
            raise ValueError("Invalid quality check attempt.")

        run = self._lock_run(run_id)

        expected = (
            None
            if expected_value is None
            else Jsonb(expected_value)
        )

        observed = (
            None
            if observed_value is None
            else Jsonb(observed_value)
        )

        existing = self.conn.execute(
            """
            SELECT
                *,
                (
                    result = %s
                    AND severity = %s
                    AND expected_value IS NOT DISTINCT FROM %s
                    AND observed_value IS NOT DISTINCT FROM %s
                    AND message IS NOT DISTINCT FROM %s
                ) AS request_matches
            FROM ops.quality_checks
            WHERE run_id = %s
              AND check_key = %s
              AND attempt_number = %s
            """,
            (
                result,
                severity,
                expected,
                observed,
                message,
                run_id,
                check_key,
                attempt_number
            )
        ).fetchone()

        if existing is not None:

            if not existing.pop("request_matches"):
                raise OperationalConflictError(
                    "Quality check request conflicts with existing result."
                )

            return existing, False

        if run["status"] != "RUNNING":
            raise InvalidTransitionError(
                "Quality checks require a running pipeline."
            )

        previous = self.conn.execute(
            """
            SELECT COALESCE(MAX(attempt_number), 0) AS latest
            FROM ops.quality_checks
            WHERE run_id = %s
              AND check_key = %s
            """,
            (run_id, check_key)
        ).fetchone()

        if attempt_number != previous["latest"] + 1:
            raise OperationalConflictError(
                "Quality check attempts must be sequential."
            )

        check = self.conn.execute(
            """
            INSERT INTO ops.quality_checks (
                run_id,
                check_key,
                attempt_number,
                result,
                severity,
                expected_value,
                observed_value,
                message
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            RETURNING *
            """,
            (
                run_id,
                check_key,
                attempt_number,
                result,
                severity,
                expected,
                observed,
                message
            )
        ).fetchone()

        event_severity = (
            "INFO"
            if result == "PASSED"
            else severity
        )

        self._event(
            run_id,
            "QUALITY_CHECK_RECORDED",
            f"Quality check {check_key}: {result}.",
            severity=event_severity,
            metadata={
                "check_key": check_key,
                "attempt_number": attempt_number,
                "result": result
            }
        )

        return check, True

    def _validate_success(
        self,
        run_id,
        required_tasks,
        required_checks
    ):

        if not required_tasks or not required_checks:
            raise ValueError(
                "Successful completion requires explicit "
                "task and quality check requirements."
            )

        task_rows = self.conn.execute(
            """
            SELECT DISTINCT ON (task_key)
                task_key,
                status
            FROM ops.task_attempts
            WHERE run_id = %s
            ORDER BY task_key, attempt_number DESC
            """,
            (run_id,)
        ).fetchall()

        task_statuses = {
            row["task_key"]: row["status"]
            for row in task_rows
        }

        for task_key in required_tasks:

            if task_statuses.get(task_key) != "SUCCEEDED":
                raise InvalidTransitionError(
                    f"Required task not successful: {task_key}"
                )

        if any(
            status != "SUCCEEDED"
            for status in task_statuses.values()
        ):
            raise InvalidTransitionError(
                "At least one latest task attempt is not successful."
            )

        quality_rows = self.conn.execute(
            """
            SELECT DISTINCT ON (check_key)
                check_key,
                result,
                severity
            FROM ops.quality_checks
            WHERE run_id = %s
            ORDER BY check_key, attempt_number DESC
            """,
            (run_id,)
        ).fetchall()

        quality_results = {
            row["check_key"]: row["result"]
            for row in quality_rows
        }

        for check_key in required_checks:

            if quality_results.get(check_key) != "PASSED":
                raise InvalidTransitionError(
                    f"Required quality check not passed: {check_key}"
                )

        for row in quality_rows:

            if (
                row["severity"] == "ERROR"
                and row["result"] != "PASSED"
            ):
                raise InvalidTransitionError(
                    f"Blocking quality result: {row['check_key']}"
                )

    def finish_run(
        self,
        run_id,
        status,
        required_tasks=(),
        required_checks=(),
        error_code=None,
        error_message=None
    ):

        if status not in {
            "SUCCEEDED", "FAILED", "CANCELLED"
        }:
            raise ValueError("Invalid terminal pipeline status.")

        if status == "FAILED":
            self._require_text(error_code, "error_code")

        if status == "SUCCEEDED" and (
            error_code is not None
            or error_message is not None
        ):
            raise ValueError(
                "Successful runs cannot contain failure details."
            )

        run = self._lock_run(run_id)

        if run["status"] == status:

            if (
                run["error_code"] != error_code
                or run["error_message"] != error_message
            ):
                raise OperationalConflictError(
                    "Pipeline completion parameters conflict."
                )

            return run, False

        allowed = (
            {"QUEUED", "RUNNING"}
            if status == "CANCELLED"
            else {"RUNNING"}
        )

        if run["status"] not in allowed:
            raise InvalidTransitionError(
                f"Cannot transition {run['status']} to {status}."
            )

        active = self.conn.execute(
            """
            SELECT COUNT(*) AS total
            FROM ops.task_attempts
            WHERE run_id = %s
              AND status IN ('PENDING', 'RUNNING')
            """,
            (run_id,)
        ).fetchone()["total"]

        if active:
            raise InvalidTransitionError(
                "Pipeline contains unfinished task attempts."
            )

        if status == "SUCCEEDED":

            self._validate_success(
                run_id,
                required_tasks,
                required_checks
            )

        finished = self.conn.execute(
            """
            UPDATE ops.pipeline_runs
            SET
                status = %s,
                finished_at = clock_timestamp(),
                error_code = %s,
                error_message = %s
            WHERE run_id = %s
            RETURNING *
            """,
            (
                status,
                error_code,
                error_message,
                run_id
            )
        ).fetchone()

        self._event(
            run_id,
            f"PIPELINE_{status}",
            f"Pipeline completed with status {status}.",
            severity=(
                "ERROR"
                if status == "FAILED"
                else "INFO"
            )
        )

        return finished, True
