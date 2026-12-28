"""Pipeline registration and execution lifecycle management."""

from datetime import datetime

from psycopg.types.json import Jsonb


class OperationalConflictError(RuntimeError):
    """Raised when an operation conflicts with existing metadata."""


class InvalidTransitionError(RuntimeError):
    """Raised when a pipeline state transition is invalid."""


class PipelineRunStore:

    VALID_TRIGGERS = {
        "MANUAL",
        "SCHEDULED",
        "BACKFILL",
        "REPLAY",
        "RECOVERY",
    }

    def __init__(self, conn):
        self.conn = conn

    @staticmethod
    def _require_text(value, field):

        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{field} cannot be empty.")

    def _event(
        self,
        run_id,
        event_type,
        message,
        severity="INFO",
        metadata=None
    ):

        self.conn.execute(
            """
            INSERT INTO ops.run_events (
                run_id,
                event_type,
                severity,
                message,
                metadata
            )
            VALUES (%s, %s, %s, %s, %s)
            """,
            (
                run_id,
                event_type,
                severity,
                message,
                Jsonb(metadata or {})
            )
        )

    def register_pipeline(
        self,
        pipeline_key,
        pipeline_name,
        description=None
    ):

        self._require_text(pipeline_key, "pipeline_key")
        self._require_text(pipeline_name, "pipeline_name")

        row = self.conn.execute(
            """
            INSERT INTO ops.pipeline_registry (
                pipeline_key,
                pipeline_name,
                description
            )
            VALUES (%s, %s, %s)
            ON CONFLICT (pipeline_key) DO NOTHING
            RETURNING *
            """,
            (
                pipeline_key,
                pipeline_name,
                description
            )
        ).fetchone()

        if row is not None:
            return row, True

        existing = self.conn.execute(
            """
            SELECT *
            FROM ops.pipeline_registry
            WHERE pipeline_key = %s
            """,
            (pipeline_key,)
        ).fetchone()

        if (
            existing is None
            or existing["pipeline_name"] != pipeline_name
            or existing["description"] != description
        ):
            raise OperationalConflictError(
                "Pipeline registration conflicts with existing metadata."
            )

        return existing, False

    def create_run(
        self,
        pipeline_key,
        idempotency_key,
        trigger_type="MANUAL",
        window_start=None,
        window_end=None,
        external_run_id=None,
        source_transfer_run_id=None,
        metadata=None
    ):

        self._require_text(pipeline_key, "pipeline_key")
        self._require_text(idempotency_key, "idempotency_key")

        if trigger_type not in self.VALID_TRIGGERS:
            raise ValueError("Invalid pipeline trigger type.")

        if (window_start is None) != (window_end is None):
            raise ValueError(
                "Both logical window boundaries are required."
            )

        if window_start is not None:

            for value in (window_start, window_end):
                if (
                    not isinstance(value, datetime)
                    or value.utcoffset() is None
                ):
                    raise ValueError(
                        "Logical windows require timezone-aware timestamps."
                    )

            if window_end <= window_start:
                raise ValueError("Invalid logical window.")

        payload = {} if metadata is None else metadata

        if not isinstance(payload, dict):
            raise ValueError("Run metadata must be a dictionary.")

        pipeline = self.conn.execute(
            """
            SELECT pipeline_key, is_enabled
            FROM ops.pipeline_registry
            WHERE pipeline_key = %s
            FOR UPDATE
            """,
            (pipeline_key,)
        ).fetchone()

        if pipeline is None:
            raise LookupError("Pipeline is not registered.")

        existing = self.conn.execute(
            """
            SELECT
                *,
                (
                    trigger_type = %s
                    AND logical_window_start
                        IS NOT DISTINCT FROM %s
                    AND logical_window_end
                        IS NOT DISTINCT FROM %s
                    AND external_run_id
                        IS NOT DISTINCT FROM %s
                    AND source_transfer_run_id
                        IS NOT DISTINCT FROM %s
                    AND metadata = %s
                ) AS request_matches
            FROM ops.pipeline_runs
            WHERE pipeline_key = %s
              AND idempotency_key = %s
            """,
            (
                trigger_type,
                window_start,
                window_end,
                external_run_id,
                source_transfer_run_id,
                Jsonb(payload),
                pipeline_key,
                idempotency_key
            )
        ).fetchone()

        if existing is not None:

            if not existing.pop("request_matches"):
                raise OperationalConflictError(
                    "Idempotency key belongs to a different request."
                )

            return existing, False

        if not pipeline["is_enabled"]:
            raise OperationalConflictError(
                "Pipeline is disabled."
            )

        run = self.conn.execute(
            """
            INSERT INTO ops.pipeline_runs (
                pipeline_key,
                idempotency_key,
                trigger_type,
                logical_window_start,
                logical_window_end,
                external_run_id,
                source_transfer_run_id,
                metadata
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            RETURNING *
            """,
            (
                pipeline_key,
                idempotency_key,
                trigger_type,
                window_start,
                window_end,
                external_run_id,
                source_transfer_run_id,
                Jsonb(payload)
            )
        ).fetchone()

        self._event(
            run["run_id"],
            "PIPELINE_QUEUED",
            "Pipeline run registered."
        )

        return run, True

    def get_run(self, run_id):

        return self.conn.execute(
            """
            SELECT *
            FROM ops.pipeline_runs
            WHERE run_id = %s
            """,
            (run_id,)
        ).fetchone()

    def start_run(self, run_id):

        run = self.conn.execute(
            """
            SELECT *
            FROM ops.pipeline_runs
            WHERE run_id = %s
            FOR UPDATE
            """,
            (run_id,)
        ).fetchone()

        if run is None:
            raise LookupError("Pipeline run not found.")

        if run["status"] == "RUNNING":
            return run, False

        if run["status"] != "QUEUED":
            raise InvalidTransitionError(
                f"Cannot start run from {run['status']}."
            )

        updated = self.conn.execute(
            """
            UPDATE ops.pipeline_runs
            SET
                status = 'RUNNING',
                started_at = clock_timestamp()
            WHERE run_id = %s
              AND status = 'QUEUED'
            RETURNING *
            """,
            (run_id,)
        ).fetchone()

        if updated is None:
            raise InvalidTransitionError(
                "Pipeline start transition failed."
            )

        self._event(
            run_id,
            "PIPELINE_STARTED",
            "Pipeline run started."
        )

        return updated, True
