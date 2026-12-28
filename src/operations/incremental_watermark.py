"""Revision-aware incremental coverage management."""

from dataclasses import dataclass

from src.operations.artifacts import ArtifactCheckpointStore

from src.operations.incremental_contract import (
    PIPELINE_KEY,
    STREAM_KEY,
    PARTITION_KEY,
    IncrementalBatch,
    decode_position,
    parse_day,
    plan_next_batch,
)

from src.operations.runs import OperationalConflictError


@dataclass(frozen=True, slots=True)
class WatermarkPlan:

    batch: IncrementalBatch
    expected_revision: int
    bootstrap_start: str

    def __post_init__(self):

        if not isinstance(self.batch, IncrementalBatch):
            raise ValueError("Invalid incremental batch.")

        if (
            type(self.expected_revision) is not int
            or self.expected_revision < 0
        ):
            raise ValueError("Invalid checkpoint revision.")

        bootstrap = parse_day(self.bootstrap_start)

        if self.batch.start < bootstrap:
            raise ValueError("Batch precedes bootstrap.")

        if (
            self.expected_revision == 0
            and self.batch.start != bootstrap
        ):
            raise ValueError(
                "Initial batch must begin at bootstrap."
            )


class IncrementalWatermarkStore:

    def __init__(self, conn):

        self.conn = conn
        self.checkpoints = ArtifactCheckpointStore(conn)

    def current_checkpoint(self):

        return self.checkpoints.get_checkpoint(
            PIPELINE_KEY,
            STREAM_KEY,
            PARTITION_KEY,
        )

    def plan(self, bootstrap_start, available_end):

        checkpoint = self.current_checkpoint()

        position = None
        revision = 0

        if checkpoint is not None:

            position = checkpoint["position"]
            revision = checkpoint["revision"]

            if type(revision) is not int or revision < 1:
                raise OperationalConflictError(
                    "Invalid stored checkpoint revision."
                )

        batch = plan_next_batch(
            bootstrap_start=bootstrap_start,
            available_end=available_end,
            checkpoint_position=position,
        )

        if batch is None:
            return None

        return WatermarkPlan(
            batch=batch,
            expected_revision=revision,
            bootstrap_start=bootstrap_start,
        )

    def advance_completed_batch(self, run_id, plan):
        """Advance a verified successful batch.

        The caller must enforce all mandatory quality
        gates and use the same transaction for successful
        run finalization and checkpoint advancement.
        """

        if not isinstance(plan, WatermarkPlan):
            raise ValueError("Invalid watermark plan.")

        run = self.conn.execute(
            """
            SELECT *
            FROM ops.pipeline_runs
            WHERE run_id = %s
            FOR UPDATE
            """,
            (run_id,),
        ).fetchone()

        if run is None:
            raise OperationalConflictError(
                "Pipeline run not found."
            )

        if run["pipeline_key"] != PIPELINE_KEY:
            raise OperationalConflictError(
                "Incorrect pipeline for watermark advancement."
            )

        if run["status"] != "SUCCEEDED":
            raise OperationalConflictError(
                "Pipeline execution is not successful."
            )

        batch = plan.batch

        if (
            run["logical_window_start"] != batch.window_start
            or run["logical_window_end"] != batch.window_end
        ):
            raise OperationalConflictError(
                "Pipeline execution window does not match batch."
            )

        checkpoint = self.current_checkpoint()

        if checkpoint is None:

            if plan.expected_revision != 0:

                raise OperationalConflictError(
                    "Expected checkpoint is missing."
                )

        else:

            revision = checkpoint["revision"]
            position = checkpoint["position"]

            replay_matches = (
                revision == plan.expected_revision + 1
                and checkpoint["updated_by_run_id"] == run["run_id"]
                and position == batch.next_position
            )

            if not replay_matches:

                if revision != plan.expected_revision:

                    raise OperationalConflictError(
                        "Stale incremental watermark plan."
                    )

                if decode_position(position) != batch.start:

                    raise OperationalConflictError(
                        "Non-contiguous checkpoint advancement."
                    )

        return self.checkpoints.advance_checkpoint(
            run_id=run_id,
            stream_key=STREAM_KEY,
            position=batch.next_position,
            expected_revision=plan.expected_revision,
            partition_key=PARTITION_KEY,
        )
