"""Artifact registration and revision-controlled checkpoints."""

import re

from psycopg.types.json import Jsonb

from src.operations.completion import RunCompletionStore
from src.operations.runs import (
    InvalidTransitionError,
    OperationalConflictError,
)


class ArtifactCheckpointStore(RunCompletionStore):

    VALID_LAYERS = {
        "RAW",
        "BRONZE",
        "SILVER",
        "GOLD",
        "AUDIT",
    }

    def register_artifact(
        self,
        run_id,
        artifact_key,
        data_layer,
        artifact_type,
        artifact_uri,
        record_count=None,
        size_bytes=None,
        sha256_checksum=None
    ):

        for field, value in (
            ("artifact_key", artifact_key),
            ("artifact_type", artifact_type),
            ("artifact_uri", artifact_uri)
        ):
            self._require_text(value, field)

        if data_layer not in self.VALID_LAYERS:
            raise ValueError("Invalid artifact data layer.")

        for count in (record_count, size_bytes):

            if count is not None and (
                type(count) is not int or count < 0
            ):
                raise ValueError(
                    "Artifact counts must be non-negative integers."
                )

        if sha256_checksum is not None:

            if not isinstance(
                sha256_checksum, str
            ) or not re.fullmatch(
                r"[0-9a-fA-F]{64}",
                sha256_checksum
            ):
                raise ValueError("Invalid SHA-256 checksum.")

            sha256_checksum = sha256_checksum.lower()

        run = self._lock_run(run_id)

        existing = self.conn.execute(
            """
            SELECT *
            FROM ops.artifacts
            WHERE run_id = %s
              AND artifact_key = %s
            """,
            (run_id, artifact_key)
        ).fetchone()

        expected = (
            data_layer,
            artifact_type,
            artifact_uri,
            record_count,
            size_bytes,
            sha256_checksum
        )

        if existing is not None:

            actual = (
                existing["data_layer"],
                existing["artifact_type"],
                existing["artifact_uri"],
                existing["record_count"],
                existing["size_bytes"],
                existing["sha256_checksum"]
            )

            if actual != expected:
                raise OperationalConflictError(
                    "Artifact key conflicts with existing metadata."
                )

            return existing, False

        if run["status"] != "RUNNING":
            raise InvalidTransitionError(
                "New artifacts require a running pipeline."
            )

        artifact = self.conn.execute(
            """
            INSERT INTO ops.artifacts (
                run_id,
                artifact_key,
                data_layer,
                artifact_type,
                artifact_uri,
                record_count,
                size_bytes,
                sha256_checksum
            )
            VALUES (
                %s, %s, %s, %s, %s, %s, %s, %s
            )
            RETURNING *
            """,
            (
                run_id,
                artifact_key,
                data_layer,
                artifact_type,
                artifact_uri,
                record_count,
                size_bytes,
                sha256_checksum
            )
        ).fetchone()

        self._event(
            run_id,
            "ARTIFACT_REGISTERED",
            f"Artifact {artifact_key} registered.",
            metadata={
                "artifact_key": artifact_key,
                "data_layer": data_layer,
                "record_count": record_count
            }
        )

        return artifact, True

    def list_artifacts(self, run_id):

        return self.conn.execute(
            """
            SELECT *
            FROM ops.artifacts
            WHERE run_id = %s
            ORDER BY artifact_key
            """,
            (run_id,)
        ).fetchall()

    def get_checkpoint(
        self,
        pipeline_key,
        stream_key,
        partition_key="default"
    ):

        return self.conn.execute(
            """
            SELECT *
            FROM ops.checkpoints
            WHERE pipeline_key = %s
              AND stream_key = %s
              AND partition_key = %s
            """,
            (
                pipeline_key,
                stream_key,
                partition_key
            )
        ).fetchone()

    def advance_checkpoint(
        self,
        run_id,
        stream_key,
        position,
        expected_revision,
        partition_key="default"
    ):

        self._require_text(stream_key, "stream_key")
        self._require_text(partition_key, "partition_key")

        if not isinstance(position, dict) or not position:
            raise ValueError(
                "Checkpoint position must be a non-empty dictionary."
            )

        if (
            type(expected_revision) is not int
            or expected_revision < 0
        ):
            raise ValueError(
                "Expected revision must be a non-negative integer."
            )

        run = self._lock_run(run_id)

        if run["status"] != "SUCCEEDED":
            raise InvalidTransitionError(
                "Only successful runs can advance checkpoints."
            )

        pipeline_key = run["pipeline_key"]

        if expected_revision == 0:

            updated = self.conn.execute(
                """
                INSERT INTO ops.checkpoints (
                    pipeline_key,
                    stream_key,
                    partition_key,
                    position,
                    revision,
                    updated_by_run_id
                )
                VALUES (%s, %s, %s, %s, 1, %s)
                ON CONFLICT (
                    pipeline_key,
                    stream_key,
                    partition_key
                )
                DO NOTHING
                RETURNING *
                """,
                (
                    pipeline_key,
                    stream_key,
                    partition_key,
                    Jsonb(position),
                    run_id
                )
            ).fetchone()

        else:

            updated = self.conn.execute(
                """
                UPDATE ops.checkpoints
                SET
                    position = %s,
                    revision = revision + 1,
                    updated_by_run_id = %s,
                    updated_at = clock_timestamp()
                WHERE pipeline_key = %s
                  AND stream_key = %s
                  AND partition_key = %s
                  AND revision = %s
                  AND updated_by_run_id <> %s
                RETURNING *
                """,
                (
                    Jsonb(position),
                    run_id,
                    pipeline_key,
                    stream_key,
                    partition_key,
                    expected_revision,
                    run_id
                )
            ).fetchone()

        if updated is not None:

            self._event(
                run_id,
                "CHECKPOINT_ADVANCED",
                "Incremental checkpoint advanced.",
                metadata={
                    "stream_key": stream_key,
                    "partition_key": partition_key,
                    "revision": updated["revision"]
                }
            )

            return updated, True

        current = self.conn.execute(
            """
            SELECT
                *,
                (
                    updated_by_run_id = %s
                    AND position = %s
                    AND revision = %s
                ) AS request_matches
            FROM ops.checkpoints
            WHERE pipeline_key = %s
              AND stream_key = %s
              AND partition_key = %s
            """,
            (
                run_id,
                Jsonb(position),
                expected_revision + 1,
                pipeline_key,
                stream_key,
                partition_key
            )
        ).fetchone()

        if current is not None:

            if current.pop("request_matches"):
                return current, False

        raise OperationalConflictError(
            "Checkpoint revision or update request conflicts. "
            "Reload the checkpoint before processing."
        )
