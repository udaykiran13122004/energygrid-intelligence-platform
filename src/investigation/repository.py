"""Transactional persistence for bounded incident investigations."""

import re

from psycopg.types.json import Jsonb

from src.investigation.contracts import (
    canonical_json,
    require_text,
    sha256_json,
    validate_report,
)
from src.operations.db import OpsDatabase


class InvestigationRepositoryError(RuntimeError):
    """Base exception for investigation persistence errors."""


class InvestigationConflictError(InvestigationRepositoryError):
    """Raised when an idempotent request conflicts with existing data."""


class InvestigationStateError(InvestigationRepositoryError):
    """Raised when an operation violates the case lifecycle."""


class InvestigationBudgetError(InvestigationRepositoryError):
    """Raised when an investigation call budget is exhausted."""


class InvestigationRepository:
    """Persist investigation cases, evidence, steps and reports."""

    def __init__(self, database=None):
        self.database = database or OpsDatabase()

    @staticmethod
    def _one(conn, query, params, message):
        row = conn.execute(query, params).fetchone()

        if row is None:
            raise InvestigationStateError(message)

        return row

    def create_case(
        self,
        incident_id,
        trigger_evaluation_id,
        request_key,
        workflow_version,
        model_provider,
        model_name,
        max_tool_calls=12,
        max_model_calls=4,
    ):
        """Create an idempotent case after verifying its incident/evaluation."""

        require_text(request_key, "request_key", 200)
        require_text(model_provider, "model_provider", 100)
        require_text(model_name, "model_name", 128)

        with self.database.transaction() as conn:
            relationship = conn.execute(
                """
                SELECT 1
                FROM monitoring.incidents AS i
                JOIN monitoring.evaluations AS e
                  ON e.evaluation_id = %s
                 AND e.rule_key = i.rule_key
                 AND e.rule_version = i.rule_version
                WHERE i.incident_id = %s
                  AND (
                      e.evaluation_id IN (
                          i.first_evaluation_id,
                          i.last_evaluation_id
                      )
                      OR EXISTS (
                          SELECT 1
                          FROM monitoring.incident_events AS ie
                          WHERE ie.incident_id = i.incident_id
                            AND ie.evaluation_id = e.evaluation_id
                      )
                  )
                """,
                (trigger_evaluation_id, incident_id),
            ).fetchone()

            if relationship is None:
                raise ValueError("Trigger evaluation does not belong to the incident.")

            row = conn.execute(
                """
                INSERT INTO investigation.cases (
                    incident_id,
                    trigger_evaluation_id,
                    request_key,
                    workflow_version,
                    model_provider,
                    model_name,
                    max_tool_calls,
                    max_model_calls
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (incident_id, request_key)
                DO NOTHING
                RETURNING *
                """,
                (
                    incident_id,
                    trigger_evaluation_id,
                    request_key,
                    workflow_version,
                    model_provider,
                    model_name,
                    max_tool_calls,
                    max_model_calls,
                ),
            ).fetchone()

            if row is not None:
                conn.execute(
                    """
                    INSERT INTO investigation.events (
                        case_id, event_key, event_type, message
                    )
                    VALUES (%s, %s, %s, %s)
                    """,
                    (
                        row["case_id"],
                        "case-created",
                        "CASE_CREATED",
                        "Investigation case created.",
                    ),
                )
                return row

            existing = self._one(
                conn,
                """
                SELECT *
                FROM investigation.cases
                WHERE incident_id = %s AND request_key = %s
                """,
                (incident_id, request_key),
                "Existing investigation case could not be retrieved.",
            )

            immutable = (
                "trigger_evaluation_id",
                "workflow_version",
                "model_provider",
                "model_name",
                "max_tool_calls",
                "max_model_calls",
            )

            requested = (
                trigger_evaluation_id,
                workflow_version,
                model_provider,
                model_name,
                max_tool_calls,
                max_model_calls,
            )

            if any(
                existing[key] != value
                for key, value in zip(immutable, requested, strict=True)
            ):
                raise InvestigationConflictError(
                    "Request key already exists with different configuration."
                )

            return existing

    def get_case(self, case_id):
        with self.database.transaction() as conn:
            return self._one(
                conn,
                "SELECT * FROM investigation.cases WHERE case_id = %s",
                (case_id,),
                "Investigation case not found.",
            )

    def start_case(self, case_id):
        with self.database.transaction() as conn:
            row = self._one(
                conn,
                """
                UPDATE investigation.cases
                SET status = 'RUNNING',
                    started_at = NOW()
                WHERE case_id = %s
                  AND status = 'QUEUED'
                RETURNING *
                """,
                (case_id,),
                "Case cannot be started from its current state.",
            )

            conn.execute(
                """
                INSERT INTO investigation.events (
                    case_id, event_key, event_type, message
                )
                VALUES (%s, %s, %s, %s)
                """,
                (
                    case_id,
                    "case-started",
                    "CASE_STARTED",
                    "Investigation case started.",
                ),
            )
            return row

    def create_step(
        self,
        case_id,
        step_key,
        sequence_number,
        agent_name,
    ):
        require_text(step_key, "step_key", 128)
        require_text(agent_name, "agent_name", 128)

        with self.database.transaction() as conn:
            case = self._one(
                conn,
                """
                SELECT case_id FROM investigation.cases
                WHERE case_id = %s AND status = 'RUNNING'
                """,
                (case_id,),
                "Steps can only be created for running cases.",
            )

            row = conn.execute(
                """
                INSERT INTO investigation.steps (
                    case_id, step_key, sequence_number, agent_name
                )
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (case_id, step_key)
                DO NOTHING
                RETURNING *
                """,
                (case["case_id"], step_key, sequence_number, agent_name),
            ).fetchone()

            if row is not None:
                return row

            existing = self._one(
                conn,
                """
                SELECT * FROM investigation.steps
                WHERE case_id = %s AND step_key = %s
                """,
                (case_id, step_key),
                "Existing step could not be retrieved.",
            )

            if (
                existing["sequence_number"] != sequence_number
                or existing["agent_name"] != agent_name
            ):
                raise InvestigationConflictError(
                    "Step key already exists with different configuration."
                )

            return existing

    def finish_step(
        self,
        step_id,
        output=None,
        status="SUCCEEDED",
        error_code=None,
    ):
        if status not in {"SUCCEEDED", "FAILED"}:
            raise ValueError("Invalid terminal step status.")

        if status == "FAILED":
            require_text(error_code, "error_code", 128)
        elif error_code is not None:
            raise ValueError("Successful steps cannot have an error code.")

        if output is not None:
            if not isinstance(output, dict):
                raise ValueError("Step output must be an object.")
            canonical_json(output)

        with self.database.transaction() as conn:
            return self._one(
                conn,
                """
                UPDATE investigation.steps AS st
                SET status = %s,
                    output = %s,
                    error_code = %s,
                    finished_at = NOW()
                WHERE st.step_id = %s
                  AND st.status = 'RUNNING'
                  AND EXISTS (
                      SELECT 1
                      FROM investigation.cases AS c
                      WHERE c.case_id = st.case_id
                        AND c.status = 'RUNNING'
                  )
                RETURNING st.*
                """,
                (
                    status,
                    Jsonb(output) if output is not None else None,
                    error_code,
                    step_id,
                ),
                "Step is missing or is no longer running.",
            )

    def store_evidence(self, case_id, evidence):
        """Store immutable Evidence objects; reject conflicting replays."""

        payload = evidence.payload
        payload_hash = sha256_json(payload)

        if payload_hash != evidence.payload_sha256:
            raise ValueError("Evidence payload hash mismatch.")

        with self.database.transaction() as conn:
            row = conn.execute(
                """
                INSERT INTO investigation.evidence (
                    case_id,
                    evidence_key,
                    source_system,
                    source_reference,
                    observed_at,
                    payload,
                    payload_sha256
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (case_id, evidence_key)
                DO NOTHING
                RETURNING *
                """,
                (
                    case_id,
                    evidence.evidence_key,
                    evidence.source_system,
                    evidence.source_reference,
                    evidence.observed_at,
                    Jsonb(payload),
                    payload_hash,
                ),
            ).fetchone()

            if row is not None:
                return row

            existing = self._one(
                conn,
                """
                SELECT * FROM investigation.evidence
                WHERE case_id = %s AND evidence_key = %s
                """,
                (case_id, evidence.evidence_key),
                "Existing evidence could not be retrieved.",
            )

            if (
                existing["source_system"] != evidence.source_system
                or existing["source_reference"] != evidence.source_reference
                or existing["observed_at"] != evidence.observed_at
                or existing["payload_sha256"] != payload_hash
            ):
                raise InvestigationConflictError(
                    "Evidence key already exists with different content."
                )

            return existing

    def reserve_tool_call(self, case_id):
        """Atomically consume one tool-call allowance."""

        with self.database.transaction() as conn:
            row = conn.execute(
                """
                UPDATE investigation.cases
                SET tool_calls_used = tool_calls_used + 1
                WHERE case_id = %s
                  AND status = 'RUNNING'
                  AND tool_calls_used < max_tool_calls
                RETURNING tool_calls_used
                """,
                (case_id,),
            ).fetchone()

            if row is None:
                raise InvestigationBudgetError(
                    "Tool-call budget exhausted or case not running."
                )

            return row["tool_calls_used"]

    def reserve_model_call(
        self,
        case_id,
        step_id,
        provider,
        model_name,
        request_sha256,
    ):
        """Consume model budget and create its audit row atomically."""

        require_text(provider, "provider", 100)
        require_text(model_name, "model_name", 128)

        if not re.fullmatch(r"[0-9a-f]{64}", request_sha256):
            raise ValueError("Invalid request SHA-256.")

        with self.database.transaction() as conn:
            case = conn.execute(
                """
                UPDATE investigation.cases AS c
                SET model_calls_used = model_calls_used + 1
                WHERE c.case_id = %s
                  AND c.status = 'RUNNING'
                  AND c.model_provider = %s
                  AND c.model_name = %s
                  AND c.model_calls_used < c.max_model_calls
                  AND EXISTS (
                      SELECT 1
                      FROM investigation.steps AS s
                      WHERE s.case_id = c.case_id
                        AND s.step_id = %s
                        AND s.status = 'RUNNING'
                  )
                RETURNING c.model_calls_used
                """,
                (case_id, provider, model_name, step_id),
            ).fetchone()

            if case is None:
                raise InvestigationBudgetError(
                    "Model budget exhausted or case/step not running."
                )

            return self._one(
                conn,
                """
                INSERT INTO investigation.model_calls (
                    case_id,
                    step_id,
                    call_number,
                    provider,
                    model_name,
                    request_sha256
                )
                VALUES (%s, %s, %s, %s, %s, %s)
                RETURNING *
                """,
                (
                    case_id,
                    step_id,
                    case["model_calls_used"],
                    provider,
                    model_name,
                    request_sha256,
                ),
                "Model-call audit record was not created.",
            )

    def finish_model_call(
        self,
        model_call_id,
        status,
        response_sha256=None,
        error_code=None,
        input_tokens=None,
        output_tokens=None,
    ):
        if status not in {"SUCCEEDED", "FAILED"}:
            raise ValueError("Invalid terminal model-call status.")

        if status == "SUCCEEDED":
            if (
                not isinstance(response_sha256, str)
                or not re.fullmatch(r"[0-9a-f]{64}", response_sha256)
                or error_code is not None
            ):
                raise ValueError("Invalid successful model-call result.")
        else:
            require_text(error_code, "error_code", 128)

        for token_count in (input_tokens, output_tokens):
            if token_count is not None and (
                type(token_count) is not int or token_count < 0
            ):
                raise ValueError("Invalid token count.")

        with self.database.transaction() as conn:
            return self._one(
                conn,
                """
                UPDATE investigation.model_calls AS mc
                SET status = %s,
                    response_sha256 = %s,
                    error_code = %s,
                    input_tokens = %s,
                    output_tokens = %s,
                    finished_at = NOW()
                WHERE mc.model_call_id = %s
                  AND mc.status = 'RUNNING'
                  AND EXISTS (
                      SELECT 1
                      FROM investigation.cases AS c
                      JOIN investigation.steps AS s
                        ON s.case_id = c.case_id
                      WHERE c.case_id = mc.case_id
                        AND s.step_id = mc.step_id
                        AND c.status = 'RUNNING'
                        AND s.status = 'RUNNING'
                  )
                RETURNING mc.*
                """,
                (
                    status,
                    response_sha256 if status == "SUCCEEDED" else None,
                    error_code,
                    input_tokens,
                    output_tokens,
                    model_call_id,
                ),
                "Model call is missing or already finished.",
            )

    def store_report(self, case_id, report, known_evidence):
        """Validate and store the one immutable report for a case."""

        validate_report(report, known_evidence)
        report_hash = sha256_json(report)

        with self.database.transaction() as conn:
            case = self._one(
                conn,
                """
                SELECT case_id FROM investigation.cases
                WHERE case_id = %s AND status = 'RUNNING'
                """,
                (case_id,),
                "Reports can only be stored for running cases.",
            )

            row = conn.execute(
                """
                INSERT INTO investigation.reports (
                    case_id, report, report_sha256
                )
                VALUES (%s, %s, %s)
                ON CONFLICT (case_id)
                DO NOTHING
                RETURNING *
                """,
                (case["case_id"], Jsonb(report), report_hash),
            ).fetchone()

            if row is not None:
                return row

            existing = self._one(
                conn,
                """
                SELECT * FROM investigation.reports
                WHERE case_id = %s
                """,
                (case_id,),
                "Existing report could not be retrieved.",
            )

            if existing["report_sha256"] != report_hash:
                raise InvestigationConflictError(
                    "A different report already exists for this case."
                )

            return existing

    def append_event(
        self,
        case_id,
        event_key,
        event_type,
        message,
        metadata=None,
    ):
        require_text(event_key, "event_key", 200)
        require_text(event_type, "event_type", 100)
        require_text(message, "message", 1000)

        metadata = {} if metadata is None else metadata

        if not isinstance(metadata, dict):
            raise ValueError("Event metadata must be an object.")

        canonical_json(metadata)

        with self.database.transaction() as conn:
            row = conn.execute(
                """
                INSERT INTO investigation.events (
                    case_id, event_key, event_type, message, metadata
                )
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (case_id, event_key)
                DO NOTHING
                RETURNING *
                """,
                (
                    case_id,
                    event_key,
                    event_type,
                    message,
                    Jsonb(metadata),
                ),
            ).fetchone()

            if row is not None:
                return row

            existing = self._one(
                conn,
                """
                SELECT * FROM investigation.events
                WHERE case_id = %s AND event_key = %s
                """,
                (case_id, event_key),
                "Existing event could not be retrieved.",
            )

            if (
                existing["event_type"] != event_type
                or existing["message"] != message
                or existing["metadata"] != metadata
            ):
                raise InvestigationConflictError(
                    "Event key already exists with different content."
                )

            return existing

    def finish_case(self, case_id, status, error_code=None):
        if status not in {"SUCCEEDED", "FAILED"}:
            raise ValueError("Invalid terminal case status.")

        if status == "FAILED":
            require_text(error_code, "error_code", 128)
        elif error_code is not None:
            raise ValueError("Successful cases cannot have an error code.")

        with self.database.transaction() as conn:
            if status == "SUCCEEDED":
                report = conn.execute(
                    """
                    SELECT 1 FROM investigation.reports
                    WHERE case_id = %s
                    """,
                    (case_id,),
                ).fetchone()

                if report is None:
                    raise InvestigationStateError(
                        "A successful case requires a persisted report."
                    )

                step_summary = conn.execute(
                    """
                    SELECT
                        COUNT(*) AS total_steps,
                        COUNT(*) FILTER (
                            WHERE status <> 'SUCCEEDED'
                        ) AS unsuccessful_steps
                    FROM investigation.steps
                    WHERE case_id = %s
                    """,
                    (case_id,),
                ).fetchone()

                if step_summary["total_steps"] == 0:
                    raise InvestigationStateError(
                        "A successful case requires at least one completed step."
                    )

                if step_summary["unsuccessful_steps"] > 0:
                    raise InvestigationStateError(
                        "Every investigation step must succeed before the case can succeed."
                    )

                active_model_call = conn.execute(
                    """
                    SELECT 1
                    FROM investigation.model_calls
                    WHERE case_id = %s
                      AND status = 'RUNNING'
                    LIMIT 1
                    """,
                    (case_id,),
                ).fetchone()

                if active_model_call is not None:
                    raise InvestigationStateError(
                        "Cannot succeed while model calls are running."
                    )

            row = self._one(
                conn,
                """
                UPDATE investigation.cases
                SET status = %s,
                    finished_at = NOW(),
                    error_code = %s
                WHERE case_id = %s
                  AND status = 'RUNNING'
                RETURNING *
                """,
                (status, error_code, case_id),
                "Case is missing or is no longer running.",
            )

            conn.execute(
                """
                INSERT INTO investigation.events (
                    case_id, event_key, event_type, message
                )
                VALUES (%s, %s, %s, %s)
                """,
                (
                    case_id,
                    "case-finished",
                    f"CASE_{status}",
                    f"Investigation case finished with status {status}.",
                ),
            )

            return row
