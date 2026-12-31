"""Restricted read-only investigation evidence tools."""

import os
import re

from datetime import datetime, date
from decimal import Decimal
from uuid import UUID

from src.investigation.contracts import Evidence

from src.operations.db import OpsDatabase


MAX_ROWS = 10


def database_for(database):

    if database not in {
        "energygrid_ops",
        "energygrid_ops_test",
    }:
        raise ValueError("Unsupported evidence database.")

    previous = os.environ.get("ENERGYGRID_OPS_DATABASE")

    try:

        os.environ["ENERGYGRID_OPS_DATABASE"] = database

        db = OpsDatabase()

    finally:

        if previous is None:
            os.environ.pop("ENERGYGRID_OPS_DATABASE", None)
        else:
            os.environ["ENERGYGRID_OPS_DATABASE"] = previous

    if (
        db.config.host != "127.0.0.1"
        or db.config.port != 55480
        or db.config.database != database
    ):
        raise RuntimeError("Unexpected evidence database.")

    health = db.healthcheck()

    if (
        health["database_name"] != database
        or health["database_user"] != "energygrid_ops_app"
    ):
        raise RuntimeError("Unexpected database identity.")

    return db


def read_only(conn):

    conn.execute(
        "SET TRANSACTION ISOLATION LEVEL "
        "REPEATABLE READ READ ONLY"
    )

    conn.execute(
        "SET LOCAL statement_timeout = '10s'"
    )


def json_value(value):

    if isinstance(value, (UUID, Decimal)):
        return str(value)

    if isinstance(value, (datetime, date)):
        return value.isoformat()

    if isinstance(value, dict):

        return {
            key: json_value(item)
            for key, item in value.items()
        }

    if isinstance(value, list):

        return [
            json_value(item)
            for item in value
        ]

    return value


def source_run_from_evidence(source_system, evidence_key):

    if source_system != "POSTGRESQL_OPS_MAIN":
        return None

    match = re.fullmatch(
        r"ops-main:([0-9a-f-]{36}):[0-9a-f]{64}",
        evidence_key,
    )

    if not match:
        raise ValueError("Invalid operational evidence identity.")

    return str(UUID(match.group(1)))


def limited_rows(rows):

    return {
        "rows": json_value(list(rows[:MAX_ROWS])),
        "truncated": len(rows) > MAX_ROWS,
    }


def read_incident(incident_id):

    incident_id = str(UUID(str(incident_id)))

    db = database_for("energygrid_ops_test")

    with db.transaction() as conn:

        read_only(conn)

        row = conn.execute(
            """
            SELECT
                i.incident_id,
                i.rule_key,
                i.rule_version,
                i.status,
                i.severity,
                i.occurrence_count,
                i.opened_at,
                i.updated_at,
                i.last_evaluation_id,
                e.result,
                e.expected_value,
                e.observed_value,
                e.observed_at,
                e.source_system,
                e.evidence_key,
                r.target_key,
                r.category
            FROM monitoring.incidents i
            JOIN monitoring.evaluations e
              ON e.evaluation_id = i.last_evaluation_id
            JOIN monitoring.rules r
              ON r.rule_key = i.rule_key
             AND r.rule_version = i.rule_version
            WHERE i.incident_id = %s
            """,
            (incident_id,),
        ).fetchone()

        if row is None:
            raise ValueError("Incident not found.")

        events = conn.execute(
            """
            SELECT
                event_type,
                evaluation_id,
                occurred_at
            FROM monitoring.incident_events
            WHERE incident_id = %s
            ORDER BY occurred_at DESC, event_id DESC
            LIMIT %s
            """,
            (incident_id, MAX_ROWS + 1),
        ).fetchall()

        alerts = conn.execute(
            """
            SELECT a.severity, a.created_at
            FROM monitoring.alerts a
            JOIN monitoring.incident_events e
              ON e.event_id = a.event_id
            WHERE e.incident_id = %s
            ORDER BY a.created_at DESC
            LIMIT %s
            """,
            (incident_id, MAX_ROWS + 1),
        ).fetchall()

    source_run = source_run_from_evidence(
        row["source_system"],
        row["evidence_key"],
    )

    expected = row["expected_value"] or {}

    observed = row["observed_value"] or {}

    payload = {
        "incident_id": incident_id,
        "rule_key": row["rule_key"],
        "rule_version": row["rule_version"],
        "target_key": row["target_key"],
        "category": row["category"],
        "status": row["status"],
        "severity": row["severity"],
        "occurrence_count": row["occurrence_count"],
        "opened_at": row["opened_at"],
        "updated_at": row["updated_at"],
        "evaluation_id": row["last_evaluation_id"],
        "result": row["result"],
        "expected": {
            key: expected[key]
            for key in (
                "metric_key", "operator",
                "threshold", "unit",
            )
            if key in expected
        },
        "observed": {
            key: observed[key]
            for key in ("value", "unit")
            if key in observed
        },
        "source_system": row["source_system"],
        "source_evidence_key": row["evidence_key"],
        "operations_run_id": source_run,
    }

    return [
        Evidence.create(
            "MONITORING",
            f"incident:{incident_id}",
            json_value(payload),
            row["observed_at"],
        ),
        Evidence.create(
            "MONITORING",
            f"incident:{incident_id}:events",
            limited_rows(events),
            row["updated_at"],
        ),
        Evidence.create(
            "MONITORING",
            f"incident:{incident_id}:alerts",
            limited_rows(alerts),
            row["updated_at"],
        ),
    ]


def read_operations(incident_evidence):

    if incident_evidence.source_system != "MONITORING":
        raise ValueError("Monitoring incident evidence required.")

    incident = incident_evidence.payload

    run_id = source_run_from_evidence(
        incident["source_system"],
        incident["source_evidence_key"],
    )

    if run_id is None:
        return []

    db = database_for("energygrid_ops")

    with db.transaction() as conn:

        read_only(conn)

        now = conn.execute(
            "SELECT CURRENT_TIMESTAMP AS observed_at"
        ).fetchone()["observed_at"]

        run = conn.execute(
            """
            SELECT
                run_id,
                pipeline_key,
                trigger_type,
                status,
                logical_window_start,
                logical_window_end,
                created_at,
                started_at,
                finished_at
            FROM ops.pipeline_runs
            WHERE run_id = %s
            """,
            (run_id,),
        ).fetchone()

        if run is None:
            raise ValueError("Referenced operational run missing.")

        expected_target = (
            f"operations.{run['pipeline_key']}."
            f"{run['trigger_type'].lower()}"
        )

        if expected_target != incident["target_key"]:

            raise ValueError(
                "Operational run does not match incident target."
            )

        tasks = conn.execute(
            """
            SELECT DISTINCT ON (task_key)
                task_key,
                attempt_number,
                status,
                started_at,
                finished_at,
                records_read,
                records_written
            FROM ops.task_attempts
            WHERE run_id = %s
            ORDER BY task_key, attempt_number DESC
            LIMIT %s
            """,
            (run_id, MAX_ROWS + 1),
        ).fetchall()

        quality = conn.execute(
            """
            SELECT DISTINCT ON (check_key)
                check_key,
                attempt_number,
                result,
                severity,
                checked_at
            FROM ops.quality_checks
            WHERE run_id = %s
            ORDER BY check_key, attempt_number DESC
            LIMIT %s
            """,
            (run_id, MAX_ROWS + 1),
        ).fetchall()

        checkpoints = conn.execute(
            """
            SELECT
                stream_key,
                partition_key,
                revision,
                position -> 'version' AS position_version,
                position ->> 'next_window_start'
                    AS next_window_start,
                updated_by_run_id,
                updated_at
            FROM ops.checkpoints
            WHERE pipeline_key = %s
            ORDER BY stream_key, partition_key
            LIMIT %s
            """,
            (run["pipeline_key"], MAX_ROWS + 1),
        ).fetchall()

    reference = f"run:{run_id}"

    return [
        Evidence.create(
            "OPERATIONS",
            reference,
            json_value(dict(run)),
            now,
        ),
        Evidence.create(
            "OPERATIONS",
            reference + ":tasks",
            limited_rows(tasks),
            now,
        ),
        Evidence.create(
            "OPERATIONS",
            reference + ":quality",
            limited_rows(quality),
            now,
        ),
        Evidence.create(
            "OPERATIONS",
            reference + ":checkpoints",
            limited_rows(checkpoints),
            now,
        ),
    ]
