"""Persistent, replay-safe monitoring evidence."""

from datetime import datetime, timezone
from uuid import UUID

from psycopg.types.json import Jsonb

from src.monitoring.rules import (
    CATEGORIES,
    SEVERITIES,
    evaluate_numeric,
    normalize_settings,
    require_text,
)


class MonitoringConflictError(RuntimeError):
    """Conflicting monitoring evidence."""


class MonitoringStore:

    def __init__(self, conn):

        self.conn = conn

    def register_rule(
        self,
        rule_key,
        rule_version,
        target_key,
        category,
        severity,
        settings,
        is_enabled=True,
    ):

        require_text(rule_key, "rule_key")
        require_text(target_key, "target_key")

        if type(rule_version) is not int or rule_version < 1:
            raise ValueError("Invalid rule version.")

        if category not in CATEGORIES:
            raise ValueError("Invalid rule category.")

        if severity not in SEVERITIES:
            raise ValueError("Invalid rule severity.")

        if type(is_enabled) is not bool:
            raise ValueError("Invalid enabled flag.")

        settings = normalize_settings(settings)

        row = self.conn.execute(
            """
            INSERT INTO monitoring.rules (
                rule_key, rule_version, target_key,
                category, severity, settings, is_enabled
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (rule_key, rule_version)
            DO NOTHING
            RETURNING *
            """,
            (
                rule_key, rule_version, target_key,
                category, severity, Jsonb(settings),
                is_enabled,
            ),
        ).fetchone()

        if row is not None:
            return row, True

        row = self.get_rule(rule_key, rule_version)

        expected = {
            "target_key": target_key,
            "category": category,
            "severity": severity,
            "settings": settings,
            "is_enabled": is_enabled,
        }

        if any(row[key] != value for key, value in expected.items()):
            raise MonitoringConflictError(
                "Rule version already exists with different settings."
            )

        return row, False

    def get_rule(self, rule_key, rule_version):

        row = self.conn.execute(
            """
            SELECT *
            FROM monitoring.rules
            WHERE rule_key = %s
              AND rule_version = %s
            """,
            (rule_key, rule_version),
        ).fetchone()

        if row is None:
            raise ValueError("Monitoring rule does not exist.")

        return row

    def active_rules(self):

        return self.conn.execute(
            """
            SELECT *
            FROM (
                SELECT DISTINCT ON (rule_key) *
                FROM monitoring.rules
                ORDER BY rule_key, rule_version DESC
            ) latest
            WHERE is_enabled = TRUE
            ORDER BY rule_key
            """
        ).fetchall()

    def evaluate_and_record(
        self,
        rule_key,
        rule_version,
        evidence_key,
        source_system,
        observed_at,
        observed,
        unit,
        source_run_id=None,
    ):

        require_text(evidence_key, "evidence_key")
        require_text(source_system, "source_system")

        if (
            not isinstance(observed_at, datetime)
            or observed_at.utcoffset() is None
        ):
            raise ValueError("Timezone-aware observation required.")

        observed_at = observed_at.astimezone(timezone.utc)

        if source_run_id is not None:
            source_run_id = UUID(str(source_run_id))

        rule = self.get_rule(rule_key, rule_version)

        if not rule["is_enabled"]:
            raise ValueError("Monitoring rule is disabled.")

        outcome = evaluate_numeric(
            rule["settings"], observed, unit
        )

        row = self.conn.execute(
            """
            INSERT INTO monitoring.evaluations (
                rule_key, rule_version, evidence_key,
                source_system, source_run_id, result,
                expected_value, observed_value,
                message, observed_at
            )
            VALUES (%s, %s, %s, %s, %s,
                    %s, %s, %s, %s, %s)
            ON CONFLICT (
                rule_key, rule_version, evidence_key
            )
            DO NOTHING
            RETURNING *
            """,
            (
                rule_key, rule_version, evidence_key,
                source_system, source_run_id, outcome.result,
                Jsonb(outcome.expected),
                (
                    Jsonb(outcome.observed)
                    if outcome.observed is not None
                    else None
                ),
                outcome.message, observed_at,
            ),
        ).fetchone()

        if row is not None:
            return row, True

        row = self.conn.execute(
            """
            SELECT *
            FROM monitoring.evaluations
            WHERE rule_key = %s
              AND rule_version = %s
              AND evidence_key = %s
            """,
            (rule_key, rule_version, evidence_key),
        ).fetchone()

        expected = {
            "source_system": source_system,
            "source_run_id": source_run_id,
            "result": outcome.result,
            "expected_value": outcome.expected,
            "observed_value": outcome.observed,
            "message": outcome.message,
            "observed_at": observed_at,
        }

        if any(row[key] != value for key, value in expected.items()):
            raise MonitoringConflictError(
                "Evidence key conflicts with an existing evaluation."
            )

        return row, False
