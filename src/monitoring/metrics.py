"""Persistent metric samples and rule evaluation integration."""

from uuid import UUID

from src.monitoring.measurements import utc_datetime

from src.monitoring.rules import (
    numeric_value,
    require_text,
)

from src.monitoring.store import (
    MonitoringStore,
    MonitoringConflictError,
)


class MetricStore:

    def __init__(self, conn):

        self.conn = conn

    def record(
        self,
        target_key,
        metric_key,
        evidence_key,
        value,
        unit,
        observed_at,
        source_run_id=None,
    ):

        for field, text in (
            ("target_key", target_key),
            ("metric_key", metric_key),
            ("evidence_key", evidence_key),
            ("unit", unit),
        ):
            require_text(text, field)

        value = numeric_value(value)

        observed_at = utc_datetime(
            observed_at, "observed_at"
        )

        if source_run_id is not None:
            source_run_id = UUID(str(source_run_id))

        row = self.conn.execute(
            """
            INSERT INTO monitoring.metric_samples (
                target_key,
                metric_key,
                evidence_key,
                metric_value,
                unit,
                observed_at,
                source_run_id
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (
                target_key, metric_key, evidence_key
            )
            DO NOTHING
            RETURNING *
            """,
            (
                target_key, metric_key, evidence_key,
                value, unit, observed_at, source_run_id,
            ),
        ).fetchone()

        if row is not None:
            return row, True

        row = self.conn.execute(
            """
            SELECT *
            FROM monitoring.metric_samples
            WHERE target_key = %s
              AND metric_key = %s
              AND evidence_key = %s
            """,
            (target_key, metric_key, evidence_key),
        ).fetchone()

        expected = {
            "metric_value": value,
            "unit": unit,
            "observed_at": observed_at,
            "source_run_id": source_run_id,
        }

        if any(
            row[key] != val
            for key, val in expected.items()
        ):
            raise MonitoringConflictError(
                "Conflicting metric sample evidence."
            )

        return row, False


def evaluate_measurement(
    conn,
    rule_key,
    rule_version,
    evidence_key,
    source_system,
    observed_at,
    value,
    unit,
    source_run_id=None,
):
    """Persist evaluation and valid metric in one transaction."""

    monitoring = MonitoringStore(conn)

    rule = monitoring.get_rule(
        rule_key, rule_version
    )

    evaluation, evaluation_created = (
        monitoring.evaluate_and_record(
            rule_key,
            rule_version,
            evidence_key,
            source_system,
            observed_at,
            value,
            unit,
            source_run_id,
        )
    )

    sample = None
    sample_created = False

    if evaluation["result"] in {"PASSED", "FAILED"}:

        sample, sample_created = MetricStore(conn).record(
            rule["target_key"],
            rule["settings"]["metric_key"],
            evidence_key,
            value,
            unit,
            observed_at,
            source_run_id,
        )

    return {
        "evaluation": evaluation,
        "evaluation_created": evaluation_created,
        "sample": sample,
        "sample_created": sample_created,
    }
