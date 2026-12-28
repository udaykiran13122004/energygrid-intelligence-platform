"""Persistent monitoring alerts and incident lifecycle."""

import json

from src.monitoring.rules import require_text
from src.monitoring.store import MonitoringConflictError


SEVERITY_RANK = {
    "WARNING": 1,
    "ERROR": 2,
    "CRITICAL": 3,
}


class AlertEngine:

    def __init__(self, conn):
        self.conn = conn

    def _lock(self, rule_key, version):

        self.conn.execute(
            """
            SELECT pg_advisory_xact_lock(
                hashtextextended(%s, 0)
            )
            """,
            (json.dumps([rule_key, version]),),
        )

    def _result(self, action, incident_id=None, alert=False):

        return {
            "action": action,
            "incident_id": incident_id,
            "alert_created": alert,
        }

    def _event(
        self,
        incident_id,
        evaluation_id,
        event_key,
        event_type,
        message,
    ):

        return self.conn.execute(
            """
            INSERT INTO monitoring.incident_events (
                incident_id,
                evaluation_id,
                event_key,
                event_type,
                message
            )
            VALUES (%s, %s, %s, %s, %s)
            RETURNING *
            """,
            (
                incident_id,
                evaluation_id,
                event_key,
                event_type,
                message,
            ),
        ).fetchone()

    def process_evaluation(self, evaluation_id):

        evaluation = self.conn.execute(
            """
            SELECT e.*, r.severity
            FROM monitoring.evaluations e
            JOIN monitoring.rules r
              ON r.rule_key = e.rule_key
             AND r.rule_version = e.rule_version
            WHERE e.evaluation_id = %s
            """,
            (evaluation_id,),
        ).fetchone()

        if evaluation is None:
            raise ValueError("Monitoring evaluation not found.")

        rule_key = evaluation["rule_key"]
        version = evaluation["rule_version"]

        self._lock(rule_key, version)

        existing = self.conn.execute(
            """
            SELECT incident_id
            FROM monitoring.incident_events
            WHERE evaluation_id = %s
            """,
            (evaluation_id,),
        ).fetchone()

        if existing is not None:

            return self._result(
                "REPLAY", existing["incident_id"]
            )

        latest = self.conn.execute(
            """
            SELECT evaluation_id
            FROM monitoring.evaluations
            WHERE rule_key = %s AND rule_version = %s
            ORDER BY
                observed_at DESC,
                recorded_at DESC,
                evaluation_id DESC
            LIMIT 1
            """,
            (rule_key, version),
        ).fetchone()

        if (
            latest["evaluation_id"]
            != evaluation["evaluation_id"]
        ):
            return self._result("STALE")

        incident = self.conn.execute(
            """
            SELECT i.*, e.observed_at AS last_observed_at
            FROM monitoring.incidents i
            JOIN monitoring.evaluations e
              ON e.evaluation_id = i.last_evaluation_id
            WHERE i.rule_key = %s
              AND i.rule_version = %s
              AND i.status IN ('OPEN', 'ACKNOWLEDGED')
            FOR UPDATE OF i
            """,
            (rule_key, version),
        ).fetchone()

        result = evaluation["result"]

        if result == "UNKNOWN":
            return self._result("NO_ACTION")

        if (
            incident is not None
            and evaluation["observed_at"]
            <= incident["last_observed_at"]
        ):
            return self._result("STALE")

        event_key = f"evaluation:{evaluation_id}"

        if result == "PASSED":

            if incident is None:
                return self._result("NO_ACTION")

            updated = self.conn.execute(
                """
                UPDATE monitoring.incidents
                SET
                    status = 'RESOLVED',
                    last_evaluation_id = %s,
                    resolved_at = GREATEST(
                        updated_at, clock_timestamp()
                    ),
                    updated_at = GREATEST(
                        updated_at, clock_timestamp()
                    )
                WHERE incident_id = %s
                RETURNING *
                """,
                (
                    evaluation_id,
                    incident["incident_id"],
                ),
            ).fetchone()

            self._event(
                updated["incident_id"],
                evaluation_id,
                event_key,
                "RESOLVED",
                f"{rule_key}: newer passing evidence.",
            )

            return self._result(
                "RESOLVED", updated["incident_id"]
            )

        if result not in {"FAILED", "ERROR"}:
            raise ValueError("Unsupported evaluation result.")

        severity = evaluation["severity"]

        if result == "ERROR" and severity == "WARNING":
            severity = "ERROR"

        opened = incident is None
        escalated = False

        if opened:

            incident = self.conn.execute(
                """
                INSERT INTO monitoring.incidents (
                    rule_key,
                    rule_version,
                    first_evaluation_id,
                    last_evaluation_id,
                    severity
                )
                VALUES (%s, %s, %s, %s, %s)
                RETURNING *
                """,
                (
                    rule_key,
                    version,
                    evaluation_id,
                    evaluation_id,
                    severity,
                ),
            ).fetchone()

        else:

            escalated = (
                SEVERITY_RANK[severity]
                > SEVERITY_RANK[incident["severity"]]
            )

            if not escalated:
                severity = incident["severity"]

            incident = self.conn.execute(
                """
                UPDATE monitoring.incidents
                SET
                    last_evaluation_id = %s,
                    occurrence_count = occurrence_count + 1,
                    severity = %s,
                    updated_at = GREATEST(
                        updated_at, clock_timestamp()
                    )
                WHERE incident_id = %s
                RETURNING *
                """,
                (
                    evaluation_id,
                    severity,
                    incident["incident_id"],
                ),
            ).fetchone()

        event_type = "OPENED" if opened else "REOBSERVED"

        message = (
            f"{rule_key}: {result}. "
            f"{evaluation['message']}"
        )

        if escalated:
            message += f" Severity escalated to {severity}."

        event = self._event(
            incident["incident_id"],
            evaluation_id,
            event_key,
            event_type,
            message,
        )

        alert_created = opened or escalated

        if alert_created:

            self.conn.execute(
                """
                INSERT INTO monitoring.alerts (
                    event_id, severity, message
                )
                VALUES (%s, %s, %s)
                """,
                (
                    event["event_id"],
                    severity,
                    message,
                ),
            )

        return self._result(
            "ESCALATED" if escalated else event_type,
            incident["incident_id"],
            alert_created,
        )

    def acknowledge(
        self,
        incident_id,
        acknowledgement_key,
        actor,
        reason,
    ):

        require_text(acknowledgement_key, "acknowledgement_key")
        require_text(actor, "actor")
        require_text(reason, "reason")

        incident = self.conn.execute(
            """
            SELECT *
            FROM monitoring.incidents
            WHERE incident_id = %s
            """,
            (incident_id,),
        ).fetchone()

        if incident is None:
            raise ValueError("Incident not found.")

        self._lock(
            incident["rule_key"],
            incident["rule_version"],
        )

        incident = self.conn.execute(
            """
            SELECT *
            FROM monitoring.incidents
            WHERE incident_id = %s
            FOR UPDATE
            """,
            (incident_id,),
        ).fetchone()

        event_key = f"ack:{acknowledgement_key}"

        message = f"Acknowledged by {actor}: {reason}"

        existing = self.conn.execute(
            """
            SELECT *
            FROM monitoring.incident_events
            WHERE incident_id = %s
              AND event_key = %s
            """,
            (incident_id, event_key),
        ).fetchone()

        if existing is not None:

            if (
                existing["message"] != message
                or existing["event_type"] != "ACKNOWLEDGED"
            ):
                raise MonitoringConflictError(
                    "Conflicting acknowledgement evidence."
                )

            return self._result("REPLAY", incident_id)

        if incident["status"] != "OPEN":

            raise MonitoringConflictError(
                "Only an open incident can be acknowledged."
            )

        self.conn.execute(
            """
            UPDATE monitoring.incidents
            SET
                status = 'ACKNOWLEDGED',
                updated_at = GREATEST(
                    updated_at, clock_timestamp()
                )
            WHERE incident_id = %s
            """,
            (incident_id,),
        )

        self._event(
            incident_id,
            None,
            event_key,
            "ACKNOWLEDGED",
            message,
        )

        return self._result(
            "ACKNOWLEDGED", incident_id
        )
