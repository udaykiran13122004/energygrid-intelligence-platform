"""Synchronize real monitoring violations to persistent alerts."""

from src.monitoring.alerts import AlertEngine
from src.operations.db import OpsDatabase


RULE_KEY = (
    "operations.energygrid_incremental_pipeline."
    "manual.execution_seconds"
)


def main():

    db = OpsDatabase()

    if (
        db.config.host != "127.0.0.1"
        or db.config.port != 55480
        or db.config.database != "energygrid_ops_test"
    ):
        raise RuntimeError("Isolated test database required.")

    health = db.healthcheck()

    if (
        health["database_name"] != "energygrid_ops_test"
        or health["database_user"] != "energygrid_ops_app"
    ):
        raise RuntimeError("Unexpected database identity.")

    with db.transaction() as conn:

        evaluation = conn.execute(
            """
            SELECT *
            FROM monitoring.evaluations
            WHERE rule_key = %s
              AND source_system = 'POSTGRESQL_OPS_MAIN'
            ORDER BY observed_at DESC,
                     recorded_at DESC,
                     evaluation_id DESC
            LIMIT 1
            """,
            (RULE_KEY,),
        ).fetchone()

        if evaluation is None:
            raise RuntimeError("Real operational evidence missing.")

        evaluation_id = evaluation["evaluation_id"]

        result = AlertEngine(conn).process_evaluation(
            evaluation_id
        )

    print("===== REAL MONITORING ALERT =====")
    print("Rule:", RULE_KEY)
    print("Evaluation:", evaluation_id)
    print("Quality result:", evaluation["result"])
    print("Expected:", evaluation["expected_value"])
    print("Observed:", evaluation["observed_value"])
    print("Action:", result["action"])
    print("Incident:", result["incident_id"])
    print("Alert created:", result["alert_created"])

    if result["incident_id"] is None:
        raise RuntimeError("Expected incident not found.")

    with db.transaction() as conn:

        replay = AlertEngine(conn).process_evaluation(
            evaluation_id
        )

        if (
            replay["action"] != "REPLAY"
            or replay["alert_created"]
            or replay["incident_id"] != result["incident_id"]
        ):
            raise RuntimeError("Alert replay mismatch.")

        incident = conn.execute(
            """
            SELECT *
            FROM monitoring.incidents
            WHERE incident_id = %s
            """,
            (result["incident_id"],),
        ).fetchone()

        counts = conn.execute(
            """
            SELECT
                COUNT(*) AS event_count,
                COUNT(a.alert_id) AS alert_count
            FROM monitoring.incident_events e
            LEFT JOIN monitoring.alerts a
              ON a.event_id = e.event_id
            WHERE e.incident_id = %s
            """,
            (incident["incident_id"],),
        ).fetchone()

    print("\n===== INCIDENT EVIDENCE =====")
    print("Severity:", incident["severity"])
    print("Status:", incident["status"])
    print("Occurrence count:", incident["occurrence_count"])
    print("Incident events:", counts["event_count"])
    print("Alerts:", counts["alert_count"])
    print("Replay action:", replay["action"])
    print("Replay alert created:", replay["alert_created"])

    if counts["alert_count"] != 1:
        raise RuntimeError("Unexpected alert count.")

    print("FINAL STATUS: PASSED")


if __name__ == "__main__":
    main()
