import os
import unittest
from datetime import UTC, datetime, timedelta
from uuid import uuid4

from src.monitoring.alerts import AlertEngine
from src.monitoring.store import (
    MonitoringConflictError,
    MonitoringStore,
)
from src.operations.db import OpsDatabase


@unittest.skipUnless(
    os.environ.get("ENERGYGRID_OPS_RUN_INTEGRATION") == "1",
    "PostgreSQL integration tests require explicit activation.",
)
class IncidentLifecycleTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):

        cls.db = OpsDatabase()

        if (
            cls.db.config.host != "127.0.0.1"
            or cls.db.config.port != 55480
            or cls.db.config.database != "energygrid_ops_test"
        ):
            raise RuntimeError("Isolated test database required.")

        health = cls.db.healthcheck()

        if (
            health["database_name"] != "energygrid_ops_test"
            or health["database_user"] != "energygrid_ops_app"
        ):
            raise RuntimeError("Unexpected database identity.")

    def fixture(self, conn):

        key = "__m13_incident_" + uuid4().hex

        store = MonitoringStore(conn)

        store.register_rule(
            key,
            1,
            key,
            "PIPELINE_SLA",
            "WARNING",
            {
                "metric_key": "runtime_seconds",
                "operator": "le",
                "threshold": 100,
                "unit": "seconds",
            },
        )

        return store, key

    def evaluation(self, store, key, sequence, value, unit="seconds"):

        observed_at = datetime(2024, 7, 1, tzinfo=UTC) + timedelta(seconds=sequence)

        row, _ = store.evaluate_and_record(
            key,
            1,
            f"evidence-{sequence}",
            "TEST",
            observed_at,
            value,
            unit,
        )

        return row["evaluation_id"]

    def test_full_incident_lifecycle(self):

        with self.db.transaction() as conn:
            store, key = self.fixture(conn)
            engine = AlertEngine(conn)

            first = self.evaluation(store, key, 1, 150)

            opened = engine.process_evaluation(first)
            self.assertEqual(opened["action"], "OPENED")
            self.assertTrue(opened["alert_created"])

            incident_id = opened["incident_id"]

            self.assertEqual(
                engine.process_evaluation(first)["action"],
                "REPLAY",
            )

            second = self.evaluation(store, key, 2, 200)

            repeated = engine.process_evaluation(second)

            self.assertEqual(repeated["action"], "REOBSERVED")
            self.assertEqual(repeated["incident_id"], incident_id)
            self.assertFalse(repeated["alert_created"])

            acknowledged = engine.acknowledge(
                incident_id,
                "ack-1",
                "test-operator",
                "Investigating fixture incident",
            )

            self.assertEqual(acknowledged["action"], "ACKNOWLEDGED")

            replay = engine.acknowledge(
                incident_id,
                "ack-1",
                "test-operator",
                "Investigating fixture incident",
            )

            self.assertEqual(replay["action"], "REPLAY")

            unknown = self.evaluation(store, key, 3, None)

            self.assertEqual(
                engine.process_evaluation(unknown)["action"],
                "NO_ACTION",
            )

            recovered = self.evaluation(store, key, 4, 50)

            self.assertEqual(
                engine.process_evaluation(recovered)["action"],
                "RESOLVED",
            )

            self.assertEqual(
                engine.process_evaluation(recovered)["action"],
                "REPLAY",
            )

            original = conn.execute(
                """
                SELECT status, occurrence_count, resolved_at
                FROM monitoring.incidents
                WHERE incident_id = %s
                """,
                (incident_id,),
            ).fetchone()

            self.assertEqual(original["status"], "RESOLVED")
            self.assertEqual(original["occurrence_count"], 2)
            self.assertIsNotNone(original["resolved_at"])

            recurrence = self.evaluation(store, key, 5, 175)

            new = engine.process_evaluation(recurrence)

            self.assertEqual(new["action"], "OPENED")
            self.assertNotEqual(new["incident_id"], incident_id)
            self.assertTrue(new["alert_created"])

            self.assertEqual(
                engine.process_evaluation(first)["incident_id"],
                incident_id,
            )

    def test_stale_evaluation_ignored(self):

        with self.db.transaction() as conn:
            store, key = self.fixture(conn)
            engine = AlertEngine(conn)

            older = self.evaluation(store, key, 1, 200)

            self.evaluation(store, key, 2, 50)

            result = engine.process_evaluation(older)

            self.assertEqual(result["action"], "STALE")

    def test_severity_escalation(self):

        with self.db.transaction() as conn:
            store, key = self.fixture(conn)
            engine = AlertEngine(conn)

            first = self.evaluation(store, key, 1, 150)

            opened = engine.process_evaluation(first)

            invalid = self.evaluation(store, key, 2, 150, unit="records")

            escalated = engine.process_evaluation(invalid)

            self.assertEqual(escalated["action"], "ESCALATED")
            self.assertTrue(escalated["alert_created"])

            self.assertEqual(
                opened["incident_id"],
                escalated["incident_id"],
            )

            incident = conn.execute(
                """
                SELECT severity
                FROM monitoring.incidents
                WHERE incident_id = %s
                """,
                (opened["incident_id"],),
            ).fetchone()

            self.assertEqual(incident["severity"], "ERROR")

            repeated = self.evaluation(store, key, 3, 300)

            result = engine.process_evaluation(repeated)

            self.assertFalse(result["alert_created"])

    def test_conflicting_acknowledgement(self):

        with self.db.transaction() as conn:
            store, key = self.fixture(conn)
            engine = AlertEngine(conn)

            first = self.evaluation(store, key, 1, 200)

            incident = engine.process_evaluation(first)

            incident_id = incident["incident_id"]

            engine.acknowledge(
                incident_id,
                "ack-1",
                "operator",
                "Initial investigation",
            )

            with self.assertRaises(MonitoringConflictError):
                engine.acknowledge(
                    incident_id,
                    "ack-1",
                    "operator",
                    "Different acknowledgement",
                )


if __name__ == "__main__":
    unittest.main()
