"""Controlled monitoring failure and recovery drills."""

import os
import unittest

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone, timedelta
from threading import Barrier
from uuid import uuid4

from src.monitoring.alerts import AlertEngine

from src.monitoring.drift import (
    detect_schema_drift,
    volume_deviation_pct,
)

from src.monitoring.measurements import (
    freshness_lag_seconds,
    record_count_difference,
)

from src.monitoring.metrics import (
    MetricStore,
    evaluate_measurement,
)

from src.monitoring.store import (
    MonitoringStore,
    MonitoringConflictError,
)

from src.operations.db import OpsDatabase


@unittest.skipUnless(
    os.environ.get("ENERGYGRID_OPS_RUN_INTEGRATION") == "1",
    "PostgreSQL integration tests require explicit activation.",
)
class MonitoringFailureDrills(unittest.TestCase):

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

    def register(
        self,
        conn,
        category="COMPLETENESS",
        threshold=0,
        unit="count",
    ):

        key = "__m13_drill_" + uuid4().hex

        MonitoringStore(conn).register_rule(
            key, 1, key, category, "ERROR",
            {
                "metric_key": "measurement",
                "operator": "le",
                "threshold": threshold,
                "unit": unit,
            },
        )

        return key

    def evaluate(
        self, conn, key, sequence, value, unit="count"
    ):

        observed_at = datetime(
            2024, 7, 1, tzinfo=timezone.utc
        ) + timedelta(seconds=sequence)

        result = evaluate_measurement(
            conn, key, 1,
            f"drill-{sequence}",
            "TEST",
            observed_at,
            value,
            unit,
        )

        return result["evaluation"]["evaluation_id"]

    def test_alert_transaction_rollback(self):

        with self.db.transaction() as conn:

            key = self.register(conn)

            evaluation_id = self.evaluate(
                conn, key, 1, 5
            )

        with self.assertRaisesRegex(
            RuntimeError, "Injected transaction failure"
        ):

            with self.db.transaction() as conn:

                result = AlertEngine(conn).process_evaluation(
                    evaluation_id
                )

                self.assertTrue(result["alert_created"])

                raise RuntimeError(
                    "Injected transaction failure"
                )

        with self.db.transaction() as conn:

            count = conn.execute(
                """
                SELECT COUNT(*) AS total
                FROM monitoring.incidents
                WHERE rule_key = %s
                """,
                (key,),
            ).fetchone()

            self.assertEqual(count["total"], 0)

            recovered = AlertEngine(conn).process_evaluation(
                evaluation_id
            )

            self.assertEqual(recovered["action"], "OPENED")
            self.assertTrue(recovered["alert_created"])

    def test_metric_conflict_rolls_back_evaluation(self):

        observed_at = datetime(
            2024, 7, 1, tzinfo=timezone.utc
        )

        with self.db.transaction() as conn:

            key = self.register(conn)

            MetricStore(conn).record(
                key,
                "measurement",
                "conflict-evidence",
                10,
                "count",
                observed_at,
            )

        with self.assertRaises(MonitoringConflictError):

            with self.db.transaction() as conn:

                evaluate_measurement(
                    conn,
                    key,
                    1,
                    "conflict-evidence",
                    "TEST",
                    observed_at,
                    50,
                    "count",
                )

        with self.db.transaction() as conn:

            evaluations = conn.execute(
                """
                SELECT COUNT(*) AS total
                FROM monitoring.evaluations
                WHERE rule_key = %s
                """,
                (key,),
            ).fetchone()

            self.assertEqual(evaluations["total"], 0)

            sample = conn.execute(
                """
                SELECT metric_value
                FROM monitoring.metric_samples
                WHERE target_key = %s
                """,
                (key,),
            ).fetchone()

            self.assertEqual(sample["metric_value"], 10)

    def test_concurrent_alert_deduplication(self):

        with self.db.transaction() as conn:

            key = self.register(conn)

            evaluation = self.evaluate(
                conn, key, 1, 10
            )

        barrier = Barrier(2)

        def worker():

            barrier.wait(timeout=10)

            with self.db.transaction() as conn:

                return AlertEngine(conn).process_evaluation(
                    evaluation
                )

        with ThreadPoolExecutor(max_workers=2) as pool:

            first = pool.submit(worker)
            second = pool.submit(worker)

            results = [
                first.result(timeout=30),
                second.result(timeout=30),
            ]

        self.assertEqual(
            sorted(item["action"] for item in results),
            ["OPENED", "REPLAY"],
        )

        self.assertEqual(
            sum(item["alert_created"] for item in results),
            1,
        )

        self.assertEqual(
            results[0]["incident_id"],
            results[1]["incident_id"],
        )

        with self.db.transaction() as conn:

            row = conn.execute(
                """
                SELECT
                    COUNT(DISTINCT i.incident_id) AS incidents,
                    COUNT(a.alert_id) AS alerts
                FROM monitoring.incidents i
                JOIN monitoring.incident_events e
                  ON e.incident_id = i.incident_id
                LEFT JOIN monitoring.alerts a
                  ON a.event_id = e.event_id
                WHERE i.rule_key = %s
                """,
                (key,),
            ).fetchone()

            self.assertEqual(row["incidents"], 1)
            self.assertEqual(row["alerts"], 1)

    def test_quality_failure_and_recovery_scenarios(self):

        reference = datetime(
            2024, 7, 2, tzinfo=timezone.utc
        )

        schema = [{
            "name": "RECORD_KEY",
            "data_type": "TEXT",
            "nullable": False,
        }]

        drift = detect_schema_drift(
            schema,
            [{
                "name": "RECORD_KEY",
                "data_type": "NUMBER",
                "nullable": False,
            }],
        )

        scenarios = [
            (
                "FRESHNESS",
                3600,
                "seconds",
                freshness_lag_seconds(
                    reference - timedelta(hours=3),
                    reference,
                ),
                0,
            ),
            (
                "COMPLETENESS",
                0,
                "records",
                record_count_difference(706, 700),
                0,
            ),
            (
                "VOLUME",
                20,
                "percent",
                volume_deviation_pct(
                    200, [100, 100, 100]
                ),
                5,
            ),
            (
                "SCHEMA_DRIFT",
                0,
                "count",
                drift["difference_count"],
                0,
            ),
        ]

        for category, threshold, unit, failure, recovery in scenarios:

            with self.subTest(category=category):

                with self.db.transaction() as conn:

                    key = self.register(
                        conn, category, threshold, unit
                    )

                    failed = self.evaluate(
                        conn, key, 1, failure, unit
                    )

                    engine = AlertEngine(conn)

                    opened = engine.process_evaluation(failed)

                    self.assertEqual(opened["action"], "OPENED")

                    unknown = self.evaluate(
                        conn, key, 2, None, unit
                    )

                    self.assertEqual(
                        engine.process_evaluation(
                            unknown
                        )["action"],
                        "NO_ACTION",
                    )

                    passed = self.evaluate(
                        conn, key, 3, recovery, unit
                    )

                    resolved = engine.process_evaluation(passed)

                    self.assertEqual(
                        resolved["action"], "RESOLVED"
                    )

                    self.assertEqual(
                        resolved["incident_id"],
                        opened["incident_id"],
                    )


if __name__ == "__main__":
    unittest.main()
