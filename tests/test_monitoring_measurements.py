import os
import unittest
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import uuid4

from src.monitoring.measurements import (
    freshness_lag_seconds,
    record_count_difference,
    record_count_ratio_pct,
)
from src.monitoring.metrics import (
    MetricStore,
    evaluate_measurement,
)
from src.monitoring.store import (
    MonitoringConflictError,
    MonitoringStore,
)
from src.operations.db import OpsDatabase


class MeasurementTests(unittest.TestCase):
    def setUp(self):
        self.reference = datetime(2024, 7, 2, tzinfo=UTC)

    def test_historical_window_freshness(self):
        latest = self.reference - timedelta(hours=1)
        self.assertEqual(
            freshness_lag_seconds(latest, self.reference),
            Decimal(3600),
        )

    def test_freshness_fractional_seconds(self):
        latest = self.reference - timedelta(seconds=1, microseconds=500000)
        self.assertEqual(
            freshness_lag_seconds(latest, self.reference),
            Decimal("1.5"),
        )

    def test_missing_observation(self):
        self.assertIsNone(freshness_lag_seconds(None, self.reference))

    def test_future_observation(self):
        with self.assertRaises(ValueError):
            freshness_lag_seconds(
                self.reference + timedelta(seconds=1),
                self.reference,
            )

    def test_naive_datetime_rejected(self):
        with self.assertRaises(ValueError):
            freshness_lag_seconds(
                datetime(2024, 7, 1),
                self.reference,
            )

    def test_complete_dataset(self):
        self.assertEqual(record_count_difference(706, 706), 0)

    def test_missing_records(self):
        self.assertEqual(record_count_difference(706, 700), 6)

    def test_unexpected_records(self):
        self.assertEqual(record_count_difference(706, 712), 6)

    def test_missing_measurement(self):
        self.assertIsNone(record_count_difference(706, None))

    def test_negative_count_rejected(self):
        with self.assertRaises(ValueError):
            record_count_difference(706, -1)

    def test_ratio_over_100(self):
        self.assertEqual(
            record_count_ratio_pct(100, 110),
            Decimal(110),
        )

    def test_zero_expected_ratio(self):
        self.assertIsNone(record_count_ratio_pct(0, 0))
        self.assertEqual(record_count_difference(0, 0), 0)


@unittest.skipUnless(
    os.environ.get("ENERGYGRID_OPS_RUN_INTEGRATION") == "1",
    "PostgreSQL integration tests require explicit activation.",
)
class MetricIntegrationTests(unittest.TestCase):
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

    def test_metric_and_evaluation_replay(self):

        rule_key = "__m13_metric_" + uuid4().hex
        target = rule_key
        observed_at = datetime.now(UTC)

        settings = {
            "metric_key": "record_count_difference",
            "operator": "eq",
            "threshold": 0,
            "unit": "records",
        }

        with self.db.transaction() as conn:
            MonitoringStore(conn).register_rule(
                rule_key,
                1,
                target,
                "COMPLETENESS",
                "ERROR",
                settings,
            )

            args = (
                conn,
                rule_key,
                1,
                "fixture-evidence",
                "TEST",
                observed_at,
                0,
                "records",
            )

            first = evaluate_measurement(*args)

            self.assertTrue(first["sample_created"])
            self.assertTrue(first["evaluation_created"])

            replay = evaluate_measurement(*args)

            self.assertFalse(replay["sample_created"])
            self.assertFalse(replay["evaluation_created"])

            self.assertEqual(
                first["sample"]["sample_id"],
                replay["sample"]["sample_id"],
            )

            unknown = evaluate_measurement(
                conn,
                rule_key,
                1,
                "missing-evidence",
                "TEST",
                observed_at,
                None,
                "records",
            )

            self.assertEqual(unknown["evaluation"]["result"], "UNKNOWN")

            self.assertIsNone(unknown["sample"])

            with self.assertRaises(MonitoringConflictError):
                MetricStore(conn).record(
                    target,
                    "record_count_difference",
                    "fixture-evidence",
                    7,
                    "records",
                    observed_at,
                )

        with self.db.transaction() as conn:
            row = conn.execute(
                """
                SELECT COUNT(*) AS total
                FROM monitoring.metric_samples
                WHERE target_key = %s
                """,
                (target,),
            ).fetchone()

            self.assertEqual(row["total"], 1)


if __name__ == "__main__":
    unittest.main()
