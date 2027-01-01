"""Monitoring rule engine regression tests."""

import os
import unittest
from datetime import UTC, datetime
from uuid import uuid4

from src.monitoring.rules import (
    evaluate_numeric,
    normalize_settings,
)
from src.monitoring.store import (
    MonitoringConflictError,
    MonitoringStore,
)
from src.operations.db import OpsDatabase

SETTINGS = {
    "metric_key": "record_count",
    "operator": "ge",
    "threshold": 100,
    "unit": "records",
}


class MonitoringRuleTests(unittest.TestCase):
    def test_exact_threshold(self):
        result = evaluate_numeric(SETTINGS, 100, "records")
        self.assertEqual(result.result, "PASSED")

    def test_above_threshold(self):
        result = evaluate_numeric(SETTINGS, 150, "records")
        self.assertEqual(result.result, "PASSED")

    def test_below_threshold(self):
        result = evaluate_numeric(SETTINGS, 99, "records")
        self.assertEqual(result.result, "FAILED")

    def test_missing_measurement(self):
        result = evaluate_numeric(SETTINGS, None, "records")
        self.assertEqual(result.result, "UNKNOWN")

    def test_incompatible_unit(self):
        result = evaluate_numeric(SETTINGS, 100, "seconds")
        self.assertEqual(result.result, "ERROR")

    def test_nonfinite_measurement(self):
        for value in [float("nan"), float("inf")]:
            result = evaluate_numeric(SETTINGS, value, "records")
            self.assertEqual(result.result, "ERROR")

    def test_boolean_measurement(self):
        result = evaluate_numeric(SETTINGS, True, "records")
        self.assertEqual(result.result, "ERROR")

    def test_invalid_operator(self):
        with self.assertRaises(ValueError):
            normalize_settings({**SETTINGS, "operator": "invalid"})

    def test_decimal_normalization(self):
        settings = normalize_settings({**SETTINGS, "threshold": "100.000"})
        self.assertEqual(settings["threshold"], "100")

    def test_maximum_threshold(self):
        settings = {**SETTINGS, "operator": "le"}
        self.assertEqual(
            evaluate_numeric(settings, 101, "records").result,
            "FAILED",
        )


@unittest.skipUnless(
    os.environ.get("ENERGYGRID_OPS_RUN_INTEGRATION") == "1",
    "PostgreSQL integration tests require explicit activation.",
)
class MonitoringStoreTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):

        cls.db = OpsDatabase()

        if (
            cls.db.config.database != "energygrid_ops_test"
            or cls.db.config.host != "127.0.0.1"
            or cls.db.config.port != 55480
        ):
            raise RuntimeError("Isolated test database required.")

        health = cls.db.healthcheck()

        if (
            health["database_name"] != "energygrid_ops_test"
            or health["database_user"] != "energygrid_ops_app"
        ):
            raise RuntimeError("Unexpected database identity.")

    def test_rule_and_evaluation_replay(self):

        key = "__m13_test_" + uuid4().hex
        observed_at = datetime.now(UTC)

        with self.db.transaction() as conn:
            store = MonitoringStore(conn)

            args = (
                key,
                1,
                "fixture.dataset",
                "COMPLETENESS",
                "ERROR",
                SETTINGS,
            )

            rule, created = store.register_rule(*args)

            self.assertTrue(created)

            _, created = store.register_rule(*args)

            self.assertFalse(created)

            with self.assertRaises(MonitoringConflictError):
                store.register_rule(
                    key,
                    1,
                    "fixture.dataset",
                    "COMPLETENESS",
                    "CRITICAL",
                    SETTINGS,
                )

            args = (
                key,
                1,
                "fixture-evidence",
                "TEST",
                observed_at,
                100,
                "records",
            )

            first, created = store.evaluate_and_record(*args)

            self.assertTrue(created)
            self.assertEqual(first["result"], "PASSED")

            replay, created = store.evaluate_and_record(*args)

            self.assertFalse(created)

            self.assertEqual(
                first["evaluation_id"],
                replay["evaluation_id"],
            )

            with self.assertRaises(MonitoringConflictError):
                store.evaluate_and_record(
                    key,
                    1,
                    "fixture-evidence",
                    "TEST",
                    observed_at,
                    50,
                    "records",
                )

        with self.db.transaction() as conn:
            row = conn.execute(
                """
                SELECT COUNT(*) AS total
                FROM monitoring.evaluations
                WHERE rule_key = %s
                """,
                (key,),
            ).fetchone()

            self.assertEqual(row["total"], 1)

    def test_latest_disabled_rule(self):

        key = "__m13_disabled_" + uuid4().hex

        with self.db.transaction() as conn:
            store = MonitoringStore(conn)

            store.register_rule(
                key,
                1,
                "fixture.dataset",
                "VOLUME",
                "WARNING",
                SETTINGS,
            )

            store.register_rule(
                key,
                2,
                "fixture.dataset",
                "VOLUME",
                "WARNING",
                SETTINGS,
                is_enabled=False,
            )

            self.assertNotIn(
                key,
                [row["rule_key"] for row in store.active_rules()],
            )


if __name__ == "__main__":
    unittest.main()
