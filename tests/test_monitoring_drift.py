import unittest

from decimal import Decimal

from src.monitoring.drift import (
    median_volume,
    volume_deviation_pct,
    volume_absolute_difference,
    detect_schema_drift,
    schema_signature,
)


EXPECTED = [
    {
        "name": "RECORD_KEY",
        "data_type": "VARCHAR",
        "nullable": False,
    },
    {
        "name": "OBSERVATION_VALUE",
        "data_type": "FLOAT",
        "nullable": True,
    },
]


class VolumeDriftTests(unittest.TestCase):

    def test_median(self):
        self.assertEqual(
            median_volume([100, 110, 1000]),
            Decimal(110),
        )

    def test_even_median(self):
        self.assertEqual(
            median_volume([100, 102, 104, 106]),
            Decimal(103),
        )

    def test_volume_increase(self):
        self.assertEqual(
            volume_deviation_pct(150, [100, 100, 100]),
            Decimal(50),
        )

    def test_volume_decrease(self):
        self.assertEqual(
            volume_deviation_pct(50, [100, 100, 100]),
            Decimal(50),
        )

    def test_insufficient_history(self):
        self.assertIsNone(
            volume_deviation_pct(100, [100, 100])
        )

    def test_zero_baseline(self):
        self.assertIsNone(
            volume_deviation_pct(10, [0, 0, 0])
        )

        self.assertEqual(
            volume_absolute_difference(10, [0, 0, 0]),
            Decimal(10),
        )

    def test_missing_observation(self):
        self.assertIsNone(
            volume_deviation_pct(None, [100, 100, 100])
        )

    def test_invalid_history(self):
        with self.assertRaises(ValueError):
            median_volume([100, -1, 100])


class SchemaDriftTests(unittest.TestCase):

    def test_identical_schema(self):
        result = detect_schema_drift(EXPECTED, EXPECTED)
        self.assertEqual(result["difference_count"], 0)

    def test_missing_column(self):
        result = detect_schema_drift(
            EXPECTED, EXPECTED[:1]
        )
        self.assertEqual(
            result["missing_columns"],
            ["OBSERVATION_VALUE"],
        )

    def test_unexpected_column(self):

        observed = EXPECTED + [{
            "name": "UNEXPECTED",
            "data_type": "VARCHAR",
            "nullable": True,
        }]

        result = detect_schema_drift(EXPECTED, observed)

        self.assertEqual(
            result["unexpected_columns"],
            ["UNEXPECTED"],
        )

    def test_type_change(self):

        observed = [
            EXPECTED[0],
            {
                **EXPECTED[1],
                "data_type": "VARCHAR",
            },
        ]

        result = detect_schema_drift(EXPECTED, observed)

        self.assertEqual(len(result["type_changes"]), 1)
        self.assertEqual(result["difference_count"], 1)

    def test_nullability_change(self):

        observed = [
            {
                **EXPECTED[0],
                "nullable": True,
            },
            EXPECTED[1],
        ]

        result = detect_schema_drift(EXPECTED, observed)

        self.assertEqual(
            len(result["nullability_changes"]), 1
        )

    def test_column_reordering(self):

        reordered = list(reversed(EXPECTED))

        self.assertEqual(
            detect_schema_drift(
                EXPECTED, reordered
            )["difference_count"],
            0,
        )

        self.assertEqual(
            detect_schema_drift(
                EXPECTED,
                reordered,
                order_sensitive=True,
            )["difference_count"],
            1,
        )

    def test_missing_schema_measurement(self):
        self.assertIsNone(
            detect_schema_drift(EXPECTED, None)
        )

    def test_duplicate_columns_rejected(self):
        with self.assertRaises(ValueError):
            detect_schema_drift(
                EXPECTED,
                EXPECTED + [EXPECTED[0]],
            )

    def test_deterministic_signature(self):
        self.assertEqual(
            schema_signature(EXPECTED),
            schema_signature(EXPECTED),
        )

        self.assertNotEqual(
            schema_signature(EXPECTED),
            schema_signature(EXPECTED[:1]),
        )


if __name__ == "__main__":
    unittest.main()
