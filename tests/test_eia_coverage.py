import unittest

from src.settings import load_config

from src.ingestion.eia_coverage import (
    expected_hours,
    classify_value,
    assess_coverage
)


START = "2024-07-01T01"
END = "2024-07-01T02"


class EIACoverageTests(unittest.TestCase):

    def setUp(self):

        self.config = load_config()

        self.records = [
            {
                "period": hour,
                "respondent": region,
                "respondent-name": "Synthetic region",
                "type": metric,
                "type-name": "Synthetic metric",
                "value": "100",
                "value-units": "megawatthours"
            }
            for hour in sorted(expected_hours(START, END))
            for region in self.config["eia"]["respondents"]
            for metric in self.config["eia"]["metric_types"]
        ]

    def assess(self, records, dataset="region_data"):

        return assess_coverage(
            {
                "dataset": dataset,
                "start": START,
                "end": END,
                "record_count": len(records),
                "records": records
            },
            self.config
        )

    def test_expected_hour_calendar(self):

        self.assertEqual(
            expected_hours(START, END),
            {START, END}
        )

    def test_leap_day_calendar(self):

        hours = expected_hours(
            "2024-02-29T01",
            "2024-03-01T00"
        )

        self.assertEqual(len(hours), 24)

    def test_invalid_calendar_window(self):

        with self.assertRaises(ValueError):

            expected_hours(END, START)

    def test_numeric_classification(self):

        scenarios = [
            ("100", "valid"),
            ("-100", "valid"),
            ("0", "valid"),
            (None, "missing"),
            ("", "missing"),
            ("NaN", "invalid"),
            ("Infinity", "invalid"),
            ("unknown", "invalid")
        ]

        for value, expected in scenarios:

            with self.subTest(value=value):

                self.assertEqual(
                    classify_value(value),
                    expected
                )

    def test_complete_region_coverage(self):

        result = self.assess(self.records)

        self.assertEqual(
            result["coverage_status"],
            "COMPLETE"
        )

        self.assertEqual(result["expected_records"], 16)
        self.assertEqual(result["actual_records"], 16)
        self.assertEqual(result["missing_observations"], 0)
        self.assertEqual(result["coverage_pct"], 100.0)

    def test_missing_hour_detection(self):

        result = self.assess(self.records[:-1])

        self.assertEqual(
            result["coverage_status"],
            "INCOMPLETE"
        )

        self.assertEqual(result["missing_observations"], 1)

        self.assertEqual(result["coverage_pct"], 93.75)

    def test_missing_region_detection(self):

        records = [
            record for record in self.records
            if record["respondent"] == "CISO"
        ]

        result = self.assess(records)

        self.assertEqual(
            result["missing_regions"],
            ["ERCO"]
        )

        self.assertEqual(result["missing_observations"], 8)

        self.assertEqual(result["coverage_pct"], 50.0)

    def test_duplicate_observation_rejected(self):

        with self.assertRaises(ValueError):

            self.assess(
                self.records + [self.records[0]]
            )

    def test_missing_and_invalid_value_counts(self):

        records = [
            dict(record)
            for record in self.records
        ]

        records[0]["value"] = None
        records[1]["value"] = "NaN"

        result = self.assess(records)

        self.assertEqual(
            result["value_classification"],
            {
                "valid": 14,
                "missing": 1,
                "invalid": 1
            }
        )

    def test_fuel_coverage_basis(self):

        records = []

        for region in ["CISO", "ERCO"]:

            for hour in [START, END]:

                records.append({
                    "period": hour,
                    "respondent": region,
                    "respondent-name": "Synthetic region",
                    "fueltype": "SUN",
                    "type-name": "Solar",
                    "value": "100",
                    "value-units": "megawatthours"
                })

        result = self.assess(
            records,
            dataset="fuel_data"
        )

        self.assertEqual(
            result["coverage_basis"],
            "observed_region_fuel_groups"
        )

        self.assertEqual(result["expected_records"], 4)
        self.assertEqual(result["coverage_pct"], 100.0)


if __name__ == "__main__":
    unittest.main()
