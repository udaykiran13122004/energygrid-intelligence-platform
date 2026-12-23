import unittest

from pathlib import Path
from datetime import datetime, timedelta
from unittest.mock import patch

from src.settings import (
    load_config,
    get_eia_historical_bounds
)

from src.ingestion import historical_batch


class HistoricalBatchTests(unittest.TestCase):

    def setUp(self):

        self.config = load_config()

    def test_single_window(self):

        windows = historical_batch.plan_windows(
            "2024-07-08",
            "2024-08-01",
            31
        )

        self.assertEqual(
            windows,
            [
                ("2024-07-08", "2024-08-01")
            ]
        )

    def test_multiple_nonoverlapping_windows(self):

        windows = historical_batch.plan_windows(
            "2024-07-01",
            "2024-08-01",
            7
        )

        self.assertEqual(len(windows), 5)

        self.assertEqual(
            windows[0][0],
            "2024-07-01"
        )

        self.assertEqual(
            windows[-1][1],
            "2024-08-01"
        )

        for previous, current in zip(
            windows,
            windows[1:]
        ):

            self.assertEqual(
                previous[1],
                current[0]
            )

    def test_invalid_dates(self):

        for value in [
            "2024-02-30",
            "20240701",
            "unknown",
            None
        ]:

            with self.subTest(value=value):

                with self.assertRaises(ValueError):

                    historical_batch.parse_date(value)

    def test_invalid_historical_ranges(self):

        for start, end in [
            ("2024-07-01", "2024-07-01"),
            ("2024-07-08", "2024-07-01"),
            ("2024-01-01", "2025-02-01")
        ]:

            with self.subTest(start=start, end=end):

                with self.assertRaises(ValueError):

                    historical_batch.plan_windows(
                        start,
                        end
                    )

    def test_invalid_window_sizes(self):

        for size in [0, -1, 32, True, 1.5]:

            with self.subTest(size=size):

                with self.assertRaises(ValueError):

                    historical_batch.plan_windows(
                        "2024-07-01",
                        "2024-08-01",
                        size
                    )

    def test_configuration_isolation(self):

        first = historical_batch.config_for_window(
            self.config,
            "2024-07-01",
            "2024-07-08"
        )

        second = historical_batch.config_for_window(
            self.config,
            "2024-07-08",
            "2024-08-01"
        )

        _, previous_end = get_eia_historical_bounds(first)

        next_start, _ = get_eia_historical_bounds(second)

        self.assertEqual(
            datetime.strptime(
                next_start, "%Y-%m-%dT%H"
            ) - datetime.strptime(
                previous_end, "%Y-%m-%dT%H"
            ),
            timedelta(hours=1)
        )

        self.assertEqual(
            self.config["historical_window"][
                "end_date_exclusive"
            ],
            "2024-07-08"
        )

    def test_execute_all_sources(self):

        energy = {
            "record_count": 100,
            "publication_status": "CREATED",
            "publication_path": "/synthetic/energy",
            "coverage": {
                "coverage_pct": 100.0
            }
        }

        weather = {
            "publication_status": "CREATED",
            "publication_path": "/synthetic/weather",
            "assessment": {
                "record_count": 20,
                "coverage_pct": 100.0
            }
        }

        def execute(operation, scope, action, **options):

            return (
                action(),
                Path("/synthetic/audit.json")
            )

        with (
            patch.object(
                historical_batch,
                "ingest_dataset",
                return_value=energy
            ) as energy_ingest,
            patch.object(
                historical_batch,
                "ingest_station",
                return_value=weather
            ) as weather_ingest,
            patch.object(
                historical_batch,
                "run_audited",
                side_effect=execute
            ) as audited
        ):

            results = historical_batch.execute_window(
                self.config,
                page_length=5000
            )

        self.assertEqual(len(results), 4)

        self.assertEqual(energy_ingest.call_count, 2)

        self.assertEqual(weather_ingest.call_count, 2)

        self.assertEqual(audited.call_count, 4)

        self.assertEqual(
            [
                call.args[0]
                for call in audited.call_args_list
            ],
            [
                "eia_region_data",
                "eia_fuel_data",
                "iem_weather",
                "iem_weather"
            ]
        )

        self.assertEqual(
            sum(row["record_count"] for row in results),
            240
        )

    def test_failure_stops_batch_execution(self):

        def execute(operation, scope, action, **options):

            return action(), Path("/synthetic/audit.json")

        with (
            patch.object(
                historical_batch,
                "ingest_dataset",
                side_effect=RuntimeError(
                    "Controlled extraction failure"
                )
            ) as energy_ingest,
            patch.object(
                historical_batch,
                "ingest_station"
            ) as weather_ingest,
            patch.object(
                historical_batch,
                "run_audited",
                side_effect=execute
            )
        ):

            with self.assertRaises(RuntimeError):

                historical_batch.execute_window(
                    self.config
                )

        self.assertEqual(energy_ingest.call_count, 1)

        weather_ingest.assert_not_called()


if __name__ == "__main__":
    unittest.main()
