import os
import tempfile
import unittest

from pathlib import Path
from unittest.mock import patch

from src.settings import load_config

from src.ingestion import weather_historical

from src.ingestion.raw_storage import verify_publication


HEADER = (
    "station,valid,lon,lat,tmpf,dwpf,"
    "relh,sknt,drct,p01i\n"
)

ROW = (
    "LAX,2024-07-01 00:53,-118.3865,"
    "33.9382,64.0,59.0,83.78,10.0,270.0,0.00\n"
)


class WeatherHistoricalTests(unittest.TestCase):

    def setUp(self):

        self.config = load_config()

    def inspect(self, *rows):

        content = (
            HEADER + "".join(rows)
        ).encode()

        return weather_historical.inspect_weather(
            content,
            "LAX",
            self.config
        )

    def test_weather_query(self):

        endpoint, parameters = (
            weather_historical.build_weather_query(
                "LAX", self.config
            )
        )

        self.assertTrue(
            endpoint.endswith("/request/asos.py")
        )

        self.assertEqual(
            parameters["network"],
            "CA_ASOS"
        )

        self.assertEqual(parameters["tz"], "Etc/UTC")
        self.assertEqual(parameters["day1"], 1)
        self.assertEqual(parameters["day2"], 8)

    def test_unknown_station_rejected(self):

        with self.assertRaises(ValueError):

            weather_historical.build_weather_query(
                "UNKNOWN",
                self.config
            )

    def test_valid_weather_observation(self):

        result = self.inspect(ROW)

        self.assertEqual(result["record_count"], 1)
        self.assertEqual(result["expected_hours"], 168)
        self.assertEqual(result["observed_hours"], 1)
        self.assertEqual(result["missing_hours"], 167)

        self.assertEqual(
            result["field_profile"]["tmpf"]["valid"],
            1
        )

    def test_temporal_boundaries(self):

        first = ROW.replace(
            "2024-07-01 00:53",
            "2024-07-01 00:00"
        )

        last = ROW.replace(
            "2024-07-01 00:53",
            "2024-07-07 23:59"
        )

        result = self.inspect(first, last)

        self.assertEqual(result["observed_hours"], 2)

        outside = ROW.replace(
            "2024-07-01 00:53",
            "2024-07-08 00:00"
        )

        with self.assertRaises(
            weather_historical.WeatherResponseError
        ):

            self.inspect(outside)

    def test_wrong_station_rejected(self):

        with self.assertRaises(
            weather_historical.WeatherResponseError
        ):

            self.inspect(
                ROW.replace("LAX", "DFW")
            )

    def test_unexpected_schema_rejected(self):

        with self.assertRaises(
            weather_historical.WeatherResponseError
        ):

            weather_historical.inspect_weather(
                b"station,valid\nLAX,2024-07-01 00:53\n",
                "LAX",
                self.config
            )

    def test_empty_weather_response_rejected(self):

        with self.assertRaises(
            weather_historical.WeatherResponseError
        ):

            self.inspect()

    def test_malformed_weather_response_rejected(self):

        scenarios = [
            b"\xff",
            (HEADER + "LAX,2024-07-01 00:53\n").encode(),
            (HEADER + ROW.strip() + ",extra\n").encode()
        ]

        for content in scenarios:

            with self.subTest(content=content):

                with self.assertRaises(
                    weather_historical.WeatherResponseError
                ):

                    weather_historical.inspect_weather(
                        content,
                        "LAX",
                        self.config
                    )

    def test_duplicate_and_conflicting_observations(self):

        revised = ROW.replace(
            ",64.0,",
            ",65.0,"
        )

        result = self.inspect(
            ROW,
            ROW,
            revised
        )

        self.assertEqual(result["record_count"], 3)

        self.assertEqual(result["duplicate_timestamps"], 2)

        self.assertEqual(result["conflicting_observations"], 1)

        self.assertEqual(result["observed_hours"], 1)

    def test_missing_and_trace_values(self):

        row = ROW.replace(
            ",270.0,0.00",
            ",M,T"
        )

        result = self.inspect(row)

        self.assertEqual(
            result["field_profile"]["drct"]["missing"],
            1
        )

        self.assertEqual(
            result["field_profile"]["p01i"]["trace"],
            1
        )

        settings = self.config["weather"]["historical"]

        self.assertEqual(
            weather_historical.classify_weather_value(
                "tmpf",
                "T",
                settings
            ),
            "invalid"
        )

    def test_weather_publication_and_idempotency(self):

        content = (HEADER + ROW).encode()

        with tempfile.TemporaryDirectory() as directory:

            root = Path(directory)

            (root / "raw").mkdir()

            with (
                patch.dict(
                    os.environ,
                    {"ENERGYGRID_DATA_ROOT": str(root)}
                ),
                patch.object(
                    weather_historical,
                    "fetch_bytes",
                    return_value=content
                )
            ):

                first = weather_historical.ingest_station(
                    "LAX",
                    self.config
                )

                second = weather_historical.ingest_station(
                    "LAX",
                    self.config
                )

                self.assertEqual(
                    first["publication_status"],
                    "CREATED"
                )

                self.assertEqual(
                    second["publication_status"],
                    "REUSED"
                )

                self.assertEqual(
                    first["publication_path"],
                    second["publication_path"]
                )

                path = Path(
                    first["publication_path"]
                )

                self.assertEqual(
                    (path / "observations.csv").read_bytes(),
                    content
                )

                manifest = verify_publication(path)

                self.assertEqual(
                    manifest["scope"]["mapping_type"],
                    "geographic_proxy"
                )

    def test_invalid_response_prevents_publication(self):

        with tempfile.TemporaryDirectory() as directory:

            root = Path(directory)

            (root / "raw").mkdir()

            with (
                patch.dict(
                    os.environ,
                    {"ENERGYGRID_DATA_ROOT": str(root)}
                ),
                patch.object(
                    weather_historical,
                    "fetch_bytes",
                    return_value=b"invalid-response"
                )
            ):

                with self.assertRaises(
                    weather_historical.WeatherResponseError
                ):

                    weather_historical.ingest_station(
                        "LAX",
                        self.config
                    )

            self.assertFalse(
                list(root.rglob("revision=*"))
            )


if __name__ == "__main__":
    unittest.main()
