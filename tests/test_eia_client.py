import json
import unittest

from unittest.mock import patch

from src.settings import load_config
from src.ingestion import eia_client


START = "2024-07-01T01"
END = "2024-07-08T00"

FAKE_KEY = "synthetic-eia-api-key"


class EIAClientTests(unittest.TestCase):

    def setUp(self):

        self.config = load_config()

    def query(self, dataset="region_data", **options):

        return eia_client.build_query(
            dataset,
            START,
            END,
            config=self.config,
            **options
        )

    def response(self, total, records):

        return json.dumps({
            "response": {
                "total": total,
                "data": records
            }
        }).encode()

    def test_region_query(self):

        endpoint, parameters = self.query()

        self.assertTrue(
            endpoint.endswith("/region-data/data/")
        )

        self.assertEqual(
            parameters["facets[type][]"],
            ["D", "DF", "NG", "TI"]
        )

        self.assertEqual(
            parameters["sort[2][column]"],
            "type"
        )

        self.assertNotIn("api_key", parameters)

    def test_fuel_query(self):

        endpoint, parameters = self.query("fuel_data")

        self.assertTrue(
            endpoint.endswith("/fuel-type-data/data/")
        )

        self.assertNotIn(
            "facets[type][]",
            parameters
        )

        self.assertEqual(
            parameters["sort[2][column]"],
            "fueltype"
        )

    def test_unsupported_dataset(self):

        with self.assertRaises(ValueError):

            self.query("unknown")

    def test_invalid_timestamps_and_ranges(self):

        scenarios = [
            ("2024-07-01", END),
            ("2024-07-01T25", END),
            ("2024-7-01T01", END),
            ("2024-02-30T01", END),
            (END, START)
        ]

        for start, end in scenarios:

            with self.subTest(start=start, end=end):

                with self.assertRaises(ValueError):

                    eia_client.build_query(
                        "region_data",
                        start,
                        end,
                        config=self.config
                    )

    def test_invalid_pagination_parameters(self):

        scenarios = [
            {"offset": -1},
            {"offset": True},
            {"length": 0},
            {"length": 5001},
            {"length": True}
        ]

        for options in scenarios:

            with self.subTest(options=options):

                with self.assertRaises(ValueError):

                    self.query(**options)

    def test_valid_response(self):

        records = [{"period": START}]

        result = eia_client.parse_response(
            self.response("100", records),
            offset=0,
            length=5
        )

        self.assertEqual(result["total"], 100)
        self.assertEqual(result["records"], records)

    def test_invalid_json(self):

        with self.assertRaises(
            eia_client.EIAResponseError
        ):

            eia_client.parse_response(
                b"invalid-json", 0, 5
            )

    def test_missing_response(self):

        with self.assertRaises(
            eia_client.EIAResponseError
        ):

            eia_client.parse_response(
                b'{"error": "Unknown error"}',
                0,
                5
            )

    def test_invalid_total(self):

        for total in [-1, "invalid", True, None, 1.5]:

            with self.subTest(total=total):

                with self.assertRaises(
                    eia_client.EIAResponseError
                ):

                    eia_client.parse_response(
                        self.response(total, []),
                        0,
                        5
                    )

    def test_invalid_record_structure(self):

        for records in [None, {}, ["invalid"]]:

            with self.subTest(records=records):

                with self.assertRaises(
                    eia_client.EIAResponseError
                ):

                    eia_client.parse_response(
                        self.response(10, records),
                        0,
                        5
                    )

    def test_page_length_exceeded(self):

        with self.assertRaises(
            eia_client.EIAResponseError
        ):

            eia_client.parse_response(
                self.response(
                    10,
                    [{}, {}, {}]
                ),
                0,
                2
            )

    def test_inconsistent_response_total(self):

        with self.assertRaises(
            eia_client.EIAResponseError
        ):

            eia_client.parse_response(
                self.response(5, [{}, {}]),
                4,
                5
            )

    def test_nonfinite_json_rejected(self):

        content = (
            b'{"response":{"total":1,'
            b'"data":[{"value":NaN}]}}'
        )

        with self.assertRaises(
            eia_client.EIAResponseError
        ):

            eia_client.parse_response(
                content, 0, 5
            )

    def test_request_credential_isolation(self):

        payload = {
            "request": {
                "api_key": FAKE_KEY
            },
            "response": {
                "total": "1",
                "data": [
                    {"period": START}
                ]
            }
        }

        with (
            patch.object(
                eia_client,
                "read_eia_api_key",
                return_value=FAKE_KEY
            ),
            patch.object(
                eia_client,
                "fetch_bytes",
                return_value=json.dumps(payload).encode()
            ) as fetch
        ):

            result = eia_client.fetch_page(
                "region_data",
                START,
                END,
                config=self.config,
                length=5
            )

        parameters = fetch.call_args.args[1]

        self.assertEqual(
            parameters["api_key"],
            FAKE_KEY
        )

        self.assertNotIn(
            FAKE_KEY,
            json.dumps(result)
        )

    def test_credential_in_records_rejected(self):

        content = self.response(
            1,
            [{"value": FAKE_KEY}]
        )

        with (
            patch.object(
                eia_client,
                "read_eia_api_key",
                return_value=FAKE_KEY
            ),
            patch.object(
                eia_client,
                "fetch_bytes",
                return_value=content
            )
        ):

            with self.assertRaises(
                eia_client.EIAResponseError
            ):

                eia_client.fetch_page(
                    "region_data",
                    START,
                    END,
                    config=self.config
                )

    def test_missing_credential_prevents_request(self):

        with (
            patch.object(
                eia_client,
                "read_eia_api_key",
                side_effect=ValueError("Missing credential")
            ),
            patch.object(
                eia_client,
                "fetch_bytes"
            ) as fetch
        ):

            with self.assertRaises(ValueError):

                eia_client.fetch_page(
                    "region_data",
                    START,
                    END,
                    config=self.config
                )

        fetch.assert_not_called()


if __name__ == "__main__":
    unittest.main()
