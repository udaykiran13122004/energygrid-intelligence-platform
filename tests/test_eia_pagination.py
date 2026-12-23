import unittest

from unittest.mock import patch

from src.settings import load_config
from src.ingestion import eia_pagination


START = "2024-07-01T01"
END = "2024-07-01T03"


class EIAPaginationTests(unittest.TestCase):

    def setUp(self):

        self.config = load_config()

        self.fetch = self.enterContext(
            patch.object(
                eia_pagination,
                "fetch_page"
            )
        )

        self.records = [
            {
                "period": f"2024-07-01T{hour:02d}",
                "respondent": "CISO",
                "respondent-name": "Synthetic region",
                "type": "D",
                "type-name": "Demand",
                "value": "30000",
                "value-units": "megawatthours"
            }
            for hour in range(1, 4)
        ]

    def page(self, total, records):

        return {
            "total": total,
            "records": records
        }

    def collect(self, **options):

        return eia_pagination.fetch_all_pages(
            "region_data",
            START,
            END,
            config=self.config,
            page_length=2,
            **options
        )

    def test_successful_multi_page_retrieval(self):

        self.fetch.side_effect = [
            self.page(3, self.records[:2]),
            self.page(3, self.records[2:])
        ]

        result = self.collect()

        self.assertEqual(result["record_count"], 3)
        self.assertEqual(result["page_count"], 2)
        self.assertEqual(result["records"], self.records)

        offsets = [
            call.kwargs["offset"]
            for call in self.fetch.call_args_list
        ]

        self.assertEqual(offsets, [0, 2])

    def test_single_page_retrieval(self):

        self.fetch.return_value = self.page(
            2, self.records[:2]
        )

        result = self.collect()

        self.assertEqual(result["page_count"], 1)
        self.assertEqual(result["record_count"], 2)

    def test_changed_source_total(self):

        self.fetch.side_effect = [
            self.page(3, self.records[:2]),
            self.page(4, self.records[2:])
        ]

        with self.assertRaisesRegex(
            eia_pagination.EIAPaginationError,
            "total changed"
        ):

            self.collect()

    def test_duplicate_across_pages(self):

        self.fetch.side_effect = [
            self.page(3, self.records[:2]),
            self.page(3, [self.records[1]])
        ]

        with self.assertRaisesRegex(
            eia_pagination.EIAPaginationError,
            "Duplicate"
        ):

            self.collect()

    def test_empty_dataset(self):

        self.fetch.return_value = self.page(0, [])

        with self.assertRaises(
            eia_pagination.EIAPaginationError
        ):

            self.collect()

    def test_incomplete_page(self):

        for batch in [[], self.records[:1]]:

            with self.subTest(batch=batch):

                self.fetch.return_value = self.page(
                    3, batch
                )

                with self.assertRaises(
                    eia_pagination.EIAPaginationError
                ):

                    self.collect()

    def test_unexpected_record_order(self):

        self.fetch.return_value = self.page(
            2,
            list(reversed(self.records[:2]))
        )

        with self.assertRaisesRegex(
            eia_pagination.EIAPaginationError,
            "ordering"
        ):

            self.collect()

    def test_maximum_record_limit(self):

        self.fetch.return_value = self.page(
            3, self.records[:2]
        )

        with self.assertRaises(
            eia_pagination.EIAPaginationError
        ):

            self.collect(max_records=2)

    def test_maximum_page_limit(self):

        self.fetch.return_value = self.page(
            3, self.records[:2]
        )

        with self.assertRaises(
            eia_pagination.EIAPaginationError
        ):

            self.collect(max_pages=1)

    def test_unexpected_schema(self):

        record = dict(self.records[0])

        del record["value"]

        self.fetch.return_value = self.page(
            1, [record]
        )

        with self.assertRaises(
            eia_pagination.EIAPaginationError
        ):

            self.collect()

    def test_invalid_observation_scope(self):

        scenarios = [
            ("value-units", "unknown"),
            ("respondent", "UNKNOWN"),
            ("period", "2024-07-02T01"),
            ("period", "invalid"),
            ("type", "UNKNOWN"),
            ("type", "")
        ]

        for field, value in scenarios:

            with self.subTest(field=field, value=value):

                record = dict(self.records[0])

                record[field] = value

                self.fetch.return_value = self.page(
                    1, [record]
                )

                with self.assertRaises(
                    eia_pagination.EIAPaginationError
                ):

                    self.collect()

    def test_fuel_observation_key(self):

        record = dict(self.records[0])

        del record["type"]

        record["fueltype"] = "SUN"

        record["type-name"] = "Solar"

        key = eia_pagination.get_record_key(
            record,
            "fuel_data",
            START,
            END,
            self.config
        )

        self.assertEqual(
            key,
            (START, "CISO", "SUN")
        )

    def test_invalid_ingestion_limits(self):

        for options in [
            {"max_records": 0},
            {"max_records": True},
            {"max_pages": 0},
            {"max_pages": -1}
        ]:

            with self.subTest(options=options):

                with self.assertRaises(ValueError):

                    self.collect(**options)

        self.fetch.assert_not_called()


if __name__ == "__main__":
    unittest.main()
