import os
import json
import tempfile
import unittest

from pathlib import Path
from unittest.mock import patch

from src.settings import (
    load_config,
    get_eia_historical_bounds
)

from src.ingestion import eia_historical

from src.ingestion.eia_coverage import expected_hours

from src.ingestion.eia_pagination import EIAPaginationError
from src.ingestion.raw_storage import RawStorageError


class EIAHistoricalTests(unittest.TestCase):

    def setUp(self):

        directory = self.enterContext(
            tempfile.TemporaryDirectory()
        )

        self.root = Path(directory)

        (self.root / "raw").mkdir()

        self.enterContext(
            patch.dict(
                os.environ,
                {"ENERGYGRID_DATA_ROOT": str(self.root)}
            )
        )

        self.config = load_config()

        self.start, self.end = (
            get_eia_historical_bounds(self.config)
        )

        self.secret = "synthetic-historical-api-key"

        self.enterContext(
            patch.object(
                eia_historical,
                "read_eia_api_key",
                return_value=self.secret
            )
        )

        self.fetch = self.enterContext(
            patch.object(
                eia_historical,
                "fetch_all_pages"
            )
        )

        self.records = [
            {
                "period": hour,
                "respondent": region,
                "respondent-name": "Synthetic region",
                "type": metric,
                "type-name": "Synthetic metric",
                "value": "30000",
                "value-units": "megawatthours"
            }
            for hour in sorted(
                expected_hours(self.start, self.end)
            )
            for region in sorted(
                self.config["eia"]["respondents"]
            )
            for metric in sorted(
                self.config["eia"]["metric_types"]
            )
        ]

        self.fetch.side_effect = self.synthetic_result

    def synthetic_result(
        self,
        dataset,
        start,
        end,
        *,
        config,
        page_length=None
    ):

        length = page_length or 5000

        pages = [
            {
                "offset": offset,
                "requested_length": length,
                "record_count": len(
                    self.records[offset:offset + length]
                )
            }
            for offset in range(
                0, len(self.records), length
            )
        ]

        return {
            "dataset": dataset,
            "start": start,
            "end": end,
            "total": len(self.records),
            "record_count": len(self.records),
            "page_count": len(pages),
            "pages": pages,
            "records": self.records
        }

    def ingest(self, **options):

        return eia_historical.ingest_dataset(
            "region_data",
            config=self.config,
            **options
        )

    def test_historical_publication(self):

        result = self.ingest(page_length=1000)

        self.assertEqual(
            result["publication_status"],
            "CREATED"
        )

        self.assertEqual(result["record_count"], 1344)
        self.assertEqual(result["page_count"], 2)

        self.assertEqual(
            result["coverage"]["coverage_pct"],
            100.0
        )

        path = Path(result["publication_path"])

        manifest = json.loads(
            (path / "manifest.json").read_text()
        )

        parameters = manifest["scope"]["parameters"]

        self.assertNotIn("api_key", parameters)
        self.assertNotIn("offset", parameters)
        self.assertNotIn("length", parameters)

        self.assertNotIn(
            self.secret,
            (path / "manifest.json").read_text()
        )

    def test_page_length_independent_identity(self):

        first = self.ingest(page_length=1000)

        second = self.ingest(page_length=5000)

        self.assertEqual(first["page_count"], 2)
        self.assertEqual(second["page_count"], 1)

        self.assertEqual(
            second["publication_status"],
            "REUSED"
        )

        self.assertEqual(
            first["publication_path"],
            second["publication_path"]
        )

    def test_extraction_failure_prevents_publication(self):

        self.fetch.side_effect = EIAPaginationError(
            "Controlled extraction failure"
        )

        with self.assertRaises(EIAPaginationError):

            self.ingest()

        self.assertFalse(
            list(self.root.rglob("revision=*"))
        )

    def test_incomplete_coverage_preserved_in_raw(self):

        self.records.pop()

        result = self.ingest()

        self.assertEqual(
            result["publication_status"],
            "CREATED"
        )

        self.assertEqual(
            result["coverage"]["coverage_status"],
            "INCOMPLETE"
        )

        self.assertEqual(
            result["coverage"]["missing_observations"],
            1
        )

    def test_credential_leak_prevents_publication(self):

        self.records[0]["value"] = self.secret

        with self.assertRaises(
            RawStorageError
        ):

            self.ingest()

        self.assertFalse(
            list(self.root.rglob("revision=*"))
        )


if __name__ == "__main__":
    unittest.main()
