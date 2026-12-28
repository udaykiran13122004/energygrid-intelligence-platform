"""Historical extraction validation tests."""

import copy
import tempfile
import unittest

from pathlib import Path
from uuid import uuid4

from src.operations.historical_context import (
    historical_run_context,
)

from src.operations.historical_tasks import (
    validate_extraction,
)

from src.ingestion.raw_storage import publish_raw

from src.ingestion.audit import write_audit_report


class TestHistoricalExtraction(unittest.TestCase):

    def setUp(self):

        directory = tempfile.TemporaryDirectory()

        self.addCleanup(directory.cleanup)

        context = historical_run_context(
            uuid4(),
            "2024-07-01",
            "2024-07-02",
            Path(directory.name),
        )

        self.config = context.__enter__()

        self.addCleanup(
            context.__exit__,
            None,
            None,
            None,
        )

        self.results = []

        sources = [
            ("eia_region_data", ""),
            ("eia_fuel_data", ""),
        ]

        sources.extend(
            ("iem_weather", station)
            for station in sorted(
                self.config["weather"]["historical"]["stations"]
            )
        )

        for dataset, station in sources:

            self.create_fixture(
                dataset,
                station,
            )

    def create_fixture(self, dataset, station):

        scope = {
            "historical_window": (
                self.config["historical_window"]
            ),
        }

        if station:

            scope["station"] = station

        content = (
            b"station,fixture\n"
            + station.encode("utf-8")
            + b",1\n"
            if station
            else b'[{"fixture":true}]\n'
        )

        publication = publish_raw(
            dataset,
            scope,
            content,
            1,
            config=self.config,
        )

        manifest = publication["manifest"]

        result = {
            "dataset": dataset,
            "publication_status": publication["status"],
            "publication_path": str(publication["path"]),
            "content_sha256": manifest["content_sha256"],
            "record_count": 1,
            "coverage_pct": 100.0,
        }

        if station:

            result["station"] = station

        audit_path = write_audit_report(
            {
                "run_id": str(uuid4()),
                "operation": dataset,
                "scope": scope,
                "status": "SUCCEEDED",
                "result": dict(result),
            },
            config=self.config,
        )

        result["audit_path"] = str(audit_path)

        self.results.append(result)

    def test_valid_extraction_inventory(self):

        summary = validate_extraction(
            self.results,
            self.config,
        )

        self.assertEqual(
            summary["publication_count"],
            4,
        )

        self.assertEqual(
            summary["record_count"],
            4,
        )

        self.assertEqual(
            summary["raw_file_count"],
            8,
        )

        self.assertEqual(
            summary["artifact_count"],
            12,
        )

    def test_missing_source_rejected(self):

        with self.assertRaises(RuntimeError):

            validate_extraction(
                self.results[:-1],
                self.config,
            )

    def test_duplicate_source_rejected(self):

        with self.assertRaises(RuntimeError):

            validate_extraction(
                self.results + [self.results[0]],
                self.config,
            )

    def test_record_count_mismatch_rejected(self):

        results = copy.deepcopy(self.results)

        results[0]["record_count"] = 999

        with self.assertRaises(RuntimeError):

            validate_extraction(
                results,
                self.config,
            )

    def test_artifact_outside_workspace_rejected(self):

        results = copy.deepcopy(self.results)

        results[0]["audit_path"] = "/tmp/unrelated.json"

        with self.assertRaises(RuntimeError):

            validate_extraction(
                results,
                self.config,
            )


if __name__ == "__main__":

    unittest.main()
