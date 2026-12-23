import io
import os
import json
import tempfile
import unittest

from pathlib import Path
from contextlib import redirect_stdout
from unittest.mock import patch, Mock

from src.ingestion import audit


class IngestionAuditTests(unittest.TestCase):

    def setUp(self):

        directory = self.enterContext(
            tempfile.TemporaryDirectory()
        )

        self.root = Path(directory)

        (self.root / "audit").mkdir()

        self.enterContext(
            patch.dict(
                os.environ,
                {"ENERGYGRID_DATA_ROOT": str(self.root)}
            )
        )

        self.directory = (
            self.root / "audit" / "ingestion"
        )

        self.result = {
            "publication_status": "CREATED",
            "publication_path": "/synthetic/publication",
            "content_sha256": "a" * 64,
            "record_count": 1344,
            "page_count": 2,
            "coverage": {
                "coverage_status": "COMPLETE",
                "coverage_pct": 100.0,
                "missing_observations": 0
            }
        }

    def run_ingestion(self):

        return audit.run_audited(
            "eia_region_data",
            {"purpose": "synthetic_test"},
            lambda: self.result
        )

    def test_successful_audit_report(self):

        result, path = self.run_ingestion()

        self.assertEqual(result, self.result)

        report = json.loads(path.read_text())

        self.assertEqual(report["status"], "SUCCEEDED")

        self.assertIsNone(report["error_type"])

        self.assertEqual(
            report["result"]["record_count"],
            1344
        )

        self.assertGreaterEqual(
            report["duration_seconds"],
            0
        )

    def test_repeat_execution_unique_audit(self):

        _, first_path = self.run_ingestion()

        self.result["publication_status"] = "REUSED"

        _, second_path = self.run_ingestion()

        self.assertNotEqual(first_path, second_path)

        first = json.loads(first_path.read_text())

        second = json.loads(second_path.read_text())

        self.assertEqual(
            first["result"]["publication_status"],
            "CREATED"
        )

        self.assertEqual(
            second["result"]["publication_status"],
            "REUSED"
        )

        self.assertNotEqual(
            first["run_id"],
            second["run_id"]
        )

    def test_failed_execution_sanitized(self):

        secret = "synthetic-sensitive-credential"

        def fail():

            raise RuntimeError(
                "Controlled exception: " + secret
            )

        with redirect_stdout(io.StringIO()):

            with self.assertRaises(RuntimeError):

                audit.run_audited(
                    "eia_region_data",
                    {"purpose": "controlled_failure"},
                    fail
                )

        reports = list(
            self.directory.glob("run-*.json")
        )

        self.assertEqual(len(reports), 1)

        content = reports[0].read_text()

        report = json.loads(content)

        self.assertEqual(report["status"], "FAILED")

        self.assertEqual(
            report["error_type"],
            "RuntimeError"
        )

        self.assertIsNone(report["result"])

        self.assertNotIn(secret, content)

    def test_audit_write_failure_cleanup(self):

        with patch.object(
            audit.os,
            "rename",
            side_effect=OSError(
                "Controlled filesystem failure"
            )
        ):

            with self.assertRaises(OSError):

                self.run_ingestion()

        self.assertFalse(
            list(self.directory.glob("*.tmp"))
        )

        self.assertFalse(
            list(self.directory.glob("run-*.json"))
        )

    def test_unsupported_operation_rejected(self):

        execute = Mock()

        with self.assertRaises(ValueError):

            audit.run_audited(
                "unknown",
                {},
                execute
            )

        execute.assert_not_called()

    def test_weather_audit_summary(self):

        weather_result = {
            "publication_status": "CREATED",
            "publication_path": "/synthetic/weather",
            "content_sha256": "b" * 64,
            "assessment": {
                "station": "LAX",
                "region": "CISO",
                "record_count": 211,
                "coverage_pct": 100.0,
                "missing_hours": 0,
                "duplicate_timestamps": 0
            }
        }

        _, path = audit.run_audited(
            "iem_weather",
            {"station": "LAX"},
            lambda: weather_result
        )

        report = json.loads(path.read_text())

        self.assertEqual(
            report["result"]["station"],
            "LAX"
        )

        self.assertEqual(
            report["result"]["record_count"],
            211
        )

    def test_execution_and_coverage_status_are_distinct(self):

        self.result["coverage"] = {
            "coverage_status": "INCOMPLETE",
            "coverage_pct": 99.0,
            "missing_observations": 1
        }

        _, path = self.run_ingestion()

        report = json.loads(path.read_text())

        self.assertEqual(
            report["status"],
            "SUCCEEDED"
        )

        self.assertEqual(
            report["result"]["coverage_status"],
            "INCOMPLETE"
        )


if __name__ == "__main__":
    unittest.main()
