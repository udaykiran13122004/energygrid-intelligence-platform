"""Unit tests for dbt execution artifact validation."""

import json
import tempfile
import unittest

from pathlib import Path
from uuid import uuid4

from src.operations.dbt_runtime import (
    DEFAULT_TRANSFER_RUN_ID,
    DbtExecutionError,
    validate_transfer_id,
    validate_transfer_output,
    validate_build_artifacts,
)


class TestDbtRuntime(unittest.TestCase):

    def setUp(self):

        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)

        self.root = Path(self.temp.name)
        self.target = self.root / "target"
        self.target.mkdir()

        self.transfer_id = DEFAULT_TRANSFER_RUN_ID

        invocation = str(uuid4())

        self.manifest = {
            "metadata": {
                "invocation_id": invocation,
            },
            "nodes": {
                "model.energygrid.fixture": {
                    "resource_type": "model",
                    "config": {
                        "enabled": True,
                        "materialized": "table",
                    },
                },
                "test.energygrid.fixture": {
                    "resource_type": "test",
                    "config": {
                        "enabled": True,
                    },
                },
            },
        }

        self.results = {
            "metadata": {
                "invocation_id": invocation,
            },
            "args": {
                "vars": {
                    "transfer_run_id": self.transfer_id,
                },
            },
            "results": [
                {
                    "unique_id": "model.energygrid.fixture",
                    "status": "success",
                },
                {
                    "unique_id": "test.energygrid.fixture",
                    "status": "pass",
                },
            ],
        }

    def write_artifacts(self):

        for name, data in (
            ("manifest.json", self.manifest),
            ("run_results.json", self.results),
        ):

            (self.target / name).write_text(
                json.dumps(data),
                encoding="utf-8",
            )

    def test_valid_transfer_id(self):

        self.assertEqual(
            validate_transfer_id(self.transfer_id),
            self.transfer_id,
        )

    def test_invalid_transfer_id(self):

        with self.assertRaises(ValueError):
            validate_transfer_id("invalid-transfer")

    def test_valid_transfer_output(self):

        (self.root / "console.log").write_text(
            "TRANSFER VALIDATION PASSED"
            f" | transfer_run_id={self.transfer_id}"
            " | datasets=4"
            " | files=25"
            " | records=10285330\n",
            encoding="utf-8",
        )

        metrics = validate_transfer_output(
            self.root, self.transfer_id
        )

        self.assertEqual(metrics["records"], 10285330)

    def test_missing_transfer_validation(self):

        (self.root / "console.log").write_text(
            "No validation result",
            encoding="utf-8",
        )

        with self.assertRaises(DbtExecutionError):

            validate_transfer_output(
                self.root, self.transfer_id
            )

    def test_successful_build(self):

        self.write_artifacts()

        summary = validate_build_artifacts(
            self.root, self.transfer_id
        )

        self.assertEqual(summary["total_operations"], 2)
        self.assertEqual(summary["status_counts"]["pass"], 1)

    def test_failed_quality_test(self):

        self.results["results"][1]["status"] = "fail"

        self.write_artifacts()

        with self.assertRaises(DbtExecutionError):

            validate_build_artifacts(
                self.root, self.transfer_id
            )

    def test_missing_execution_result(self):

        self.results["results"].pop()

        self.write_artifacts()

        with self.assertRaises(DbtExecutionError):

            validate_build_artifacts(
                self.root, self.transfer_id
            )

    def test_duplicate_execution_result(self):

        self.results["results"].append(
            self.results["results"][0].copy()
        )

        self.write_artifacts()

        with self.assertRaises(DbtExecutionError):

            validate_build_artifacts(
                self.root, self.transfer_id
            )

    def test_invocation_mismatch(self):

        self.results["metadata"]["invocation_id"] = str(
            uuid4()
        )

        self.write_artifacts()

        with self.assertRaises(DbtExecutionError):

            validate_build_artifacts(
                self.root, self.transfer_id
            )

    def test_transfer_mismatch(self):

        self.results["args"]["vars"]["transfer_run_id"] = (
            "a" * 32
        )

        self.write_artifacts()

        with self.assertRaises(DbtExecutionError):

            validate_build_artifacts(
                self.root, self.transfer_id
            )

    def test_skipped_operation(self):

        self.results["results"][1]["status"] = "skipped"

        self.write_artifacts()

        with self.assertRaises(DbtExecutionError):

            validate_build_artifacts(
                self.root, self.transfer_id
            )


if __name__ == "__main__":
    unittest.main()
