"""Regression tests for Snowflake transfer manifest validation."""

import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

from scripts.upload_incremental_snowflake import (
    EXPECTED_DATASETS,
    validate_exports,
)


class SnowflakeManifestSecurityTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)

        self.home = Path(temporary.name)
        self.run_id = str(uuid4())

        self.root = (
            self.home
            / ".local/share/energygrid-incremental"
            / "snowflake_exports"
            / self.run_id
        )

        self.root.mkdir(parents=True)

        entries = []

        for dataset in sorted(EXPECTED_DATASETS):
            directory = self.root / dataset
            directory.mkdir()

            path = directory / "part-00000.parquet"

            content = b"synthetic export fixture"
            path.write_bytes(content)

            entries.append(
                {
                    "dataset": dataset,
                    "relative_path": path.relative_to(self.root).as_posix(),
                    "file_format": "PARQUET",
                    "record_count": 1,
                    "size_bytes": len(content),
                    "sha256": hashlib.sha256(content).hexdigest(),
                    "columns": [
                        {"name": "record_key", "type": "string"},
                        {"name": "value", "type": "double"},
                    ],
                }
            )

        self.manifest = {
            "source_run_id": self.run_id,
            "status": "PASSED",
            "files": entries,
        }

        self.manifest_path = self.root / "transfer_manifest.json"

    def write_manifest(self):
        content = json.dumps(self.manifest).encode("utf-8")

        self.manifest_path.write_bytes(content)

        return hashlib.sha256(content).hexdigest()

    def validate(self):
        digest = self.write_manifest()

        with patch.object(Path, "home", return_value=self.home):
            return validate_exports(self.run_id, digest)

    def test_valid_manifest_and_inventory(self):
        manifest, inventory = self.validate()

        self.assertEqual(manifest, self.manifest)
        self.assertEqual(len(inventory), 5)

        for entry, path in inventory:
            self.assertIn(entry["dataset"], EXPECTED_DATASETS)
            self.assertTrue(path.is_file())

    def test_manifest_identity_mismatch(self):
        self.manifest["source_run_id"] = str(uuid4())

        with self.assertRaisesRegex(RuntimeError, "Manifest source run mismatch"):
            self.validate()

    def test_manifest_checksum_mismatch(self):
        self.write_manifest()

        with (
            patch.object(Path, "home", return_value=self.home),
            self.assertRaisesRegex(RuntimeError, "checksum mismatch"),
        ):
            validate_exports(self.run_id, "0" * 64)

    def test_failed_manifest_rejected(self):
        self.manifest["status"] = "FAILED"

        with self.assertRaisesRegex(RuntimeError, "not PASSED"):
            self.validate()

    def test_missing_dataset_rejected(self):
        self.manifest["files"].pop()

        with self.assertRaisesRegex(RuntimeError, "Unexpected manifest file count"):
            self.validate()

    def test_unexpected_dataset_rejected(self):
        self.manifest["files"][0]["dataset"] = "unknown"

        with self.assertRaisesRegex(RuntimeError, "Unexpected manifest datasets"):
            self.validate()

    def test_file_checksum_mismatch(self):
        entry = self.manifest["files"][0]
        entry["sha256"] = "0" * 64

        with self.assertRaisesRegex(RuntimeError, "Checksum mismatch"):
            self.validate()

    def test_file_size_mismatch(self):
        self.manifest["files"][0]["size_bytes"] += 1

        with self.assertRaisesRegex(RuntimeError, "File size mismatch"):
            self.validate()

    def test_validated_manifest_survives_file_change(self):
        manifest, inventory = self.validate()

        self.manifest_path.write_text(
            '{"status": "CHANGED"}',
            encoding="utf-8",
        )

        self.assertEqual(manifest["status"], "PASSED")
        self.assertEqual(len(inventory), 5)

    def test_empty_column_inventory_rejected(self):
        self.manifest["files"][0]["columns"] = []

        with self.assertRaisesRegex(RuntimeError, "Invalid export column inventory"):
            self.validate()

    def test_invalid_column_structure_rejected(self):
        self.manifest["files"][0]["columns"] = ["record_key"]

        with self.assertRaisesRegex(RuntimeError, "Invalid export column structure"):
            self.validate()

    def test_unsafe_column_identifier_rejected(self):
        self.manifest["files"][0]["columns"][0]["name"] = "invalid;column"

        with self.assertRaisesRegex(RuntimeError, "Invalid export column identifier"):
            self.validate()

    def test_duplicate_column_rejected(self):
        columns = self.manifest["files"][0]["columns"]
        columns.append(dict(columns[0]))

        with self.assertRaisesRegex(RuntimeError, "Duplicate export column identifier"):
            self.validate()

    def test_reserved_metadata_column_rejected(self):
        self.manifest["files"][0]["columns"][0]["name"] = "transfer_file_name"

        with self.assertRaisesRegex(
            RuntimeError, "Source and metadata column collision"
        ):
            self.validate()

    def test_missing_column_type_rejected(self):
        del self.manifest["files"][0]["columns"][0]["type"]

        with self.assertRaisesRegex(RuntimeError, "Invalid source type structure"):
            self.validate()

    def test_unsupported_column_type_rejected(self):
        self.manifest["files"][0]["columns"][0]["type"] = "unsupported"

        with self.assertRaisesRegex(ValueError, "Unsupported source type"):
            self.validate()

    def test_invalid_decimal_type_rejected(self):
        for value in (
            "decimal(39,0)",
            "decimal(0,0)",
            "decimal(10,11)",
        ):
            with self.subTest(value=value):
                self.manifest["files"][0]["columns"][0]["type"] = value

                with self.assertRaisesRegex(RuntimeError, "Invalid decimal type"):
                    self.validate()

    def test_valid_decimal_type_accepted(self):
        self.manifest["files"][0]["columns"][1]["type"] = "decimal(18,4)"

        manifest, inventory = self.validate()

        self.assertEqual(manifest, self.manifest)
        self.assertEqual(len(inventory), 5)

    def test_invalid_record_counts_rejected(self):
        for value in (True, False, -1, 1.5, "1", None):
            with self.subTest(value=value):
                self.manifest["files"][0]["record_count"] = value

                with self.assertRaisesRegex(
                    RuntimeError,
                    "Invalid export numeric field: record_count",
                ):
                    self.validate()

    def test_invalid_file_sizes_rejected(self):
        for value in (True, False, -1, 1.5, "24", None):
            with self.subTest(value=value):
                self.manifest["files"][0]["size_bytes"] = value

                with self.assertRaisesRegex(
                    RuntimeError,
                    "Invalid export numeric field: size_bytes",
                ):
                    self.validate()

    def test_zero_record_count_accepted(self):
        self.manifest["files"][0]["record_count"] = 0

        manifest, inventory = self.validate()

        self.assertEqual(manifest["files"][0]["record_count"], 0)
        self.assertEqual(len(inventory), 5)


if __name__ == "__main__":
    unittest.main()
