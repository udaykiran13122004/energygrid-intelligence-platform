"""Historical blob reconciliation unit tests."""

import copy
import unittest

from pathlib import Path

from src.operations.historical_storage import (
    reconcile_registered_inventory,
    validate_storage_summary,
)


class TestHistoricalStorage(unittest.TestCase):

    def setUp(self):

        self.plan = {
            "publication_count": 1,
            "record_count": 24,
            "entries": [
                {
                    "path": Path("/tmp/fixture/records.json"),
                    "name": "fixture/records.json",
                    "sha256": "a" * 64,
                    "byte_count": 100,
                },
                {
                    "path": Path("/tmp/fixture/manifest.json"),
                    "name": "fixture/manifest.json",
                    "sha256": "b" * 64,
                    "byte_count": 50,
                },
            ],
        }

        self.registered = [
            {
                "artifact_uri": Path(
                    "/tmp/fixture/records.json"
                ).as_uri(),
                "artifact_type": "RAW_DATA",
                "sha256_checksum": "a" * 64,
                "size_bytes": 100,
                "record_count": 24,
            },
            {
                "artifact_uri": Path(
                    "/tmp/fixture/manifest.json"
                ).as_uri(),
                "artifact_type": "RAW_MANIFEST",
                "sha256_checksum": "b" * 64,
                "size_bytes": 50,
                "record_count": None,
            },
        ]

        self.result = {
            "mode": "SYNC",
            "publication_count": 1,
            "record_count": 24,
            "blob_count": 2,
            "verified": 2,
            "byte_count": 150,
            "created": 2,
            "reused": 0,
        }

    def test_registered_inventory_matches(self):

        self.assertTrue(
            reconcile_registered_inventory(
                self.plan,
                self.registered,
            )
        )

    def test_unregistered_file_rejected(self):

        with self.assertRaises(RuntimeError):

            reconcile_registered_inventory(
                self.plan,
                self.registered[:1],
            )

    def test_checksum_mismatch_rejected(self):

        registered = copy.deepcopy(
            self.registered
        )

        registered[0]["sha256_checksum"] = "c" * 64

        with self.assertRaises(RuntimeError):

            reconcile_registered_inventory(
                self.plan,
                registered,
            )

    def test_record_count_mismatch_rejected(self):

        registered = copy.deepcopy(
            self.registered
        )

        registered[0]["record_count"] = 48

        with self.assertRaises(RuntimeError):

            reconcile_registered_inventory(
                self.plan,
                registered,
            )

    def test_valid_upload_summary(self):

        expected, observed = validate_storage_summary(
            self.plan,
            self.result,
            False,
        )

        self.assertEqual(expected, observed)

    def test_missing_verified_blob_rejected(self):

        self.result["verified"] = 1

        with self.assertRaises(RuntimeError):

            validate_storage_summary(
                self.plan,
                self.result,
                False,
            )

    def test_remote_byte_count_mismatch_rejected(self):

        self.result["byte_count"] = 999

        with self.assertRaises(RuntimeError):

            validate_storage_summary(
                self.plan,
                self.result,
                False,
            )

    def test_verify_only_summary(self):

        self.result["mode"] = "VERIFY_ONLY"

        self.result["created"] = 0

        expected, observed = validate_storage_summary(
            self.plan,
            self.result,
            True,
        )

        self.assertEqual(expected, observed)


if __name__ == "__main__":

    unittest.main()
