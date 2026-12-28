"""Validation of historical orchestration storage isolation."""

import unittest

from uuid import uuid4

from src.settings import load_config
from src.storage.blob_config import validate_blob_config


class TestHistoricalStorageConfig(unittest.TestCase):

    def setUp(self):

        self.config = load_config()

        self.settings = self.config["blob_storage"]

        self.run_id = uuid4()

    def configure_run(self):

        self.settings["orchestration_run_id"] = str(
            self.run_id
        )

        self.settings["raw_container"] = (
            f"energygrid-m11-{self.run_id.hex}"
        )

    def test_original_container_preserved(self):

        result = validate_blob_config(self.config)

        self.assertEqual(
            result["raw_container"],
            "energygrid-raw",
        )

    def test_valid_run_container(self):

        self.configure_run()

        result = validate_blob_config(self.config)

        self.assertEqual(
            result["raw_container"],
            f"energygrid-m11-{self.run_id.hex}",
        )

    def test_arbitrary_container_rejected(self):

        self.settings["raw_container"] = (
            "unapproved-container"
        )

        with self.assertRaises(ValueError):

            validate_blob_config(self.config)

    def test_run_container_without_identifier_rejected(self):

        self.settings["raw_container"] = (
            f"energygrid-m11-{self.run_id.hex}"
        )

        with self.assertRaises(ValueError):

            validate_blob_config(self.config)

    def test_mismatched_run_container_rejected(self):

        self.configure_run()

        self.settings["raw_container"] = (
            f"energygrid-m11-{uuid4().hex}"
        )

        with self.assertRaises(ValueError):

            validate_blob_config(self.config)

    def test_invalid_identifier_rejected(self):

        self.configure_run()

        self.settings["orchestration_run_id"] = "invalid"

        with self.assertRaises(ValueError):

            validate_blob_config(self.config)

    def test_original_endpoint_protection_preserved(self):

        self.configure_run()

        self.settings["endpoint"] = (
            "http://example.invalid"
        )

        with self.assertRaises(ValueError):

            validate_blob_config(self.config)


if __name__ == "__main__":

    unittest.main()
