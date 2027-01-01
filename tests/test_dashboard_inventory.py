"""Regression tests for complete dependency audit inventory."""

import io
import unittest
from contextlib import redirect_stdout

from scripts.check_dashboard_inventory import reconcile_inventory


class DashboardInventoryTests(unittest.TestCase):
    def setUp(self):
        self.installed = {
            "pillow": "13.0.0",
            "streamlit": "1.69.0",
        }

        self.report = {
            "dependencies": [
                {
                    "name": "Pillow",
                    "version": "13.0.0",
                    "vulns": [],
                },
                {
                    "name": "streamlit",
                    "version": "1.69.0",
                    "vulns": [],
                },
            ]
        }

    def evaluate(self):
        with redirect_stdout(io.StringIO()):
            return reconcile_inventory(
                self.installed,
                self.report,
            )

    def test_complete_inventory(self):
        self.assertTrue(self.evaluate())

    def test_missing_distribution(self):
        self.report["dependencies"].pop()
        self.assertFalse(self.evaluate())

    def test_unexpected_distribution(self):
        self.report["dependencies"].append(
            {
                "name": "unexpected",
                "version": "1.0.0",
            }
        )

        self.assertFalse(self.evaluate())

    def test_version_mismatch(self):
        self.report["dependencies"][0]["version"] = "12.0.0"
        self.assertFalse(self.evaluate())

    def test_skipped_distribution(self):
        self.report["dependencies"][0]["skip_reason"] = "Synthetic audit failure"

        self.assertFalse(self.evaluate())

    def test_duplicate_distribution(self):
        self.report["dependencies"].append(
            {
                "name": "PILLOW",
                "version": "13.0.0",
            }
        )

        with self.assertRaises(ValueError):
            self.evaluate()

    def test_normalized_package_names(self):
        self.installed["example_package"] = "1.0.0"

        self.report["dependencies"].append(
            {
                "name": "example-package",
                "version": "1.0.0",
            }
        )

        self.assertTrue(self.evaluate())

    def test_empty_inventory_rejected(self):
        self.installed = {}
        self.report["dependencies"] = []

        self.assertFalse(self.evaluate())

    def test_invalid_inventory_type(self):
        self.report["dependencies"] = {}

        with self.assertRaises(TypeError):
            self.evaluate()


if __name__ == "__main__":
    unittest.main()
