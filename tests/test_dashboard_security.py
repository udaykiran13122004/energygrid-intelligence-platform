"""Regression tests for dashboard security exception enforcement."""

import copy
import io
import json
import unittest
from contextlib import redirect_stdout
from datetime import date

from scripts.check_dashboard_security import (
    POLICY_FILE,
    evaluate_security,
)


class DashboardSecurityTests(unittest.TestCase):
    def setUp(self):
        self.policy = json.loads(POLICY_FILE.read_text(encoding="utf-8"))

        self.today = date(2027, 1, 1)

        self.report = {
            "dependencies": [
                {
                    "name": "pillow",
                    "version": "13.0.0",
                    "vulns": [
                        {
                            "id": "CVE-2026-137940",
                            "fix_versions": [],
                        }
                    ],
                },
                {
                    "name": "streamlit",
                    "version": "1.69.0",
                    "vulns": [],
                },
            ],
            "fixes": [],
        }

    def evaluate(self, scope="ci"):
        with redirect_stdout(io.StringIO()):
            return evaluate_security(
                self.report,
                self.policy,
                scope,
                self.today,
            )

    def test_approved_ci_exception(self):
        self.assertTrue(self.evaluate())

    def test_approved_local_exception(self):
        self.assertTrue(self.evaluate("local"))

    def test_production_blocked(self):
        self.assertFalse(self.evaluate("production"))

    def test_expired_exception(self):
        self.today = date(2027, 1, 31)
        self.assertFalse(self.evaluate())

    def test_before_approval(self):
        self.today = date(2026, 12, 31)
        self.assertFalse(self.evaluate())

    def test_unapproved_version(self):
        self.report["dependencies"][0]["version"] = "13.0.1"
        self.assertFalse(self.evaluate())

    def test_unapproved_vulnerability(self):
        self.report["dependencies"][0]["vulns"][0]["id"] = "CVE-SYNTHETIC"
        self.assertFalse(self.evaluate())

    def test_fix_available(self):
        self.report["dependencies"][0]["vulns"][0]["fix_versions"] = ["13.0.1"]

        self.assertFalse(self.evaluate())

    def test_additional_vulnerability(self):
        self.report["dependencies"][1]["vulns"].append(
            {
                "id": "CVE-SYNTHETIC",
                "fix_versions": [],
            }
        )

        self.assertFalse(self.evaluate())

    def test_clean_audit(self):
        self.report["dependencies"][0]["vulns"] = []
        self.assertTrue(self.evaluate())

    def test_empty_inventory(self):
        self.report["dependencies"] = []

        with self.assertRaises(ValueError):
            self.evaluate()

    def test_incomplete_inventory(self):
        self.report["dependencies"].pop()

        with self.assertRaises(ValueError):
            self.evaluate()

    def test_duplicate_dependency(self):
        self.report["dependencies"].append(
            copy.deepcopy(self.report["dependencies"][0])
        )

        with self.assertRaises(ValueError):
            self.evaluate()

    def test_duplicate_exception(self):
        vulnerabilities = self.report["dependencies"][0]["vulns"]

        vulnerabilities.append(copy.deepcopy(vulnerabilities[0]))

        with self.assertRaises(ValueError):
            self.evaluate()

    def test_modified_expiration_rejected(self):
        self.policy["expires_on"] = "2099-01-01"

        with self.assertRaises(ValueError):
            self.evaluate()

    def test_public_policy_override_rejected(self):
        self.policy["public_deployment_allowed"] = True

        with self.assertRaises(ValueError):
            self.evaluate()


if __name__ == "__main__":
    unittest.main()
