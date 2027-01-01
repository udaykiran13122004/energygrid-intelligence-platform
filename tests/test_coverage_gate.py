"""Regression tests for the EnergyGrid coverage quality gate."""

import io
import json
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch

from scripts.check_coverage import (
    calculate_metrics,
    evaluate_coverage,
    main,
)


def make_report(
    covered_lines: int = 80,
    covered_branches: int = 70,
) -> dict:
    return {
        "meta": {"branch_coverage": True},
        "totals": {
            "num_statements": 100,
            "covered_lines": covered_lines,
            "num_branches": 100,
            "covered_branches": covered_branches,
        },
        "files": {"src/example.py": {}},
    }


class CoverageGateTests(unittest.TestCase):
    def evaluate(self, report: dict, mode: str) -> bool:
        with redirect_stdout(io.StringIO()):
            return evaluate_coverage(report, mode)

    def test_calculate_metrics(self):
        self.assertEqual(
            calculate_metrics(make_report()),
            (80.0, 70.0, 75.0),
        )

    def test_valid_unit_report(self):
        self.assertTrue(self.evaluate(make_report(), "unit"))

    def test_valid_full_report(self):
        self.assertTrue(self.evaluate(make_report(), "full"))

    def test_exact_unit_combined_threshold(self):
        self.assertTrue(self.evaluate(make_report(59, 47), "unit"))

    def test_statement_threshold_failure(self):
        self.assertFalse(self.evaluate(make_report(54, 100), "unit"))

    def test_branch_threshold_failure(self):
        self.assertFalse(self.evaluate(make_report(100, 46), "unit"))

    def test_combined_threshold_failure(self):
        self.assertFalse(self.evaluate(make_report(55, 47), "unit"))

    def test_unit_report_rejected_by_full_gate(self):
        self.assertFalse(self.evaluate(make_report(56, 48), "full"))

    def test_valid_dashboard_report(self):
        self.assertTrue(self.evaluate(make_report(85, 70), "dashboard"))

    def test_dashboard_statement_regression(self):
        self.assertFalse(self.evaluate(make_report(79, 90), "dashboard"))

    def test_dashboard_branch_regression(self):
        self.assertFalse(self.evaluate(make_report(90, 64), "dashboard"))

    def test_dashboard_combined_regression(self):
        self.assertFalse(self.evaluate(make_report(80, 65), "dashboard"))

    def test_dashboard_exact_combined_threshold(self):
        self.assertTrue(self.evaluate(make_report(80, 74), "dashboard"))

    def test_branch_coverage_required(self):
        report = make_report()
        report["meta"]["branch_coverage"] = False

        with self.assertRaises(ValueError):
            calculate_metrics(report)

    def test_empty_file_inventory_rejected(self):
        report = make_report()
        report["files"] = {}

        with self.assertRaises(ValueError):
            calculate_metrics(report)

    def test_invalid_counts_rejected(self):
        for value in (-1, True, "80", 80.5, None):
            with self.subTest(value=value):
                report = make_report()
                report["totals"]["covered_lines"] = value

                with self.assertRaises(ValueError):
                    calculate_metrics(report)

    def test_zero_denominators_rejected(self):
        for key in ("num_statements", "num_branches"):
            with self.subTest(key=key):
                report = make_report()
                report["totals"][key] = 0

                with self.assertRaises(ValueError):
                    calculate_metrics(report)

    def test_excessive_covered_counts_rejected(self):
        for key in ("covered_lines", "covered_branches"):
            with self.subTest(key=key):
                report = make_report()
                report["totals"][key] = 101

                with self.assertRaises(ValueError):
                    calculate_metrics(report)

    def test_missing_report_returns_failure(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "missing.json"

            with (
                patch(
                    "sys.argv",
                    [
                        "check_coverage",
                        "--mode",
                        "unit",
                        "--report",
                        str(path),
                    ],
                ),
                redirect_stderr(io.StringIO()),
            ):
                self.assertEqual(main(), 1)

    def test_malformed_report_returns_failure(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "invalid.json"
            path.write_text("{invalid", encoding="utf-8")

            with (
                patch(
                    "sys.argv",
                    [
                        "check_coverage",
                        "--mode",
                        "unit",
                        "--report",
                        str(path),
                    ],
                ),
                redirect_stderr(io.StringIO()),
            ):
                self.assertEqual(main(), 1)

    def test_valid_report_returns_success(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "valid.json"
            path.write_text(
                json.dumps(make_report()),
                encoding="utf-8",
            )

            with (
                patch(
                    "sys.argv",
                    [
                        "check_coverage",
                        "--mode",
                        "unit",
                        "--report",
                        str(path),
                    ],
                ),
                redirect_stdout(io.StringIO()),
            ):
                self.assertEqual(main(), 0)


if __name__ == "__main__":
    unittest.main()
