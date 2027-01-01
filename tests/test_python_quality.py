"""Regression tests for the Python quality gate."""

import unittest
from collections import Counter
from unittest.mock import patch

from scripts.check_python_quality import (
    compare_findings,
    fingerprint,
    load_baseline,
    run_command,
)


class PythonQualityTests(unittest.TestCase):
    def setUp(self):
        self.first = ("example.py", "I001", "first")
        self.second = ("example.py", "F401", "second")

    def test_unchanged_findings(self):
        baseline = Counter({self.first: 1})
        regressions, resolved = compare_findings(baseline, baseline)
        self.assertFalse(regressions)
        self.assertFalse(resolved)

    def test_resolved_findings(self):
        baseline = Counter({self.first: 1})
        regressions, resolved = compare_findings(Counter(), baseline)
        self.assertFalse(regressions)
        self.assertEqual(resolved, baseline)

    def test_new_finding(self):
        current = Counter({self.first: 1})
        regressions, resolved = compare_findings(current, Counter())
        self.assertEqual(regressions, current)
        self.assertFalse(resolved)

    def test_increased_occurrence_count(self):
        baseline = Counter({self.first: 1})
        current = Counter({self.first: 2})
        regressions, _ = compare_findings(current, baseline)
        self.assertEqual(regressions, Counter({self.first: 1}))

    def test_resolved_finding_cannot_hide_regression(self):
        baseline = Counter({self.first: 1})
        current = Counter({self.second: 1})
        regressions, resolved = compare_findings(current, baseline)
        self.assertEqual(regressions, current)
        self.assertEqual(resolved, baseline)

    def test_fingerprint_is_deterministic(self):
        first = fingerprint("diagnostic", "example")
        second = fingerprint("diagnostic", "example")
        self.assertEqual(first, second)
        self.assertRegex(first, r"^[a-f0-9]{64}$")

    def test_changed_source_changes_fingerprint(self):
        self.assertNotEqual(
            fingerprint("diagnostic", "first"),
            fingerprint("diagnostic", "second"),
        )

    def test_changed_message_changes_fingerprint(self):
        self.assertNotEqual(
            fingerprint("first", "example"),
            fingerprint("second", "example"),
        )

    def test_baseline_integrity(self):
        metadata, findings = load_baseline()
        self.assertEqual(metadata["version"], 2)
        self.assertEqual(
            sum(findings.values()),
            metadata["total_findings"],
        )

    def test_unsupported_commands_are_rejected(self):
        with patch("scripts.check_python_quality.subprocess.run") as executor:
            with self.assertRaises(ValueError):
                run_command(["unsupported-command"])

            executor.assert_not_called()


if __name__ == "__main__":
    unittest.main()
