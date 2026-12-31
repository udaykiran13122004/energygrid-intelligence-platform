import unittest

from copy import deepcopy
from datetime import datetime, timezone

from src.investigation.contracts import (
    Evidence,
    canonical_json,
    parse_model_json,
    require_fields,
    validate_report,
)


class InvestigationContractTests(unittest.TestCase):

    def setUp(self):

        self.evidence = Evidence.create(
            "MONITORING",
            "fixture-incident",
            {"status": "OPEN", "severity": "WARNING"},
            datetime(2024, 7, 1, tzinfo=timezone.utc),
        )

        key = self.evidence.evidence_key

        self.report = {
            "observations": [{
                "statement": "A monitoring incident is open.",
                "evidence_keys": [key],
            }],
            "hypotheses": [{
                "statement": "Operational review may be required.",
                "evidence_keys": [key],
                "confidence": "LOW",
            }],
            "missing_evidence": [
                "Worker termination is not established."
            ],
            "recommendations": [{
                "action": "Review operational execution evidence.",
                "evidence_keys": [key],
                "requires_human_approval": True,
            }],
        }

    def test_deterministic_evidence_identity(self):

        repeated = Evidence.create(
            "MONITORING",
            "fixture-incident",
            {"severity": "WARNING", "status": "OPEN"},
            datetime(2024, 7, 1, tzinfo=timezone.utc),
        )

        self.assertEqual(
            self.evidence.evidence_key,
            repeated.evidence_key,
        )

        self.assertEqual(
            self.evidence.payload_sha256,
            repeated.payload_sha256,
        )

    def test_changed_evidence_identity(self):

        changed = Evidence.create(
            "MONITORING",
            "fixture-incident",
            {"status": "RESOLVED"},
            datetime(2024, 7, 1, tzinfo=timezone.utc),
        )

        self.assertNotEqual(
            self.evidence.evidence_key,
            changed.evidence_key,
        )

    def test_payload_isolation(self):

        payload = self.evidence.payload

        payload["status"] = "RESOLVED"

        self.assertEqual(
            self.evidence.payload["status"], "OPEN"
        )

    def test_unknown_source_rejected(self):

        with self.assertRaises(ValueError):

            Evidence.create("UNKNOWN", "fixture", {})

    def test_naive_timestamp_rejected(self):

        with self.assertRaises(ValueError):

            Evidence.create(
                "MONITORING", "fixture", {},
                datetime(2024, 7, 1),
            )

    def test_oversized_evidence_rejected(self):

        with self.assertRaises(ValueError):

            Evidence.create(
                "DBT",
                "fixture",
                {"content": "x" * 20000},
            )

    def test_nonfinite_json_rejected(self):

        with self.assertRaises(ValueError):

            canonical_json({"value": float("nan")})

    def test_duplicate_model_json_keys_rejected(self):

        with self.assertRaises(ValueError):

            parse_model_json('{"value":1,"value":2}')

    def test_non_object_response_rejected(self):

        with self.assertRaises(ValueError):

            parse_model_json("[1,2,3]")

    def test_valid_report(self):

        result = validate_report(
            self.report,
            {self.evidence.evidence_key},
        )

        self.assertEqual(result, self.report)

    def test_unsupported_reference_rejected(self):

        report = deepcopy(self.report)

        report["observations"][0]["evidence_keys"] = [
            "E-invented-reference"
        ]

        with self.assertRaises(ValueError):

            validate_report(
                report, {self.evidence.evidence_key}
            )

    def test_missing_citations_rejected(self):

        report = deepcopy(self.report)

        report["hypotheses"][0]["evidence_keys"] = []

        with self.assertRaises(ValueError):

            validate_report(
                report, {self.evidence.evidence_key}
            )

    def test_too_many_recommendations_rejected(self):

        report = deepcopy(self.report)
        report["recommendations"] = (
            report["recommendations"] * 3
        )

        with self.assertRaisesRegex(
            ValueError,
            "at most two recommendations",
        ):
            validate_report(
                report,
                {self.evidence.evidence_key},
            )

    def test_unapproved_action_rejected(self):

        report = deepcopy(self.report)

        report["recommendations"][0][
            "requires_human_approval"
        ] = False

        with self.assertRaises(ValueError):

            validate_report(
                report, {self.evidence.evidence_key}
            )

    def test_invalid_confidence_rejected(self):

        report = deepcopy(self.report)

        report["hypotheses"][0]["confidence"] = "CERTAIN"

        with self.assertRaises(ValueError):

            validate_report(
                report, {self.evidence.evidence_key}
            )


    def test_field_validation_reports_names_without_values(self):

        supplied = {
            "unexpected_field": "DO_NOT_EXPOSE_THIS_VALUE",
        }

        with self.assertRaises(ValueError) as context:
            require_fields(
                supplied,
                {"recommendations"},
            )

        message = str(context.exception)

        self.assertIn("recommendations", message)
        self.assertIn("unexpected_field", message)
        self.assertNotIn("DO_NOT_EXPOSE_THIS_VALUE", message)

    def test_unexpected_action_field_rejected(self):

        report = deepcopy(self.report)

        report["recommendations"][0]["execute"] = True

        with self.assertRaises(ValueError):

            validate_report(
                report, {self.evidence.evidence_key}
            )


if __name__ == "__main__":
    unittest.main()
