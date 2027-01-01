import json
import unittest
from datetime import UTC, datetime
from unittest.mock import patch

from src.investigation.contracts import Evidence
from src.investigation.orchestrator import InvestigationOrchestrator
from src.investigation.providers.ollama import ProviderConnectionError
from src.investigation.repository import InvestigationBudgetError

INCIDENT_ID = "incident-fixture-001"
EVALUATION_ID = "evaluation-fixture-001"


def make_evidence():
    observed_at = datetime(2026, 12, 31, tzinfo=UTC)

    primary = Evidence.create(
        "MONITORING",
        f"incident:{INCIDENT_ID}",
        {
            "incident_id": INCIDENT_ID,
            "evaluation_id": EVALUATION_ID,
            "source_evidence_key": "run-fixture-001",
            "source_system": "POSTGRESQL_OPS_MAIN",
            "status": "OPEN",
            "severity": "WARNING",
        },
        observed_at,
    )

    event = Evidence.create(
        "MONITORING",
        f"incident:{INCIDENT_ID}:events",
        {"events": []},
        observed_at,
    )

    operations = [
        Evidence.create(
            "OPERATIONS",
            f"run-fixture-001:{suffix}",
            {"status": "SUCCEEDED"},
            observed_at,
        )
        for suffix in ("run", "tasks", "quality", "checkpoints")
    ]

    # Deliberately put the primary incident second.
    return [event, primary] + operations, primary


class FakeProvider:
    model = "qwen2.5:3b"

    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = 0
        self.schemas = []

    def generate_json(
        self,
        system_prompt,
        user_prompt,
        json_schema=None,
    ):
        self.calls += 1
        self.schemas.append(json_schema)
        response = self.responses.pop(0)

        if isinstance(response, Exception):
            raise response

        return response


class FakeRepository:
    def __init__(self, fail_tool_call=None):
        self.fail_tool_call = fail_tool_call
        self.case = None
        self.steps = {}
        self.model_calls = {}
        self.evidence = {}
        self.report = None
        self.tool_calls = 0
        self.next_step = 0
        self.next_model_call = 0

    def create_case(self, **kwargs):
        self.case = {
            "case_id": "case-fixture-001",
            "status": "QUEUED",
            "model_calls_used": 0,
            "tool_calls_used": 0,
            **kwargs,
        }
        return self.case

    def start_case(self, case_id):
        self.case["status"] = "RUNNING"

    def create_step(self, case_id, step_key, sequence, agent_name):
        self.next_step += 1
        step = {
            "step_id": f"step-{self.next_step}",
            "step_key": step_key,
            "sequence": sequence,
            "agent_name": agent_name,
            "status": "RUNNING",
        }
        self.steps[step["step_id"]] = step
        return step

    def finish_step(
        self,
        step_id,
        output=None,
        status="SUCCEEDED",
        error_code=None,
    ):
        step = self.steps[step_id]
        step["status"] = status
        step["output"] = output
        step["error_code"] = error_code
        return step

    def reserve_tool_call(self, case_id):
        if self.fail_tool_call == self.tool_calls + 1:
            raise InvestigationBudgetError("Tool budget exhausted.")

        self.tool_calls += 1
        self.case["tool_calls_used"] = self.tool_calls

    def store_evidence(self, case_id, evidence):
        self.evidence[evidence.evidence_key] = evidence

    def reserve_model_call(
        self,
        case_id,
        step_id,
        provider,
        model_name,
        request_sha256,
    ):
        self.next_model_call += 1

        call_id = f"model-call-{self.next_model_call}"

        self.model_calls[call_id] = {
            "model_call_id": call_id,
            "step_id": step_id,
            "provider": provider,
            "model_name": model_name,
            "request_sha256": request_sha256,
            "status": "RUNNING",
        }

        self.case["model_calls_used"] += 1
        return self.model_calls[call_id]

    def finish_model_call(
        self,
        model_call_id,
        status,
        response_sha256=None,
        error_code=None,
    ):
        call = self.model_calls[model_call_id]
        call["status"] = status
        call["response_sha256"] = response_sha256
        call["error_code"] = error_code
        return call

    def store_report(self, case_id, report, known_evidence):
        self.report = report

    def finish_case(self, case_id, status, error_code=None):
        self.case["status"] = status
        self.case["error_code"] = error_code
        return self.case

    def get_case(self, case_id):
        return self.case


class InvestigationOrchestratorTests(unittest.TestCase):
    def setUp(self):
        self.evidence, self.primary = make_evidence()
        self.known_keys = {item.evidence_key for item in self.evidence}

        self.analysis = {
            "observations": [
                {
                    "statement": "The monitoring incident is open.",
                    "evidence_keys": [self.primary.evidence_key],
                }
            ],
            "hypotheses": [
                {
                    "statement": "Further operational review may be required.",
                    "evidence_keys": [self.primary.evidence_key],
                    "confidence": "LOW",
                }
            ],
            "missing_evidence": ["Worker-level execution logs are unavailable."],
        }

        self.recommendations = {
            "recommendations": [
                {
                    "action": "Review worker execution logs.",
                    "evidence_keys": [self.primary.evidence_key],
                    "requires_human_approval": True,
                }
            ],
        }

        self.provider = FakeProvider(
            [
                json.dumps(self.analysis),
                json.dumps(self.recommendations),
            ]
        )

        self.repository = FakeRepository()

        self.orchestrator = InvestigationOrchestrator(
            provider=self.provider,
            repository=self.repository,
        )

    def run_investigation(self):
        with (
            patch(
                "src.investigation.orchestrator.read_incident",
                return_value=self.evidence[:2],
            ) as incident_reader,
            patch(
                "src.investigation.orchestrator.read_operations",
                return_value=self.evidence[2:],
            ) as operations_reader,
        ):
            result = self.orchestrator.investigate(
                INCIDENT_ID,
                EVALUATION_ID,
                "request-fixture-001",
            )

        return result, incident_reader, operations_reader

    def test_successful_investigation(self):
        result, incident_reader, operations_reader = self.run_investigation()

        self.assertEqual(result["status"], "SUCCEEDED")
        self.assertEqual(result["evidence_count"], 6)
        self.assertEqual(result["model_calls"], 2)

        self.assertEqual(self.repository.case["status"], "SUCCEEDED")
        self.assertEqual(self.repository.tool_calls, 2)
        self.assertEqual(self.provider.calls, 2)
        self.assertEqual(len(self.provider.schemas), 2)

        analysis_schema, recommendation_schema = self.provider.schemas

        self.assertEqual(
            analysis_schema["required"],
            ["observations", "hypotheses", "missing_evidence"],
        )
        self.assertFalse(analysis_schema["additionalProperties"])

        self.assertEqual(
            recommendation_schema["required"],
            ["recommendations"],
        )
        self.assertFalse(recommendation_schema["additionalProperties"])

        recommendation_item = recommendation_schema["properties"]["recommendations"][
            "items"
        ]
        self.assertIn(
            "requires_human_approval",
            recommendation_item["required"],
        )
        self.assertEqual(
            recommendation_item["properties"]["requires_human_approval"]["enum"],
            [True],
        )

        self.assertEqual(
            [step["status"] for step in self.repository.steps.values()],
            ["SUCCEEDED", "SUCCEEDED", "SUCCEEDED"],
        )

        self.assertEqual(
            [call["status"] for call in self.repository.model_calls.values()],
            ["SUCCEEDED", "SUCCEEDED"],
        )

        self.assertIsNotNone(self.repository.report)

        incident_reader.assert_called_once_with(INCIDENT_ID)
        operations_reader.assert_called_once_with(self.primary)

    def test_invalid_analysis_evidence_reference_fails_audit(self):
        invalid_analysis = dict(self.analysis)
        invalid_analysis["observations"] = [
            {
                "statement": "Unsupported claim.",
                "evidence_keys": ["E-invented-reference"],
            }
        ]

        self.provider.responses = [json.dumps(invalid_analysis)]

        with (
            patch(
                "src.investigation.orchestrator.read_incident",
                return_value=self.evidence[:2],
            ),
            patch(
                "src.investigation.orchestrator.read_operations",
                return_value=self.evidence[2:],
            ),
            self.assertRaises(ValueError),
        ):
            self.orchestrator.investigate(
                INCIDENT_ID,
                EVALUATION_ID,
                "request-invalid-analysis",
            )

        calls = list(self.repository.model_calls.values())

        self.assertEqual(calls[0]["status"], "FAILED")
        self.assertEqual(
            calls[0]["error_code"],
            "INVESTIGATION_VALIDATION_ERROR",
        )
        self.assertEqual(self.repository.case["status"], "FAILED")

    def test_invalid_json_fails_model_audit(self):
        self.provider.responses = ["{invalid json"]

        with (
            patch(
                "src.investigation.orchestrator.read_incident",
                return_value=self.evidence[:2],
            ),
            patch(
                "src.investigation.orchestrator.read_operations",
                return_value=self.evidence[2:],
            ),
            self.assertRaises(ValueError),
        ):
            self.orchestrator.investigate(
                INCIDENT_ID,
                EVALUATION_ID,
                "request-invalid-json",
            )

        call = next(iter(self.repository.model_calls.values()))

        self.assertEqual(call["status"], "FAILED")
        self.assertEqual(self.repository.case["status"], "FAILED")

    def test_provider_connection_failure_is_audited(self):
        self.provider.responses = [ProviderConnectionError("Provider unavailable.")]

        with (
            patch(
                "src.investigation.orchestrator.read_incident",
                return_value=self.evidence[:2],
            ),
            patch(
                "src.investigation.orchestrator.read_operations",
                return_value=self.evidence[2:],
            ),
            self.assertRaises(ProviderConnectionError),
        ):
            self.orchestrator.investigate(
                INCIDENT_ID,
                EVALUATION_ID,
                "request-provider-failure",
            )

        call = next(iter(self.repository.model_calls.values()))

        self.assertEqual(call["status"], "FAILED")
        self.assertEqual(call["error_code"], "MODEL_PROVIDER_ERROR")
        self.assertEqual(self.repository.case["status"], "FAILED")

    def test_invalid_recommendation_requires_human_approval(self):
        invalid_recommendations = {
            "recommendations": [
                {
                    "action": "Execute recovery automatically.",
                    "evidence_keys": [self.primary.evidence_key],
                    "requires_human_approval": False,
                }
            ],
        }

        self.provider.responses = [
            json.dumps(self.analysis),
            json.dumps(invalid_recommendations),
        ]

        with (
            patch(
                "src.investigation.orchestrator.read_incident",
                return_value=self.evidence[:2],
            ),
            patch(
                "src.investigation.orchestrator.read_operations",
                return_value=self.evidence[2:],
            ),
            self.assertRaises(ValueError),
        ):
            self.orchestrator.investigate(
                INCIDENT_ID,
                EVALUATION_ID,
                "request-invalid-recommendation",
            )

        calls = list(self.repository.model_calls.values())

        self.assertEqual(
            [call["status"] for call in calls],
            ["SUCCEEDED", "FAILED"],
        )
        self.assertEqual(self.repository.case["status"], "FAILED")
        self.assertEqual(
            self.repository.steps["step-3"]["status"],
            "FAILED",
        )

    def test_tool_budget_exhaustion_stops_investigation(self):
        self.repository.fail_tool_call = 2

        with (
            patch(
                "src.investigation.orchestrator.read_incident",
                return_value=self.evidence[:2],
            ) as incident_reader,
            patch(
                "src.investigation.orchestrator.read_operations",
            ) as operations_reader,
            self.assertRaises(InvestigationBudgetError),
        ):
            self.orchestrator.investigate(
                INCIDENT_ID,
                EVALUATION_ID,
                "request-tool-budget",
            )

        incident_reader.assert_called_once()
        operations_reader.assert_not_called()

        self.assertEqual(self.provider.calls, 0)
        self.assertEqual(self.repository.case["status"], "FAILED")
        self.assertEqual(
            self.repository.case["error_code"],
            "INVESTIGATION_BUDGET_EXHAUSTED",
        )

    def test_empty_monitoring_evidence_fails_safely(self):
        with (
            patch(
                "src.investigation.orchestrator.read_incident",
                return_value=[],
            ),
            self.assertRaises(ValueError),
        ):
            self.orchestrator.investigate(
                INCIDENT_ID,
                EVALUATION_ID,
                "request-empty-evidence",
            )

        self.assertEqual(self.provider.calls, 0)
        self.assertEqual(self.repository.case["status"], "FAILED")

    def test_missing_primary_incident_evidence_fails_safely(self):
        non_primary = self.evidence[0]

        with (
            patch(
                "src.investigation.orchestrator.read_incident",
                return_value=[non_primary],
            ),
            self.assertRaises(ValueError),
        ):
            self.orchestrator.investigate(
                INCIDENT_ID,
                EVALUATION_ID,
                "request-missing-primary",
            )

        self.assertEqual(self.provider.calls, 0)
        self.assertEqual(self.repository.case["status"], "FAILED")


if __name__ == "__main__":
    unittest.main()
