"""PostgreSQL integration tests for investigation persistence."""

import os
import unittest
from contextlib import contextmanager
from datetime import UTC, datetime
from uuid import uuid4

from src.investigation.contracts import Evidence
from src.investigation.repository import (
    InvestigationBudgetError,
    InvestigationConflictError,
    InvestigationRepository,
    InvestigationStateError,
)
from src.monitoring.alerts import AlertEngine
from src.monitoring.store import MonitoringStore
from src.operations.db import OpsDatabase


@unittest.skipUnless(
    os.environ.get("ENERGYGRID_OPS_RUN_INTEGRATION") == "1",
    "PostgreSQL integration tests require explicit activation.",
)
class TestInvestigationRepository(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if os.environ.get("ENERGYGRID_OPS_DATABASE") != "energygrid_ops_test":
            raise RuntimeError("Investigation tests require energygrid_ops_test.")

        cls.db = OpsDatabase()
        health = cls.db.healthcheck()

        if (
            health["database_name"] != "energygrid_ops_test"
            or health["database_user"] != "energygrid_ops_app"
            or cls.db.config.host != "127.0.0.1"
            or cls.db.config.port != 55480
        ):
            raise RuntimeError(
                "Unsafe investigation integration database configuration."
            )

    def setUp(self):
        # All repository transactions become nested savepoints.
        self.conn = self.enterContext(self.db.transaction())
        self.addCleanup(self.conn.rollback)

        class TransactionalDatabase:
            def __init__(self, connection):
                self.connection = connection

            @contextmanager
            def transaction(self):
                with self.connection.transaction():
                    yield self.connection

        self.repository = InvestigationRepository(TransactionalDatabase(self.conn))

        # Create an independent monitoring fixture in this transaction.
        rule_key = "__m14_fixture_" + uuid4().hex
        store = MonitoringStore(self.conn)

        store.register_rule(
            rule_key,
            1,
            rule_key,
            "PIPELINE_SLA",
            "WARNING",
            {
                "metric_key": "runtime_seconds",
                "operator": "le",
                "threshold": 100,
                "unit": "seconds",
            },
        )

        evaluation, _ = store.evaluate_and_record(
            rule_key,
            1,
            "investigation-test-evidence",
            "TEST",
            datetime(2024, 7, 1, tzinfo=UTC),
            150,
            "seconds",
        )

        self.evaluation_id = evaluation["evaluation_id"]

        opened = AlertEngine(self.conn).process_evaluation(self.evaluation_id)

        self.assertEqual(opened["action"], "OPENED")
        self.assertTrue(opened["alert_created"])

        self.incident_id = opened["incident_id"]
        self.assertIsNotNone(self.incident_id)

        self.case = self.repository.create_case(
            incident_id=self.incident_id,
            trigger_evaluation_id=self.evaluation_id,
            request_key="__m14_test_" + uuid4().hex,
            workflow_version=1,
            model_provider="ollama",
            model_name="qwen2.5:3b",
            max_tool_calls=1,
            max_model_calls=2,
        )

        self.case_id = self.case["case_id"]
        self.repository.start_case(self.case_id)

    def create_step(self, key="test-step", sequence=1):
        return self.repository.create_step(
            self.case_id,
            key,
            sequence,
            "integration-test-agent",
        )

    def create_evidence(self):
        return Evidence.create(
            source_system="OPERATIONS",
            source_reference="test:repository-integration",
            payload={"status": "verified", "records": 10},
        )

    def create_report(self, evidence):
        return {
            "observations": [
                {
                    "statement": "The test evidence was retrieved.",
                    "evidence_keys": [evidence.evidence_key],
                }
            ],
            "hypotheses": [
                {
                    "statement": "The evidence supports the test hypothesis.",
                    "evidence_keys": [evidence.evidence_key],
                    "confidence": "MEDIUM",
                }
            ],
            "missing_evidence": [],
            "recommendations": [
                {
                    "action": "Review the evidence before taking action.",
                    "evidence_keys": [evidence.evidence_key],
                    "requires_human_approval": True,
                }
            ],
        }

    def test_case_creation_is_idempotent(self):
        replay = self.repository.create_case(
            incident_id=self.incident_id,
            trigger_evaluation_id=self.evaluation_id,
            request_key=self.case["request_key"],
            workflow_version=1,
            model_provider="ollama",
            model_name="qwen2.5:3b",
            max_tool_calls=1,
            max_model_calls=2,
        )

        self.assertEqual(replay["case_id"], self.case_id)

    def test_case_creation_rejects_configuration_conflict(self):
        with self.assertRaises(InvestigationConflictError):
            self.repository.create_case(
                incident_id=self.incident_id,
                trigger_evaluation_id=self.evaluation_id,
                request_key=self.case["request_key"],
                workflow_version=2,
                model_provider="ollama",
                model_name="qwen2.5:3b",
                max_tool_calls=1,
                max_model_calls=2,
            )

    def test_case_start_rejects_second_transition(self):
        with self.assertRaises(InvestigationStateError):
            self.repository.start_case(self.case_id)

    def test_step_creation_is_idempotent(self):
        first = self.create_step()
        replay = self.create_step()

        self.assertEqual(first["step_id"], replay["step_id"])

    def test_step_creation_rejects_configuration_conflict(self):
        self.create_step()

        with self.assertRaises(InvestigationConflictError):
            self.create_step(sequence=2)

    def test_step_completion_and_invalid_replay(self):
        step = self.create_step()

        finished = self.repository.finish_step(
            step["step_id"],
            output={"result": "verified"},
        )

        self.assertEqual(finished["status"], "SUCCEEDED")

        with self.assertRaises(InvestigationStateError):
            self.repository.finish_step(step["step_id"])

    def test_evidence_storage_is_idempotent(self):
        evidence = self.create_evidence()

        first = self.repository.store_evidence(
            self.case_id,
            evidence,
        )
        replay = self.repository.store_evidence(
            self.case_id,
            evidence,
        )

        self.assertEqual(first["evidence_id"], replay["evidence_id"])
        self.assertEqual(
            first["payload_sha256"],
            evidence.payload_sha256,
        )

    def test_tool_budget_is_enforced(self):
        self.assertEqual(
            self.repository.reserve_tool_call(self.case_id),
            1,
        )

        with self.assertRaises(InvestigationBudgetError):
            self.repository.reserve_tool_call(self.case_id)

    def test_model_call_audit_lifecycle(self):
        step = self.create_step()

        call = self.repository.reserve_model_call(
            self.case_id,
            step["step_id"],
            "ollama",
            "qwen2.5:3b",
            "a" * 64,
        )

        self.assertEqual(call["status"], "RUNNING")
        self.assertEqual(call["call_number"], 1)

        finished = self.repository.finish_model_call(
            call["model_call_id"],
            "SUCCEEDED",
            response_sha256="b" * 64,
            input_tokens=100,
            output_tokens=50,
        )

        self.assertEqual(finished["status"], "SUCCEEDED")
        self.assertEqual(finished["output_tokens"], 50)

        with self.assertRaises(InvestigationStateError):
            self.repository.finish_model_call(
                call["model_call_id"],
                "SUCCEEDED",
                response_sha256="b" * 64,
            )

    def test_model_call_rejects_unconfigured_provider(self):
        step = self.create_step()

        with self.assertRaises(InvestigationBudgetError):
            self.repository.reserve_model_call(
                self.case_id,
                step["step_id"],
                "different-provider",
                "qwen2.5:3b",
                "a" * 64,
            )

    def test_report_persistence_is_idempotent(self):
        evidence = self.create_evidence()
        self.repository.store_evidence(self.case_id, evidence)

        report = self.create_report(evidence)
        known_evidence = {evidence.evidence_key}

        first = self.repository.store_report(
            self.case_id,
            report,
            known_evidence,
        )
        replay = self.repository.store_report(
            self.case_id,
            report,
            known_evidence,
        )

        self.assertEqual(first["report_id"], replay["report_id"])

    def test_report_rejects_unknown_evidence(self):
        report = {
            "observations": [
                {
                    "statement": "Unsupported observation.",
                    "evidence_keys": ["E-unknown"],
                }
            ],
            "hypotheses": [],
            "missing_evidence": [],
            "recommendations": [],
        }

        with self.assertRaises(ValueError):
            self.repository.store_report(
                self.case_id,
                report,
                set(),
            )

    def test_success_requires_at_least_one_step(self):
        evidence = self.create_evidence()
        self.repository.store_evidence(self.case_id, evidence)
        self.repository.store_report(
            self.case_id,
            self.create_report(evidence),
            {evidence.evidence_key},
        )

        with self.assertRaises(InvestigationStateError):
            self.repository.finish_case(
                self.case_id,
                "SUCCEEDED",
            )

    def test_success_rejects_failed_step(self):
        evidence = self.create_evidence()
        self.repository.store_evidence(self.case_id, evidence)
        self.repository.store_report(
            self.case_id,
            self.create_report(evidence),
            {evidence.evidence_key},
        )

        step = self.create_step()
        self.repository.finish_step(
            step["step_id"],
            status="FAILED",
            error_code="TEST_FAILURE",
        )

        with self.assertRaises(InvestigationStateError):
            self.repository.finish_case(
                self.case_id,
                "SUCCEEDED",
            )

    def test_success_requires_report_and_completed_steps(self):
        step = self.create_step()

        with self.assertRaises(InvestigationStateError):
            self.repository.finish_case(
                self.case_id,
                "SUCCEEDED",
            )

        self.repository.finish_step(
            step["step_id"],
            output={"result": "completed"},
        )

        evidence = self.create_evidence()
        self.repository.store_evidence(self.case_id, evidence)
        self.repository.store_report(
            self.case_id,
            self.create_report(evidence),
            {evidence.evidence_key},
        )

        finished = self.repository.finish_case(
            self.case_id,
            "SUCCEEDED",
        )

        self.assertEqual(finished["status"], "SUCCEEDED")

    def test_failed_case_requires_error_code(self):
        with self.assertRaises(ValueError):
            self.repository.finish_case(
                self.case_id,
                "FAILED",
            )

        finished = self.repository.finish_case(
            self.case_id,
            "FAILED",
            error_code="TEST_FAILURE",
        )

        self.assertEqual(finished["status"], "FAILED")
        self.assertEqual(finished["error_code"], "TEST_FAILURE")


if __name__ == "__main__":
    unittest.main()
