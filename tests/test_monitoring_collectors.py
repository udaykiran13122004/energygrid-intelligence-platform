"""Regression tests for monitoring collectors and analyzers."""

import json
import unittest

from datetime import datetime, timezone, timedelta
from pathlib import Path
from uuid import uuid4

from src.monitoring.snowflake import (
    extract_payload,
    monitoring_query,
)

from src.monitoring.snowflake_quality import (
    read_contract,
    observed_contract,
)

from src.monitoring.dbt_quality import analyze_dbt_results

from src.monitoring.pipeline_health import (
    pipeline_measurements,
    build_pipeline_checks,
)


class SnowflakeCollectorTests(unittest.TestCase):

    def test_warehouse_contract(self):

        root = Path(__file__).resolve().parents[1]

        path = (
            root / "sql/snowflake/milestone_12/"
            "02_incremental_landing_tables.sql"
        )

        contracts = read_contract(path.read_text())

        self.assertEqual(len(contracts), 5)

        self.assertEqual(
            sum(len(columns) for columns in contracts.values()),
            107,
        )

    def test_observed_schema_normalization(self):

        columns = observed_contract(
            [{
                "TABLE_NAME": "FUEL_OBSERVATIONS",
                "COLUMN_NAME": "GENERATION_MWH",
                "ORDINAL_POSITION": 1,
                "DATA_TYPE": "NUMBER",
                "NUMERIC_PRECISION": 24,
                "NUMERIC_SCALE": 8,
                "IS_NULLABLE": "YES",
            }],
            "fuel_observations",
        )

        self.assertEqual(columns, [{
            "name": "GENERATION_MWH",
            "data_type": "NUMBER(24,8)",
            "nullable": True,
        }])

    def test_missing_schema(self):

        self.assertIsNone(
            observed_contract([], "fuel_observations")
        )

    def test_extract_payload(self):

        payload = {"RUN_ID": "fixture", "CORE": []}

        output = (
            '[{"status":"Statement executed successfully."}]\n'
            + json.dumps([{
                "MONITORING_PAYLOAD": json.dumps(payload)
            }])
        )

        self.assertEqual(
            extract_payload(output), payload
        )

    def test_ambiguous_payload_rejected(self):

        output = json.dumps([
            {"MONITORING_PAYLOAD": {"id": 1}},
            {"MONITORING_PAYLOAD": {"id": 2}},
        ])

        with self.assertRaises(RuntimeError):

            extract_payload(output)

    def test_invalid_run_identifier(self):

        with self.assertRaises(ValueError):

            monitoring_query(
                "invalid-identifier",
                "2024-07-01",
                "2024-07-02",
            )


class DbtCollectorTests(unittest.TestCase):

    def setUp(self):

        self.transfer = "a" * 32
        self.invocation = str(uuid4())

        self.manifest = {
            "metadata": {"invocation_id": self.invocation},
            "nodes": {
                "test.first": {"resource_type": "test"},
                "test.second": {"resource_type": "test"},
                "model.example": {"resource_type": "model"},
            },
        }

        self.results = {
            "metadata": {
                "invocation_id": self.invocation,
                "generated_at": "2024-07-02T00:00:00Z",
            },
            "args": {
                "which": "test",
                "vars": {"transfer_run_id": self.transfer},
            },
            "elapsed_time": 2.5,
            "results": [
                {
                    "unique_id": "test.first",
                    "status": "pass",
                    "execution_time": 1.2,
                },
                {
                    "unique_id": "test.second",
                    "status": "pass",
                    "execution_time": 0.8,
                },
            ],
        }

    def analyze(self):

        return analyze_dbt_results(
            self.manifest,
            self.results,
            self.transfer,
        )

    def test_successful_execution(self):

        report = self.analyze()

        self.assertEqual(report["expected_count"], 2)
        self.assertEqual(report["non_pass_count"], 0)

    def test_failed_execution(self):

        self.results["results"][0]["status"] = "fail"

        report = self.analyze()

        self.assertEqual(report["non_pass_count"], 1)
        self.assertEqual(report["tests"][0]["non_pass"], 1)

    def test_missing_execution(self):

        self.results["results"].pop()

        report = self.analyze()

        self.assertEqual(report["missing_count"], 1)
        self.assertIsNone(report["tests"][1]["non_pass"])

    def test_duplicate_result_rejected(self):

        self.results["results"].append(
            self.results["results"][0]
        )

        with self.assertRaises(ValueError):

            self.analyze()

    def test_invocation_mismatch_rejected(self):

        self.results["metadata"]["invocation_id"] = str(
            uuid4()
        )

        with self.assertRaises(ValueError):

            self.analyze()


class PipelineHealthTests(unittest.TestCase):

    def setUp(self):

        self.observed_at = datetime(
            2024, 7, 2, tzinfo=timezone.utc
        )

        self.run = {
            "pipeline_key": "energygrid_incremental_pipeline",
            "trigger_type": "MANUAL",
            "status": "RUNNING",
            "created_at": (
                self.observed_at - timedelta(hours=7)
            ),
            "started_at": (
                self.observed_at - timedelta(hours=7)
            ),
            "finished_at": None,
            "latest_task_statuses": ["SUCCEEDED"],
        }

    def test_running_pipeline_measurements(self):

        result = pipeline_measurements(
            self.run, self.observed_at
        )

        self.assertEqual(
            result["execution_seconds"], 25200
        )

        self.assertIsNone(result["terminal_failure"])

        self.assertEqual(result["latest_task_failures"], 0)

    def test_failed_pipeline_measurements(self):

        self.run["status"] = "FAILED"
        self.run["finished_at"] = self.observed_at
        self.run["latest_task_statuses"] = ["FAILED"]

        result = pipeline_measurements(
            self.run, self.observed_at
        )

        self.assertEqual(result["terminal_failure"], 1)
        self.assertEqual(result["latest_task_failures"], 1)

    def test_invalid_runtime_rejected(self):

        self.run["started_at"] = (
            self.observed_at + timedelta(seconds=1)
        )

        with self.assertRaises(ValueError):

            pipeline_measurements(
                self.run, self.observed_at
            )

    def test_pipeline_policy(self):

        checks = build_pipeline_checks(
            self.run, self.observed_at
        )

        runtime = next(
            check for check in checks
            if check["settings"]["metric_key"]
            == "execution_seconds"
        )

        self.assertEqual(
            runtime["settings"]["threshold"], 14400
        )

        self.assertEqual(runtime["severity"], "WARNING")


if __name__ == "__main__":
    unittest.main()
