"""Offline populated-data dashboard regression tests."""

import unittest
from datetime import UTC, date, datetime, timedelta
from unittest.mock import patch

import streamlit as st
from streamlit.testing.v1 import AppTest

NOW = datetime(2026, 12, 28, 12, tzinfo=UTC)
START = NOW - timedelta(minutes=2)
DAY = date(2024, 1, 1)

RUN_ID = "00000000-0000-4000-8000-000000000001"
INCIDENT_ID = "00000000-0000-4000-8000-000000000002"
CASE_ID = "00000000-0000-4000-8000-000000000003"


class TestPopulatedPages(unittest.TestCase):
    def setUp(self):
        st.cache_data.clear()
        self.addCleanup(st.cache_data.clear)

        for target in (
            "src.dashboard.db.psycopg.connect",
            "src.dashboard.snowflake_db.snowflake.connector.connect",
        ):
            patcher = patch(
                target,
                side_effect=AssertionError("Live database access forbidden"),
            )
            patcher.start()
            self.addCleanup(patcher.stop)

    def render(self, module, function, fixtures):
        for name, value in fixtures.items():
            patcher = patch(
                f"src.dashboard.{module}.{name}",
                return_value=value,
            )
            patcher.start()
            self.addCleanup(patcher.stop)

        source = f"from src.dashboard.{module} import {function}\n{function}()\n"

        app = AppTest.from_string(
            source,
            default_timeout=30,
        ).run()

        self.assertEqual(
            len(app.exception),
            0,
            str(app.exception),
        )
        self.assertEqual(len(app.error), 0)

        return app

    def markup(self, app):
        return "\n".join(element.value for element in app.markdown)

    def metrics(self, app):
        return {metric.label: metric.value for metric in app.metric}

    def test_pipeline_populated(self):
        completed = {
            "run_id": RUN_ID,
            "pipeline_key": "synthetic_ingestion",
            "status": "SUCCEEDED",
            "trigger_type": "MANUAL",
            "started_at": START,
            "finished_at": NOW,
            "duration_seconds": 120,
            "running_age_seconds": None,
        }

        running = {
            **completed,
            "run_id": CASE_ID,
            "status": "RUNNING",
            "finished_at": None,
            "duration_seconds": None,
            "running_age_seconds": 90000,
        }

        tasks = [
            {
                "task_key": "extract",
                "attempt_number": 1,
                "status": "SUCCEEDED",
                "started_at": START,
                "finished_at": NOW,
                "records_written": 1000,
            },
            {
                "task_key": "validate",
                "attempt_number": 1,
                "status": "SUCCEEDED",
                "started_at": START,
                "finished_at": NOW,
                "records_written": None,
            },
        ]

        app = self.render(
            "pipeline_page",
            "render_pipeline_operations",
            {
                "load_pipeline_inventory": {
                    "pipelines": [],
                    "runs": [completed, running],
                },
                "load_pipeline_tasks": tasks,
            },
        )

        values = self.metrics(app)

        self.assertEqual(values["Task attempts"], "2")
        self.assertEqual(values["Succeeded"], "2")
        self.assertEqual(values["Recorded writes"], "1,000")

        self.assertIn("120.00 s", self.markup(app))
        self.assertGreaterEqual(len(app.warning), 1)
        self.assertGreaterEqual(len(app.get("plotly_chart")), 4)

    def test_quality_populated(self):
        passed = {
            "pipeline_key": "synthetic_ingestion",
            "check_key": "schema_validation",
            "result": "PASSED",
            "severity": "ERROR",
            "attempt_number": 1,
            "checked_at": NOW,
            "expected_type": "number",
            "observed_type": "number",
            "run_id": RUN_ID,
        }

        failed = {
            **passed,
            "check_key": "null_validation",
            "result": "FAILED",
        }

        app = self.render(
            "quality_page",
            "render_data_quality",
            {
                "load_quality_inventory": [passed, failed],
            },
        )

        self.assertIn("50.0%", self.markup(app))
        self.assertIn(
            "1 failed validation attempts",
            self.markup(app),
        )
        self.assertGreaterEqual(len(app.get("plotly_chart")), 6)

    def test_quality_result_filter(self):
        record = {
            "pipeline_key": "synthetic_ingestion",
            "check_key": "schema_validation",
            "result": "PASSED",
            "severity": "ERROR",
            "attempt_number": 1,
            "checked_at": NOW,
            "expected_type": "number",
            "observed_type": "number",
            "run_id": RUN_ID,
        }

        app = self.render(
            "quality_page",
            "render_data_quality",
            {
                "load_quality_inventory": [
                    record,
                    {**record, "result": "FAILED"},
                ],
            },
        )

        result_filter = next(
            item for item in app.multiselect if item.label == "Validation result"
        )

        result_filter.set_value(["PASSED"]).run()

        self.assertEqual(len(app.exception), 0)
        self.assertEqual(len(app.error), 0)
        self.assertIn("100.0%", self.markup(app))

        self.assertIn(
            "No explicit FAILED results in the selected records.",
            [item.value for item in app.info],
        )

    def test_incident_populated(self):
        inventory = {
            "summary": {
                "enabled_rules": 1,
                "evaluations": 2,
                "metric_samples": 2,
                "active_incidents": 1,
                "critical_incidents": 1,
                "resolved_incidents": 0,
                "alerts": 1,
                "latest_evaluation": NOW,
            },
            "rules": [
                {
                    "rule_key": "synthetic_freshness",
                    "category": "FRESHNESS",
                    "is_enabled": True,
                }
            ],
            "incidents": [
                {
                    "incident_id": INCIDENT_ID,
                    "rule_key": "synthetic_freshness",
                    "status": "OPEN",
                    "severity": "CRITICAL",
                    "lifecycle_hours": 2.5,
                }
            ],
            "evaluations": [
                {
                    "source_system": "POSTGRES",
                    "result": "FAILED",
                }
            ],
            "alerts": [
                {
                    "severity": "CRITICAL",
                    "created_at": NOW,
                }
            ],
        }

        app = self.render(
            "incident_page",
            "render_incident_monitoring",
            {
                "load_monitoring_inventory": inventory,
                "load_incident_events": [
                    {
                        "occurred_at": NOW,
                        "event_type": "OPENED",
                    }
                ],
            },
        )

        values = self.metrics(app)

        self.assertEqual(values["Rule evaluations"], "2")
        self.assertEqual(values["Generated alerts"], "1")
        self.assertGreaterEqual(len(app.get("plotly_chart")), 6)
        self.assertEqual(len(app.warning), 0)

    def test_investigation_populated(self):
        inventory = {
            "summary": {
                "cases": 1,
                "succeeded": 1,
                "failed": 0,
                "model_calls": 1,
                "evidence": 1,
                "reports": 1,
            },
            "cases": [
                {
                    "case_id": CASE_ID,
                    "model_name": "synthetic_model",
                    "status": "SUCCEEDED",
                    "tool_calls_used": 2,
                    "max_tool_calls": 5,
                    "model_calls_used": 1,
                    "max_model_calls": 3,
                }
            ],
            "usage": [
                {
                    "model_name": "synthetic_model",
                    "status": "SUCCEEDED",
                    "calls": 1,
                }
            ],
        }

        details = {
            "steps": [
                {
                    "step_key": "collect_evidence",
                    "status": "SUCCEEDED",
                    "started_at": START,
                    "finished_at": NOW,
                }
            ],
            "evidence": [{"evidence_key": "synthetic_evidence"}],
            "events": [{"event_type": "COMPLETED"}],
            "reports": [{"report_sha256": "a" * 64}],
        }

        app = self.render(
            "investigation_page",
            "render_ai_investigations",
            {
                "load_investigation_inventory": inventory,
                "load_investigation_details": details,
            },
        )

        values = self.metrics(app)

        self.assertEqual(values["Generated reports"], "1")
        self.assertEqual(values["Failed investigations"], "0")
        self.assertEqual(values["Access mode"], "Read-only")
        self.assertGreaterEqual(len(app.get("plotly_chart")), 3)
        self.assertEqual(len(app.get("progress")), 2)

    def test_energy_demand_populated(self):
        dataset = {
            "SOURCE_TRANSFER_RUN_ID": RUN_ID,
            "ANALYTICAL_RULE_VERSION": "1.0.0",
            "DEMAND_MART_VERSION": "1.0.0",
            "START_DATE": DAY,
            "END_DATE": DAY + timedelta(days=2),
            "AUTHORITIES": 1,
            "RECORDS": 2,
        }

        complete = {
            "GRID_DATE_UTC": DAY,
            "MEAN_DEMAND_MW": 1000,
            "PEAK_DEMAND_MW": 1500,
            "COMPLETE_DAILY_DEMAND_MWH": 24000,
            "VALID_DEMAND_COVERAGE_PCT": 100,
            "VALID_DEMAND_HOURS": 24,
            "EXPECTED_HOURS": 24,
            "OBSERVED_HOURS": 24,
            "IS_COMPLETE_DEMAND_DAY": True,
            "DAILY_COVERAGE_STATUS": "COMPLETE",
        }

        incomplete = {
            **complete,
            "GRID_DATE_UTC": DAY + timedelta(days=2),
            "PEAK_DEMAND_MW": 1800,
            "COMPLETE_DAILY_DEMAND_MWH": None,
            "VALID_DEMAND_COVERAGE_PCT": 50,
            "VALID_DEMAND_HOURS": 12,
            "OBSERVED_HOURS": 12,
            "IS_COMPLETE_DEMAND_DAY": False,
            "DAILY_COVERAGE_STATUS": "INCOMPLETE",
        }

        with patch("src.dashboard.energy_page.render_advanced_energy"):
            app = self.render(
                "energy_page",
                "render_energy_analytics",
                {
                    "load_energy_inventory": [dataset],
                    "load_energy_authorities": [
                        {
                            "BALANCING_AUTHORITY_KEY": "CISO",
                            "BALANCING_AUTHORITY": "CISO",
                            "SOURCE_REGION": "CAL",
                        }
                    ],
                    "load_daily_demand": [
                        complete,
                        incomplete,
                    ],
                },
            )

        markup = self.markup(app)

        self.assertIn("50.00%", markup)
        self.assertIn("24.00 GWh", markup)
        self.assertIn("1,800.00 MW", markup)
        self.assertIn("75.00%", markup)

        self.assertTrue(any("1 calendar dates" in item.value for item in app.warning))

        self.assertGreaterEqual(len(app.get("plotly_chart")), 4)

    def test_generation_mix_populated(self):
        records = [
            {
                "GRID_MONTH_UTC": DAY,
                "GENERATION_CATEGORY": "RENEWABLE",
                "NET_GENERATION_MWH": 3000,
                "POSITIVE_GENERATION_MWH": 3000,
                "NEGATIVE_GENERATION_MWH": 0,
            },
            {
                "GRID_MONTH_UTC": DAY,
                "GENERATION_CATEGORY": "FOSSIL_FUEL",
                "NET_GENERATION_MWH": 7000,
                "POSITIVE_GENERATION_MWH": 7000,
                "NEGATIVE_GENERATION_MWH": 0,
            },
        ]

        source = (
            "import datetime\n"
            "from src.dashboard.advanced_energy_page "
            "import render_generation\n"
            f"render_generation({records!r})\n"
        )

        app = AppTest.from_string(
            source,
            default_timeout=30,
        ).run()

        self.assertEqual(len(app.exception), 0)
        self.assertEqual(len(app.error), 0)

        self.assertIn("10.00 GWh", self.markup(app))
        self.assertIn("30.00%", self.markup(app))
        self.assertEqual(len(app.get("plotly_chart")), 2)


if __name__ == "__main__":
    unittest.main()
