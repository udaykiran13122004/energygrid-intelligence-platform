"""Offline Streamlit application and navigation tests."""

import unittest
from pathlib import Path
from unittest.mock import patch

import streamlit as st
from streamlit.testing.v1 import AppTest

from src.dashboard import energy_queries, queries

ROOT = Path(__file__).resolve().parents[2]
APP = ROOT / "src" / "dashboard" / "app.py"

PAGES = (
    "Executive Overview",
    "Pipeline Operations",
    "Data Quality Intelligence",
    "Incident Monitoring",
    "AI Investigation Intelligence",
    "Platform Health",
    "Energy Analytics Intelligence",
)


class TestDashboardUI(unittest.TestCase):
    def setUp(self):
        st.cache_data.clear()
        self.addCleanup(st.cache_data.clear)

        fixtures = {
            "get_overview": {
                "pipeline_runs": 12,
                "quality_checks": 24,
                "incidents": 0,
                "investigation_cases": 0,
            },
            "get_operational_summary": {
                "pipeline_status": [],
                "quality_results": [],
                "recent_runs": [],
            },
            "get_pipeline_inventory": {
                "pipelines": [],
                "runs": [],
            },
            "get_quality_inventory": [],
            "get_monitoring_inventory": {
                "summary": {
                    "enabled_rules": 0,
                    "evaluations": 0,
                    "metric_samples": 0,
                    "active_incidents": 0,
                    "critical_incidents": 0,
                    "resolved_incidents": 0,
                    "alerts": 0,
                    "latest_evaluation": None,
                },
                "rules": [],
                "incidents": [],
                "evaluations": [],
                "alerts": [],
            },
            "get_investigation_inventory": {
                "summary": {
                    "cases": 0,
                    "succeeded": 0,
                    "failed": 0,
                    "model_calls": 0,
                    "evidence": 0,
                    "reports": 0,
                },
                "cases": [],
                "usage": [],
            },
            "get_database_health": {
                "database_name": "energygrid_ops",
                "username": "energygrid_dashboard_app",
                "server_version": "17.12",
                "timezone": "UTC",
                "read_only": "on",
                "checked_at": "Synthetic test timestamp",
            },
        }

        self.mocks = {}

        for name, result in fixtures.items():
            patcher = patch.object(queries, name, return_value=result)
            self.mocks[name] = patcher.start()
            self.addCleanup(patcher.stop)

        inventory_patch = patch.object(
            energy_queries,
            "get_energy_inventory",
            return_value=[],
        )
        inventory_patch.start()
        self.addCleanup(inventory_patch.stop)

        postgres_guard = patch(
            "src.dashboard.db.psycopg.connect",
            side_effect=AssertionError("Live PostgreSQL connection forbidden"),
        )
        postgres_guard.start()
        self.addCleanup(postgres_guard.stop)

        snowflake_guard = patch(
            "src.dashboard.snowflake_db.snowflake.connector.connect",
            side_effect=AssertionError("Live Snowflake connection forbidden"),
        )
        snowflake_guard.start()
        self.addCleanup(snowflake_guard.stop)

    def start_app(self):
        app = AppTest.from_file(str(APP), default_timeout=30).run()

        self.assertEqual(len(app.exception), 0)
        return app

    def select_page(self, app, page):
        app.sidebar.radio[0].set_value(page).run()
        self.assertEqual(len(app.exception), 0)
        self.assertEqual(len(app.error), 0)
        self.assertEqual(app.sidebar.radio[0].value, page)

    def test_navigation_inventory(self):
        app = self.start_app()

        self.assertEqual(
            tuple(app.sidebar.radio[0].options),
            PAGES,
        )

    def test_executive_overview(self):
        app = self.start_app()

        self.assertEqual(len(app.error), 0)

        markup = "\n".join(element.value for element in app.markdown)

        self.assertIn("Pipeline executions", markup)
        self.assertIn("Quality validations", markup)
        self.assertRegex(markup, r">\s*12\s*<")
        self.assertRegex(markup, r">\s*24\s*<")

    def test_pipeline_operations_empty_state(self):
        app = self.start_app()
        self.select_page(app, "Pipeline Operations")

    def test_quality_empty_state(self):
        app = self.start_app()
        self.select_page(app, "Data Quality Intelligence")

    def test_monitoring_empty_state(self):
        app = self.start_app()
        self.select_page(app, "Incident Monitoring")

    def test_investigation_empty_state(self):
        app = self.start_app()
        self.select_page(app, "AI Investigation Intelligence")

    def test_platform_health(self):
        app = self.start_app()
        self.select_page(app, "Platform Health")

        values = {metric.label: metric.value for metric in app.metric}

        self.assertEqual(values["Access mode"], "Read-only")
        self.assertEqual(values["Timezone"], "UTC")

    def test_energy_empty_state(self):
        app = self.start_app()
        self.select_page(app, "Energy Analytics Intelligence")

        messages = [element.value for element in app.info]

        self.assertIn(
            "No analytical datasets available.",
            messages,
        )

    def test_database_error_is_sanitized(self):
        self.mocks["get_overview"].side_effect = RuntimeError(
            "SYNTHETIC_INTERNAL_ERROR_DETAIL"
        )

        app = self.start_app()

        self.assertEqual(len(app.error), 1)

        message = app.error[0].value

        self.assertIn("Dashboard data is unavailable", message)
        self.assertNotIn("SYNTHETIC_INTERNAL_ERROR_DETAIL", message)

    def test_refresh_reloads_overview(self):
        app = self.start_app()

        overview = self.mocks["get_overview"]
        previous_calls = overview.call_count

        button = next(
            item for item in app.sidebar.button if item.label == "Refresh data"
        )

        button.click().run()

        self.assertEqual(len(app.exception), 0)
        self.assertEqual(len(app.error), 0)
        self.assertGreater(overview.call_count, previous_calls)

    def test_refresh_clears_advanced_energy_cache(self):
        app = self.start_app()

        with patch(
            "src.dashboard.advanced_energy_page.load_advanced_energy.clear"
        ) as clear:
            button = next(
                item for item in app.sidebar.button if item.label == "Refresh data"
            )

            button.click().run()

        self.assertEqual(len(app.exception), 0)
        self.assertEqual(len(app.error), 0)
        clear.assert_called_once()


if __name__ == "__main__":
    unittest.main()
