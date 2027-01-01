"""Offline tests for dashboard security and analytical contracts."""

import tempfile
import unittest
from datetime import date, datetime, timedelta
from pathlib import Path
from unittest.mock import MagicMock, patch

from src.dashboard import (
    advanced_energy_queries,
    db,
    energy_queries,
    queries,
    snowflake_db,
)


class TestPostgresCredentials(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)

        self.path = Path(directory.name) / "credential"

        patcher = patch.object(db, "PASSWORD_FILE", self.path)
        patcher.start()
        self.addCleanup(patcher.stop)

    def create_credential(self, content, mode=0o600):
        self.path.write_text(content, encoding="utf-8")
        self.path.chmod(mode)

    def test_valid_credential(self):
        self.create_credential("synthetic-test-value\n")
        self.assertEqual(db.read_password(), "synthetic-test-value")

    def test_missing_credential(self):
        with self.assertRaisesRegex(RuntimeError, "missing"):
            db.read_password()

    def test_empty_credential(self):
        self.create_credential("  \n")
        with self.assertRaisesRegex(RuntimeError, "empty"):
            db.read_password()

    def test_unsafe_permissions(self):
        self.create_credential("synthetic-test-value", 0o644)
        with self.assertRaisesRegex(RuntimeError, "permissions"):
            db.read_password()

    def test_symlink_rejected(self):
        target = self.path.parent / "target"
        target.touch()
        target.chmod(0o600)
        self.path.symlink_to(target)

        with self.assertRaisesRegex(RuntimeError, "Invalid"):
            db.read_password()


class TestPostgresConnection(unittest.TestCase):
    def setUp(self):
        self.conn = MagicMock()

        self.identity = {
            "username": "energygrid_dashboard_app",
            "database_name": "energygrid_ops",
            "read_only": "on",
        }

        self.conn.execute.return_value.fetchone.return_value = self.identity

        password_patch = patch.object(
            db, "read_password", return_value="synthetic-test-value"
        )
        password_patch.start()
        self.addCleanup(password_patch.stop)

        connect_patch = patch.object(db.psycopg, "connect")
        self.connect = connect_patch.start()
        self.addCleanup(connect_patch.stop)

        self.connect.return_value.__enter__.return_value = self.conn

    def test_read_only_session(self):
        with db.dashboard_connection() as connection:
            self.assertIs(connection, self.conn)
            self.assertTrue(connection.read_only)

        self.conn.rollback.assert_called_once()

        settings = self.connect.call_args.kwargs
        self.assertFalse(settings["autocommit"])
        self.assertEqual(settings["connect_timeout"], 10)
        self.assertEqual(settings["user"], "energygrid_dashboard_app")

    def test_unsafe_identity_rejected(self):
        for key, value in (
            ("username", "unexpected_user"),
            ("database_name", "unexpected_database"),
            ("read_only", "off"),
        ):
            with self.subTest(key=key):
                self.conn.execute.return_value.fetchone.return_value = {
                    **self.identity,
                    key: value,
                }

                with (
                    self.assertRaisesRegex(RuntimeError, "Unsafe"),
                    db.dashboard_connection(),
                ):
                    self.fail("Unsafe session was accepted")

    def test_rollback_after_query_failure(self):
        with (
            self.assertRaisesRegex(ValueError, "synthetic failure"),
            db.dashboard_connection(),
        ):
            raise ValueError("synthetic failure")

        self.conn.rollback.assert_called_once()


class TestSnowflakeConfiguration(unittest.TestCase):
    def test_default_configuration(self):
        config = snowflake_db.SnowflakeDashboardConfig.from_env(
            {"ENERGYGRID_DASHBOARD_SNOWFLAKE_ACCOUNT": "test-account"}
        )

        self.assertEqual(config.account, "test-account")
        self.assertEqual(config.role, "ENERGYGRID_DASHBOARD_READER")
        self.assertEqual(config.schema, "DBT_DEV_MART")

    def test_missing_account_rejected(self):
        with self.assertRaisesRegex(RuntimeError, "account"):
            snowflake_db.SnowflakeDashboardConfig.from_env({})

    def test_invalid_account_rejected(self):
        with self.assertRaisesRegex(RuntimeError, "account"):
            snowflake_db.SnowflakeDashboardConfig(account="https://invalid.example")

    def test_custom_configuration(self):
        config = snowflake_db.SnowflakeDashboardConfig.from_env(
            {
                "ENERGYGRID_DASHBOARD_SNOWFLAKE_ACCOUNT": "test-account",
                "ENERGYGRID_DASHBOARD_SNOWFLAKE_USER": "CUSTOM_APP",
                "ENERGYGRID_DASHBOARD_SNOWFLAKE_ROLE": "CUSTOM_READER",
                "ENERGYGRID_DASHBOARD_SNOWFLAKE_WAREHOUSE": "CUSTOM_WH",
                "ENERGYGRID_DASHBOARD_SNOWFLAKE_DATABASE": "CUSTOM_DB",
                "ENERGYGRID_DASHBOARD_SNOWFLAKE_SCHEMA": "CUSTOM_MART",
            }
        )

        self.assertEqual(config.user, "CUSTOM_APP")
        self.assertEqual(config.role, "CUSTOM_READER")
        self.assertEqual(config.warehouse, "CUSTOM_WH")
        self.assertEqual(config.database, "CUSTOM_DB")
        self.assertEqual(config.schema, "CUSTOM_MART")

    def test_privileged_role_rejected(self):
        for role in (
            "ACCOUNTADMIN",
            "SYSADMIN",
            "SECURITYADMIN",
            "USERADMIN",
            "ORGADMIN",
            "PUBLIC",
        ):
            with (
                self.subTest(role=role),
                self.assertRaisesRegex(RuntimeError, "Unsafe"),
            ):
                snowflake_db.SnowflakeDashboardConfig(
                    account="test-account",
                    role=role,
                )

    def test_invalid_identifier_rejected(self):
        with self.assertRaisesRegex(RuntimeError, "identifier"):
            snowflake_db.SnowflakeDashboardConfig(
                account="test-account",
                schema="invalid schema",
            )


class TestSnowflakeConnection(unittest.TestCase):
    def setUp(self):
        self.config = snowflake_db.SnowflakeDashboardConfig(
            account="synthetic-account",
        )

        config_patch = patch.object(
            snowflake_db.SnowflakeDashboardConfig,
            "from_env",
            return_value=self.config,
        )
        config_patch.start()
        self.addCleanup(config_patch.stop)

        self.conn = MagicMock()
        self.cursor = self.conn.cursor.return_value.__enter__.return_value

        self.cursor.fetchone.return_value = (
            self.config.user,
            self.config.role,
            self.config.warehouse,
            self.config.database,
            self.config.schema,
        )

        key_patch = patch.object(
            snowflake_db, "load_private_key", return_value=b"synthetic-key"
        )
        key_patch.start()
        self.addCleanup(key_patch.stop)

        connect_patch = patch.object(
            snowflake_db.snowflake.connector,
            "connect",
            return_value=self.conn,
        )
        self.connect = connect_patch.start()
        self.addCleanup(connect_patch.stop)

    def test_valid_session(self):
        with snowflake_db.snowflake_connection() as connection:
            self.assertIs(connection, self.conn)

        self.conn.close.assert_called_once()

        settings = self.connect.call_args.kwargs
        self.assertEqual(settings["authenticator"], "SNOWFLAKE_JWT")
        self.assertEqual(settings["role"], self.config.role)
        self.assertEqual(settings["login_timeout"], 30)
        self.assertEqual(settings["network_timeout"], 60)

        self.cursor.execute.assert_any_call("USE SECONDARY ROLES NONE")

    def test_unexpected_identity_rejected(self):
        self.cursor.fetchone.return_value = ("unexpected",) * 5

        with (
            self.assertRaisesRegex(RuntimeError, "identity"),
            snowflake_db.snowflake_connection(),
        ):
            self.fail("Unexpected identity was accepted")

        self.conn.close.assert_called_once()

    def test_cleanup_after_failure(self):
        with (
            self.assertRaisesRegex(ValueError, "synthetic failure"),
            snowflake_db.snowflake_connection(),
        ):
            raise ValueError("synthetic failure")

        self.conn.close.assert_called_once()


class TestDateValidation(unittest.TestCase):
    def test_same_day(self):
        day = date(2024, 7, 1)
        energy_queries.validate_date_range(day, day)

    def test_maximum_supported_range(self):
        start = date(2024, 1, 1)
        energy_queries.validate_date_range(start, start + timedelta(days=1095))

    def test_excessive_range(self):
        start = date(2024, 1, 1)
        with self.assertRaisesRegex(ValueError, "limit"):
            energy_queries.validate_date_range(start, start + timedelta(days=1096))

    def test_reversed_range(self):
        with self.assertRaisesRegex(ValueError, "exceeds"):
            energy_queries.validate_date_range(date(2024, 7, 2), date(2024, 7, 1))

    def test_invalid_start_type(self):
        with self.assertRaisesRegex(ValueError, "start"):
            energy_queries.validate_date_range("2024-07-01", date(2024, 7, 2))

    def test_invalid_end_type(self):
        with self.assertRaisesRegex(ValueError, "end"):
            energy_queries.validate_date_range(date(2024, 7, 1), None)

    def test_datetime_rejected(self):
        with self.assertRaisesRegex(ValueError, "start"):
            energy_queries.validate_date_range(datetime(2024, 7, 1), date(2024, 7, 2))


class TestQueryContracts(unittest.TestCase):
    def test_operational_parameter_binding(self):
        conn = MagicMock()
        identifier = "synthetic-identifier"

        with patch.object(queries, "dashboard_connection") as factory:
            factory.return_value.__enter__.return_value = conn

            for function in (
                queries.get_pipeline_tasks,
                queries.get_incident_events,
            ):
                with self.subTest(function=function.__name__):
                    function(identifier)

                    query, parameters = conn.execute.call_args.args

                    self.assertIn("%s::uuid", query)
                    self.assertNotIn(identifier, query)
                    self.assertEqual(parameters, (identifier,))

    def test_investigation_parameter_binding(self):
        conn = MagicMock()
        identifier = "synthetic-case"

        with patch.object(queries, "dashboard_connection") as factory:
            factory.return_value.__enter__.return_value = conn
            result = queries.get_investigation_details(identifier)

        self.assertEqual(set(result), {"steps", "evidence", "events", "reports"})
        self.assertEqual(conn.execute.call_count, 4)

        for call in conn.execute.call_args_list:
            query, parameters = call.args
            self.assertNotIn(identifier, query)
            self.assertEqual(parameters, (identifier,))

    def test_daily_demand_parameter_binding(self):
        conn = MagicMock()
        cursor = conn.cursor.return_value.__enter__.return_value

        parameters = (
            "synthetic-run",
            "1.0.0",
            "1.0.0",
            "synthetic-authority",
            date(2024, 7, 1),
            date(2024, 7, 31),
        )

        with patch.object(energy_queries, "snowflake_connection") as factory:
            factory.return_value.__enter__.return_value = conn
            energy_queries.get_daily_demand(*parameters)

        query, bound = cursor.execute.call_args.args
        self.assertEqual(bound, parameters)
        self.assertEqual(query.count("%s"), 6)
        self.assertNotIn(parameters[0], query)
        self.assertIn("LIMIT 2000", query)

    def test_invalid_dates_prevent_database_connection(self):
        with (
            patch.object(energy_queries, "snowflake_connection") as factory,
            self.assertRaises(ValueError),
        ):
            energy_queries.get_daily_demand(
                "run",
                "1",
                "1",
                "authority",
                date(2024, 7, 2),
                date(2024, 7, 1),
            )

        factory.assert_not_called()

    def test_advanced_energy_query_inventory(self):
        conn = MagicMock()
        cursor = conn.cursor.return_value.__enter__.return_value

        with patch.object(advanced_energy_queries, "snowflake_connection") as factory:
            factory.return_value.__enter__.return_value = conn

            result = advanced_energy_queries.get_advanced_energy(
                "synthetic-run", "synthetic-authority"
            )

        self.assertEqual(
            set(result),
            {
                "generation",
                "forecast",
                "balance",
                "weather",
                "weather_model",
                "anomalies",
                "events",
            },
        )
        self.assertEqual(cursor.execute.call_count, 7)

        for call in cursor.execute.call_args_list:
            query, parameters = call.args

            self.assertTrue(query.strip().startswith("SELECT"))
            self.assertEqual(query.count("%s"), len(parameters))
            self.assertEqual(parameters[:2], ("synthetic-run", "synthetic-authority"))
            self.assertNotIn("synthetic-run", query)
            self.assertIn("LIMIT", query)


if __name__ == "__main__":
    unittest.main()
