"""Dashboard environment selection and connection isolation tests."""

import unittest
from unittest.mock import MagicMock, patch

from src.dashboard import db


class TestDashboardEnvironment(unittest.TestCase):
    def test_default_operational_database(self):
        with patch.dict(db.os.environ, {}, clear=True):
            self.assertEqual(
                db.dashboard_database_name(),
                "energygrid_ops",
            )

    def test_explicit_operational_database(self):
        with patch.dict(
            db.os.environ,
            {"ENERGYGRID_DASHBOARD_DATABASE": "energygrid_ops"},
        ):
            self.assertEqual(
                db.dashboard_database_name(),
                "energygrid_ops",
            )

    def test_explicit_demo_database(self):
        with patch.dict(
            db.os.environ,
            {"ENERGYGRID_DASHBOARD_DATABASE": "energygrid_ops_test"},
        ):
            self.assertEqual(
                db.dashboard_database_name(),
                "energygrid_ops_test",
            )

    def test_unsupported_databases_rejected(self):
        for database in ("postgres", "template1", "", "unknown"):
            with (
                self.subTest(database=database),
                patch.dict(
                    db.os.environ,
                    {"ENERGYGRID_DASHBOARD_DATABASE": database},
                ),
                self.assertRaisesRegex(RuntimeError, "Unsupported"),
            ):
                db.dashboard_database_name()

    def test_invalid_database_prevents_connection(self):
        with (
            patch.dict(
                db.os.environ,
                {"ENERGYGRID_DASHBOARD_DATABASE": "postgres"},
            ),
            patch.object(db.psycopg, "connect") as connect,
            self.assertRaises(RuntimeError),
            db.dashboard_connection(),
        ):
            self.fail("Invalid database was accepted")

        connect.assert_not_called()

    def test_demo_connection_identity(self):
        conn = MagicMock()

        conn.execute.return_value.fetchone.return_value = {
            "username": "energygrid_dashboard_app",
            "database_name": "energygrid_ops_test",
            "read_only": "on",
        }

        with (
            patch.dict(
                db.os.environ,
                {"ENERGYGRID_DASHBOARD_DATABASE": "energygrid_ops_test"},
            ),
            patch.object(db, "read_password", return_value="synthetic-value"),
            patch.object(db.psycopg, "connect") as connect,
        ):
            connect.return_value.__enter__.return_value = conn

            with db.dashboard_connection() as connection:
                self.assertIs(connection, conn)
                self.assertTrue(connection.read_only)

            self.assertEqual(
                connect.call_args.kwargs["dbname"],
                "energygrid_ops_test",
            )

        conn.rollback.assert_called_once()

    def test_cross_environment_identity_rejected(self):
        conn = MagicMock()

        conn.execute.return_value.fetchone.return_value = {
            "username": "energygrid_dashboard_app",
            "database_name": "energygrid_ops",
            "read_only": "on",
        }

        with (
            patch.dict(
                db.os.environ,
                {"ENERGYGRID_DASHBOARD_DATABASE": "energygrid_ops_test"},
            ),
            patch.object(db, "read_password", return_value="synthetic-value"),
            patch.object(db.psycopg, "connect") as connect,
        ):
            connect.return_value.__enter__.return_value = conn

            with (
                self.assertRaisesRegex(RuntimeError, "Unsafe"),
                db.dashboard_connection(),
            ):
                self.fail("Cross-environment session was accepted")


if __name__ == "__main__":
    unittest.main()
