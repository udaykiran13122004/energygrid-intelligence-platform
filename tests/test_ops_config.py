"""Unit tests for operational database configuration."""

import tempfile
import unittest

from pathlib import Path

from src.operations.config import OpsDatabaseConfig


class TestOpsDatabaseConfig(unittest.TestCase):

    def test_default_configuration(self):

        config = OpsDatabaseConfig.from_env({})

        self.assertEqual(config.host, "127.0.0.1")
        self.assertEqual(config.port, 55480)
        self.assertEqual(config.database, "energygrid_ops")
        self.assertEqual(config.user, "energygrid_ops_app")

    def test_environment_overrides(self):

        config = OpsDatabaseConfig.from_env({
            "ENERGYGRID_OPS_HOST": "postgres",
            "ENERGYGRID_OPS_PORT": "5432",
            "ENERGYGRID_OPS_DATABASE": "energygrid_ops_test",
            "ENERGYGRID_OPS_TIMEOUT": "20"
        })

        self.assertEqual(config.host, "postgres")
        self.assertEqual(config.port, 5432)
        self.assertEqual(config.database, "energygrid_ops_test")
        self.assertEqual(config.connect_timeout, 20)

    def test_invalid_port(self):

        with self.assertRaises(ValueError):
            OpsDatabaseConfig(port=0)

    def test_invalid_timeout(self):

        with self.assertRaises(ValueError):
            OpsDatabaseConfig(connect_timeout=0)

    def test_admin_account_rejected(self):

        with self.assertRaises(ValueError):
            OpsDatabaseConfig(user="energygrid_admin")

    def test_invalid_sslmode(self):

        with self.assertRaises(ValueError):
            OpsDatabaseConfig(sslmode="invalid")

    def test_missing_password_file(self):

        with tempfile.TemporaryDirectory() as directory:

            config = OpsDatabaseConfig(
                password_file=Path(directory) / "missing"
            )

            with self.assertRaises(FileNotFoundError):
                config.read_password()

    def test_empty_password_file(self):

        with tempfile.TemporaryDirectory() as directory:

            path = Path(directory) / "password"
            path.write_text("  \n", encoding="utf-8")

            config = OpsDatabaseConfig(password_file=path)

            with self.assertRaises(ValueError):
                config.read_password()

    def test_password_loading(self):

        with tempfile.TemporaryDirectory() as directory:

            path = Path(directory) / "password"

            path.write_text(
                "synthetic-test-password\n",
                encoding="utf-8"
            )

            config = OpsDatabaseConfig(password_file=path)

            self.assertEqual(
                config.read_password(),
                "synthetic-test-password"
            )

            self.assertNotIn(
                "synthetic-test-password",
                repr(config)
            )


if __name__ == "__main__":
    unittest.main()
