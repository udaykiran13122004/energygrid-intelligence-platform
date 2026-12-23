import os
import tempfile
import unittest

from copy import deepcopy
from pathlib import Path
from unittest.mock import patch

from src.settings import (
    PROJECT_ROOT,
    load_config,
    validate_config,
    get_data_root,
    get_storage_path,
    read_eia_api_key,
    get_eia_historical_bounds
)


class ConfigurationTests(unittest.TestCase):

    def setUp(self):

        self.config = load_config()

    def test_configuration_loads(self):

        self.assertEqual(
            self.config["project"]["timezone"],
            "UTC"
        )

    def test_invalid_configuration(self):

        scenarios = [
            ("project", "timezone", "Asia/Kolkata"),
            ("eia", "base_url", "https://example.com"),
            ("eia", "frequency", "daily"),
            ("eia", "respondents", []),
            ("eia", "respondents", ["CISO", "CISO"]),
            ("eia", "page_length", 0),
            ("eia", "page_length", 5001),
            ("eia", "page_length", 1.5),
            ("eia", "page_length", True),
            ("eia", "region_data_route", "//example.com"),
            ("eia", "metric_types", ["D", "DF"])
        ]

        for section, field, value in scenarios:

            with self.subTest(
                section=section,
                field=field,
                value=value
            ):

                config = deepcopy(self.config)

                config[section][field] = value

                with self.assertRaises(ValueError):

                    validate_config(config)

    def test_unknown_weather_region(self):

        config = deepcopy(self.config)

        config["weather"]["historical"]["stations"][
            "LAX"
        ]["region"] = "UNKNOWN"

        with self.assertRaises(ValueError):

            validate_config(config)

    def test_invalid_historical_window(self):

        config = deepcopy(self.config)

        config["historical_window"]["end_date_exclusive"] = (
            "2024-07-01"
        )

        with self.assertRaises(ValueError):

            validate_config(config)

    def test_canonical_hour_ending_bounds(self):

        self.assertEqual(
            get_eia_historical_bounds(self.config),
            ("2024-07-01T01", "2024-07-08T00")
        )

    def test_leap_day_bounds(self):

        config = deepcopy(self.config)

        config["historical_window"] = {
            "start_date_inclusive": "2024-02-29",
            "end_date_exclusive": "2024-03-01"
        }

        self.assertEqual(
            get_eia_historical_bounds(config),
            ("2024-02-29T01", "2024-03-01T00")
        )


class StorageTests(unittest.TestCase):

    def setUp(self):

        self.config = load_config()

    def test_missing_data_root(self):

        with patch.dict(
            os.environ,
            {"ENERGYGRID_DATA_ROOT": ""}
        ):

            with self.assertRaises(ValueError):

                get_data_root(self.config)

    def test_relative_data_root(self):

        with patch.dict(
            os.environ,
            {"ENERGYGRID_DATA_ROOT": "relative/data"}
        ):

            with self.assertRaises(ValueError):

                get_data_root(self.config)

    def test_repository_data_root_rejected(self):

        with patch.dict(
            os.environ,
            {"ENERGYGRID_DATA_ROOT": str(PROJECT_ROOT)}
        ):

            with self.assertRaises(ValueError):

                get_data_root(self.config)

    def test_valid_external_data_root(self):

        with tempfile.TemporaryDirectory() as directory:

            with patch.dict(
                os.environ,
                {"ENERGYGRID_DATA_ROOT": directory}
            ):

                self.assertEqual(
                    get_data_root(self.config),
                    Path(directory).resolve()
                )

    def test_valid_storage_path(self):

        with tempfile.TemporaryDirectory() as directory:

            with patch.dict(
                os.environ,
                {"ENERGYGRID_DATA_ROOT": directory}
            ):

                self.assertEqual(
                    get_storage_path(
                        "raw_directory",
                        self.config
                    ),
                    Path(directory).resolve() / "raw"
                )

    def test_storage_traversal_rejected(self):

        with tempfile.TemporaryDirectory() as directory:

            config = deepcopy(self.config)

            config["storage"]["raw_directory"] = "../outside"

            with patch.dict(
                os.environ,
                {"ENERGYGRID_DATA_ROOT": directory}
            ):

                with self.assertRaises(ValueError):

                    get_storage_path("raw_directory", config)

    def test_storage_symlink_escape_rejected(self):

        with tempfile.TemporaryDirectory() as directory:

            with tempfile.TemporaryDirectory() as outside:

                (Path(directory) / "raw").symlink_to(
                    Path(outside),
                    target_is_directory=True
                )

                with patch.dict(
                    os.environ,
                    {"ENERGYGRID_DATA_ROOT": directory}
                ):

                    with self.assertRaises(ValueError):

                        get_storage_path(
                            "raw_directory",
                            self.config
                        )


class CredentialTests(unittest.TestCase):

    def setUp(self):

        self.config = load_config()

        self.temporary = tempfile.TemporaryDirectory()

        self.addCleanup(self.temporary.cleanup)

        self.root = Path(self.temporary.name)

        self.directory = self.root / ".secrets"

        self.directory.mkdir(mode=0o700)

        self.path = self.directory / "eia_api_key"

    def write_fake_credential(self, value, mode=0o600):

        self.path.write_text(value)

        self.path.chmod(mode)

    def test_valid_private_credential(self):

        self.write_fake_credential("synthetic-test-key\n")

        self.assertEqual(
            read_eia_api_key(
                self.config,
                self.root
            ),
            "synthetic-test-key"
        )

    def test_missing_credential(self):

        with self.assertRaises(ValueError):

            read_eia_api_key(self.config, self.root)

    def test_empty_credential(self):

        self.write_fake_credential(" \n")

        with self.assertRaises(ValueError):

            read_eia_api_key(self.config, self.root)

    def test_insecure_permissions(self):

        self.write_fake_credential(
            "synthetic-test-key",
            mode=0o644
        )

        with self.assertRaises(ValueError):

            read_eia_api_key(self.config, self.root)

    def test_oversized_credential(self):

        self.write_fake_credential("x" * 4097)

        with self.assertRaises(ValueError):

            read_eia_api_key(self.config, self.root)

    def test_credential_symlink_rejected(self):

        outside = self.root / "outside-key"

        outside.write_text("synthetic-test-key")

        outside.chmod(0o600)

        self.path.symlink_to(outside)

        with self.assertRaises(ValueError):

            read_eia_api_key(self.config, self.root)

    def test_credential_traversal_rejected(self):

        config = deepcopy(self.config)

        config["eia"]["api_key_file"] = "../outside-key"

        with self.assertRaises(ValueError):

            read_eia_api_key(config, self.root)


if __name__ == "__main__":

    unittest.main()
