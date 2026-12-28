"""Historical execution context validation."""

import os
import tempfile
import unittest

from pathlib import Path
from uuid import uuid4

from src.settings import (
    load_config,
    get_data_root,
    get_storage_path,
)

from src.operations.historical_context import (
    historical_run_context,
    DATA_ROOT_VARIABLE,
)


class TestHistoricalRunContext(unittest.TestCase):

    def setUp(self):

        self.directory = tempfile.TemporaryDirectory()

        self.addCleanup(self.directory.cleanup)

        self.workspace = Path(
            self.directory.name
        )

        self.run_id = uuid4()

    def test_run_workspace_isolation(self):

        with historical_run_context(
            self.run_id,
            "2024-07-01",
            "2024-07-02",
            self.workspace,
        ) as config:

            self.assertEqual(
                get_data_root(config),
                self.workspace / str(self.run_id),
            )

            self.assertTrue(
                get_storage_path(
                    "raw_directory",
                    config,
                ).is_dir()
            )

            self.assertTrue(
                get_storage_path(
                    "audit_directory",
                    config,
                ).is_dir()
            )

            self.assertEqual(
                config["blob_storage"]["raw_container"],
                f"energygrid-m11-{self.run_id.hex}",
            )

    def test_separate_runs_use_separate_storage(self):

        run_ids = [uuid4(), uuid4()]

        roots = []
        containers = []

        for run_id in run_ids:

            with historical_run_context(
                run_id,
                "2024-07-01",
                "2024-07-02",
                self.workspace,
            ) as config:

                roots.append(
                    get_data_root(config)
                )

                containers.append(
                    config["blob_storage"]["raw_container"]
                )

        self.assertEqual(len(set(roots)), 2)
        self.assertEqual(len(set(containers)), 2)

    def test_environment_restored(self):

        previous = os.environ.get(
            DATA_ROOT_VARIABLE
        )

        with historical_run_context(
            self.run_id,
            "2024-07-01",
            "2024-07-02",
            self.workspace,
        ):

            self.assertIn(
                DATA_ROOT_VARIABLE,
                os.environ,
            )

        self.assertEqual(
            os.environ.get(DATA_ROOT_VARIABLE),
            previous,
        )

    def test_environment_restored_after_failure(self):

        previous = os.environ.get(
            DATA_ROOT_VARIABLE
        )

        with self.assertRaises(RuntimeError):

            with historical_run_context(
                self.run_id,
                "2024-07-01",
                "2024-07-02",
                self.workspace,
            ):

                raise RuntimeError(
                    "Synthetic execution failure"
                )

        self.assertEqual(
            os.environ.get(DATA_ROOT_VARIABLE),
            previous,
        )

    def test_multiple_day_pilot_rejected(self):

        with self.assertRaises(ValueError):

            with historical_run_context(
                self.run_id,
                "2024-07-01",
                "2024-07-03",
                self.workspace,
            ):

                self.fail(
                    "Invalid window was accepted"
                )

    def test_outside_configured_range_rejected(self):

        with self.assertRaises(ValueError):

            with historical_run_context(
                self.run_id,
                "2024-06-30",
                "2024-07-01",
                self.workspace,
            ):

                self.fail(
                    "Invalid historical range was accepted"
                )

    def test_base_configuration_unchanged(self):

        with historical_run_context(
            self.run_id,
            "2024-07-01",
            "2024-07-02",
            self.workspace,
        ):

            original = load_config()

            self.assertEqual(
                original["blob_storage"]["raw_container"],
                "energygrid-raw",
            )


if __name__ == "__main__":

    unittest.main()
