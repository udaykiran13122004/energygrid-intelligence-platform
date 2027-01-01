"""Regression tests for controlled deployment automation."""

import fcntl
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts import deployment_preflight as preflight
from scripts import manage_deployment as manager

COMMIT = "a" * 40
DIGEST = "b" * 64
RC1 = "0.15.0-rc.1"
RC2 = "0.15.0-rc.2"


class DeploymentPreflightTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()
        self.root.chmod(0o700)

    def test_valid_destination(self):
        result = preflight.validate_destination(self.root, 1024)
        self.assertEqual(result["destination"], str(self.root))

    def test_unsafe_permissions(self):
        self.root.chmod(0o755)

        with self.assertRaisesRegex(ValueError, "mode 0700"):
            preflight.validate_destination(self.root, 1024)

    def test_relative_destination(self):
        with self.assertRaisesRegex(ValueError, "must be absolute"):
            preflight.validate_destination(Path("relative"), 1024)

    def test_symbolic_link_destination(self):
        directory = self.root / "directory"
        directory.mkdir(mode=0o700)

        link = self.root / "link"
        link.symlink_to(directory)

        with self.assertRaises(ValueError):
            preflight.validate_destination(link, 1024)

    def test_insufficient_storage(self):
        with self.assertRaisesRegex(ValueError, "Insufficient deployment storage"):
            preflight.validate_destination(self.root, 10**18)

    def test_project_isolation(self):
        with (
            patch.object(
                preflight,
                "__file__",
                str(self.root / "scripts" / "preflight.py"),
            ),
            self.assertRaisesRegex(ValueError, "isolated from project"),
        ):
            preflight.validate_destination(self.root, 1024)


class DeploymentManagerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)

        self.root = Path(self.temp.name)
        self.bundle = self.root / "bundle"

        self.preflight = self.start_patch(
            "run_preflight",
            return_value={"artifact_sha256": DIGEST},
        )

        self.start_patch(
            "verify_release",
            side_effect=self.extract_fixture,
        )

        self.runtime = self.start_patch("validate_staged_runtime")

    def start_patch(self, name, **kwargs):
        patcher = patch.object(manager, name, **kwargs)
        self.addCleanup(patcher.stop)
        return patcher.start()

    def extract_fixture(self, bundle, version, commit, destination):
        application = destination / f"energygrid-{version}"

        for directory in (
            "src",
            "scripts",
            "orchestration",
            "dbt",
            "infra",
        ):
            (application / directory).mkdir(parents=True, exist_ok=True)

        (application / ".python-version").write_text("3.14.4\n")

        (application / "src" / "example.py").write_text("value = 1\n")

        return {"sha256": DIGEST}

    def operate(self, mode="deploy", version=RC1, approved=True):
        return manager.manage(
            mode,
            self.root,
            self.bundle,
            version,
            COMMIT,
            approved,
        )

    def test_initial_state(self):
        self.assertEqual(
            manager.read_state(self.root),
            {"current": None, "previous": None},
        )

    def test_approval_required(self):
        with self.assertRaisesRegex(ValueError, "approval required"):
            self.operate(approved=False)

        self.preflight.assert_not_called()

    def test_first_deployment(self):
        result = self.operate()

        self.assertEqual(result["current"]["version"], RC1)
        self.assertIsNone(result["previous"])
        self.runtime.assert_called_once()

    def test_second_deployment(self):
        self.operate()
        result = self.operate(version=RC2)

        self.assertEqual(result["current"]["version"], RC2)
        self.assertEqual(result["previous"]["version"], RC1)

    def test_successful_rollback(self):
        self.operate()
        self.operate(version=RC2)

        result = self.operate(mode="rollback")

        self.assertEqual(result["current"]["version"], RC1)
        self.assertEqual(result["previous"]["version"], RC2)

    def test_duplicate_deployment_rejected(self):
        self.operate()

        with self.assertRaisesRegex(ValueError, "already staged"):
            self.operate()

    def test_unrecorded_rollback_rejected(self):
        self.operate()

        with self.assertRaisesRegex(ValueError, "recorded rollback target"):
            self.operate(mode="rollback", version=RC2)

    def test_preflight_failure_preserves_state(self):
        self.operate()
        before = manager.read_state(self.root)

        self.preflight.side_effect = ValueError("Invalid artifact")

        with self.assertRaises(ValueError):
            self.operate(version=RC2)

        self.assertEqual(manager.read_state(self.root), before)

    def test_runtime_failure_preserves_state(self):
        self.operate()
        before = manager.read_state(self.root)

        self.runtime.side_effect = subprocess.CalledProcessError(1, "fixture")

        with self.assertRaises(subprocess.CalledProcessError):
            self.operate(version=RC2)

        self.assertEqual(manager.read_state(self.root), before)

    def test_runtime_validation_precedes_activation(self):
        def inspect_state(application):
            self.assertIsNone(manager.read_state(self.root)["current"])

        self.runtime.side_effect = inspect_state
        self.operate()

    def test_artifact_digest_change_rejected(self):
        with (
            patch.object(
                manager,
                "verify_release",
                return_value={"sha256": "c" * 64},
            ),
            self.assertRaisesRegex(ValueError, "Artifact changed after preflight"),
        ):
            self.operate()

        self.assertIsNone(manager.read_state(self.root)["current"])

    def test_concurrent_deployment_rejected(self):
        self.operate()
        before = manager.read_state(self.root)

        with (self.root / ".deployment.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)

            with self.assertRaises(BlockingIOError):
                self.operate(version=RC2)

        self.assertEqual(manager.read_state(self.root), before)

    def test_modified_rollback_source_rejected(self):
        self.operate()
        self.operate(version=RC2)

        before = manager.read_state(self.root)

        application = manager.application_path(self.root, before["previous"])

        (application / "src" / "example.py").write_text("value = 999\n")

        with self.assertRaisesRegex(ValueError, "Rollback source integrity mismatch"):
            self.operate(mode="rollback")

        self.assertEqual(manager.read_state(self.root), before)

    def test_invalid_state_rejected(self):
        (self.root / "deployment-state.json").write_text('{"invalid": true}')

        with self.assertRaisesRegex(ValueError, "Invalid deployment state"):
            manager.read_state(self.root)

    def test_atomic_replace_failure_preserves_state(self):
        self.operate()
        before = manager.read_state(self.root)

        with (
            patch.object(
                manager.os,
                "replace",
                side_effect=OSError("Simulated interruption"),
            ),
            self.assertRaises(OSError),
        ):
            self.operate(version=RC2)

        self.assertEqual(manager.read_state(self.root), before)

        self.assertEqual(list(self.root.glob(".deployment-state-*")), [])


if __name__ == "__main__":
    unittest.main()
