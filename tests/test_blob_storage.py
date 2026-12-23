import base64
import json
import tempfile
import unittest

from copy import deepcopy
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from azure.core.exceptions import (
    AzureError,
    ResourceExistsError
)

from src.settings import load_config

from src.storage.blob_config import (
    load_blob_config,
    validate_blob_config,
    validate_connection_string,
    read_blob_connection_string
)

from src.storage.blob_client import (
    BlobStorageError,
    ensure_raw_container
)

from src.storage.blob_transfer import (
    BlobIntegrityError,
    sha256_bytes,
    validate_blob_name,
    upload_immutable_blob,
    verify_blob
)

from src.storage.raw_sync import plan_raw_publications


def sample_connection_string():

    # Synthetic test credential, not a real account key.
    key = base64.b64encode(
        b"x" * 64
    ).decode("ascii")

    return (
        "DefaultEndpointsProtocol=http;"
        "AccountName=energygrid;"
        f"AccountKey={key};"
        "BlobEndpoint=http://127.0.0.1:11000/energygrid;"
    )


class BlobConfigurationTests(unittest.TestCase):

    def setUp(self):

        self.config = load_config()

        self.settings = load_blob_config(
            self.config
        )

    def test_valid_configuration(self):

        self.assertEqual(
            self.settings["raw_container"],
            "energygrid-raw"
        )

    def test_invalid_configuration(self):

        for field, value in [
            ("mode", "cloud"),
            ("endpoint", "https://example.com"),
            ("raw_container", "unexpected"),
            ("retry_total", 99),
            ("connection_timeout_seconds", -1)
        ]:

            with self.subTest(field=field):

                config = deepcopy(self.config)

                config["blob_storage"][field] = value

                with self.assertRaises(ValueError):

                    validate_blob_config(config)

    def test_invalid_connection_string(self):

        value = sample_connection_string()

        for invalid in [
            value.replace("energygrid", "unexpected"),
            value + "AccountName=duplicate;",
            value.replace(
                "127.0.0.1", "example.com"
            )
        ]:

            with self.assertRaises(ValueError):

                validate_connection_string(
                    invalid, self.settings
                )

    def test_credential_permissions(self):

        with tempfile.TemporaryDirectory() as directory:

            root = Path(directory)

            private = root / ".secrets"

            private.mkdir(mode=0o700)

            path = private / "blob_connection_string"

            path.write_text(sample_connection_string())

            path.chmod(0o600)

            self.assertEqual(
                read_blob_connection_string(
                    self.config, root
                ),
                sample_connection_string()
            )

            path.chmod(0o644)

            with self.assertRaises(ValueError):

                read_blob_connection_string(
                    self.config, root
                )

    def test_credential_symlink_rejected(self):

        with tempfile.TemporaryDirectory() as directory:

            root = Path(directory)

            private = root / ".secrets"

            private.mkdir(mode=0o700)

            target = root / "external.txt"

            target.write_text(sample_connection_string())

            path = private / "blob_connection_string"

            path.symlink_to(target)

            with self.assertRaises(ValueError):

                read_blob_connection_string(
                    self.config, root
                )


class BlobContainerTests(unittest.TestCase):

    def setUp(self):

        self.service = MagicMock()

        self.container = (
            self.service.get_container_client.return_value
        )

        self.container.get_container_properties.return_value = (
            SimpleNamespace(public_access=None)
        )

    def test_container_creation(self):

        result = ensure_raw_container(self.service)

        self.assertEqual(result["status"], "CREATED")

        self.assertTrue(result["private"])

    def test_existing_container_reused(self):

        self.container.create_container.side_effect = (
            ResourceExistsError("Already exists")
        )

        result = ensure_raw_container(self.service)

        self.assertEqual(result["status"], "REUSED")

    def test_public_container_rejected(self):

        self.container.get_container_properties.return_value = (
            SimpleNamespace(public_access="blob")
        )

        with self.assertRaises(BlobStorageError):

            ensure_raw_container(self.service)


class BlobTransferTests(unittest.TestCase):

    def setUp(self):

        self.content = b'[{"value":100}]\n'

        self.digest = sha256_bytes(self.content)

        self.name = (
            "eia_region_data/"
            "scope=" + "a" * 64 + "/"
            f"revision={self.digest}/records.json"
        )

        self.container = MagicMock()

        self.blob = (
            self.container.get_blob_client.return_value
        )

        self.properties = SimpleNamespace(
            size=len(self.content),
            metadata={"sha256": self.digest},
            etag="test-etag"
        )

        self.blob.get_blob_properties.return_value = (
            self.properties
        )

        self.blob.download_blob.return_value.chunks.return_value = [
            self.content
        ]

    def test_valid_blob_path(self):

        self.assertEqual(
            len(validate_blob_name(self.name)),
            4
        )

    def test_invalid_blob_path(self):

        with self.assertRaises(ValueError):

            validate_blob_name("../credentials")

    def test_upload_creates_blob(self):

        result = upload_immutable_blob(
            self.container,
            self.name,
            self.content
        )

        self.assertEqual(result["status"], "CREATED")

        self.assertEqual(
            result["integrity"], "VERIFIED"
        )

        self.assertFalse(
            self.blob.upload_blob.call_args.kwargs[
                "overwrite"
            ]
        )

    def test_upload_reuses_blob(self):

        self.blob.upload_blob.side_effect = (
            ResourceExistsError("Already exists")
        )

        result = upload_immutable_blob(
            self.container,
            self.name,
            self.content
        )

        self.assertEqual(result["status"], "REUSED")

    def test_wrong_revision_rejected(self):

        with self.assertRaises(BlobIntegrityError):

            upload_immutable_blob(
                self.container,
                self.name,
                b"different data"
            )

        self.blob.upload_blob.assert_not_called()

    def test_metadata_mismatch(self):

        self.properties.metadata = {
            "sha256": "0" * 64
        }

        with self.assertRaises(BlobIntegrityError):

            verify_blob(
                self.container,
                self.name,
                self.digest,
                len(self.content)
            )

    def test_corrupted_download(self):

        self.blob.download_blob.return_value.chunks.return_value = [
            b"x" * len(self.content)
        ]

        with self.assertRaises(BlobIntegrityError):

            verify_blob(
                self.container,
                self.name,
                self.digest,
                len(self.content)
            )

    def test_size_mismatch(self):

        self.properties.size += 1

        with self.assertRaises(BlobIntegrityError):

            verify_blob(
                self.container,
                self.name,
                self.digest,
                len(self.content)
            )

    def test_sdk_error_sanitized(self):

        self.blob.upload_blob.side_effect = (
            AzureError("synthetic-sensitive-message")
        )

        with self.assertRaises(BlobStorageError) as error:

            upload_immutable_blob(
                self.container,
                self.name,
                self.content
            )

        self.assertNotIn(
            "synthetic-sensitive-message",
            str(error.exception)
        )


class RawSyncPlanTests(unittest.TestCase):

    def setUp(self):

        temporary = tempfile.TemporaryDirectory()

        self.addCleanup(temporary.cleanup)

        self.root = Path(temporary.name)

        content = b'[{"value":100}]\n'

        digest = sha256_bytes(content)

        self.directory = (
            self.root
            / "eia_region_data"
            / ("scope=" + "a" * 64)
            / f"revision={digest}"
        )

        self.directory.mkdir(parents=True)

        (self.directory / "records.json").write_bytes(
            content
        )

        self.manifest = {
            "record_count": 1,
            "content_sha256": digest,
            "byte_count": len(content)
        }

        (self.directory / "manifest.json").write_text(
            json.dumps(self.manifest)
        )

        self.path_mock = patch(
            "src.storage.raw_sync.get_storage_path",
            return_value=self.root
        )

        self.verify_mock = patch(
            "src.storage.raw_sync.verify_publication",
            return_value=self.manifest
        )

        self.path_mock.start()
        self.verify_mock.start()

        self.addCleanup(self.path_mock.stop)
        self.addCleanup(self.verify_mock.stop)

    def test_valid_publication_plan(self):

        plan = plan_raw_publications()

        self.assertEqual(
            plan["publication_count"], 1
        )

        self.assertEqual(plan["record_count"], 1)

        self.assertEqual(len(plan["entries"]), 2)

        self.assertTrue(
            plan["entries"][0]["name"].endswith(
                "/records.json"
            )
        )

        self.assertTrue(
            plan["entries"][1]["name"].endswith(
                "/manifest.json"
            )
        )

    def test_unexpected_file_rejected(self):

        (self.directory / "unexpected.txt").write_text(
            "Unexpected"
        )

        with self.assertRaises(ValueError):

            plan_raw_publications()


if __name__ == "__main__":
    unittest.main()
