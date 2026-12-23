import os
import json
import tempfile
import unittest

from pathlib import Path
from unittest.mock import patch

from src.ingestion import raw_storage


class RawStorageTests(unittest.TestCase):

    def setUp(self):

        directory = self.enterContext(
            tempfile.TemporaryDirectory()
        )

        self.root = Path(directory)

        (self.root / "raw").mkdir()

        self.enterContext(
            patch.dict(
                os.environ,
                {
                    "ENERGYGRID_DATA_ROOT":
                    str(self.root)
                }
            )
        )

        self.scope = {
            "region": "CISO",
            "start": "2024-07-01T01",
            "end": "2024-07-01T01"
        }

        self.content = raw_storage.canonical_json([
            {"value": "30000"}
        ])

    def publish(self, content=None, **options):

        return raw_storage.publish_raw(
            "eia_region_data",
            self.scope,
            self.content if content is None else content,
            1,
            **options
        )

    def test_new_publication(self):

        result = self.publish()

        self.assertEqual(result["status"], "CREATED")

        manifest = raw_storage.verify_publication(
            result["path"]
        )

        self.assertEqual(manifest["record_count"], 1)

        self.assertEqual(
            manifest["content_sha256"],
            raw_storage.sha256_bytes(self.content)
        )

        self.assertEqual(
            (result["path"] / "records.json").read_bytes(),
            self.content
        )

    def test_idempotent_publication(self):

        first = self.publish(
            evidence={"attempt": 1}
        )

        second = self.publish(
            evidence={"attempt": 2}
        )

        self.assertEqual(second["status"], "REUSED")

        self.assertEqual(first["path"], second["path"])

        self.assertEqual(
            first["manifest"],
            second["manifest"]
        )

    def test_revised_content(self):

        first = self.publish()

        revised = raw_storage.canonical_json([
            {"value": "30001"}
        ])

        second = self.publish(revised)

        self.assertEqual(second["status"], "CREATED")

        self.assertNotEqual(first["path"], second["path"])

        self.assertEqual(
            (first["path"] / "records.json").read_bytes(),
            self.content
        )

    def test_different_scope(self):

        first = self.publish()

        self.scope["region"] = "ERCO"

        second = self.publish()

        self.assertNotEqual(first["path"], second["path"])

        self.assertEqual(
            first["manifest"]["content_sha256"],
            second["manifest"]["content_sha256"]
        )

        self.assertNotEqual(
            first["manifest"]["scope_sha256"],
            second["manifest"]["scope_sha256"]
        )

    def test_corrupted_data_rejected(self):

        result = self.publish()

        path = result["path"] / "records.json"

        path.write_bytes(b"corrupted")

        with self.assertRaisesRegex(
            raw_storage.RawStorageError,
            "checksum"
        ):

            raw_storage.verify_publication(
                result["path"]
            )

        with self.assertRaises(
            raw_storage.RawStorageError
        ):

            self.publish()

        self.assertEqual(
            path.read_bytes(),
            b"corrupted"
        )

    def test_corrupted_manifest_scope_rejected(self):

        result = self.publish()

        path = result["path"] / "manifest.json"

        manifest = json.loads(path.read_text())

        manifest["scope"]["region"] = "UNKNOWN"

        path.write_bytes(
            raw_storage.canonical_json(manifest)
        )

        with self.assertRaisesRegex(
            raw_storage.RawStorageError,
            "scope checksum"
        ):

            raw_storage.verify_publication(
                result["path"]
            )

    def test_credential_in_content_rejected(self):

        secret = "synthetic-api-credential"

        with self.assertRaisesRegex(
            raw_storage.RawStorageError,
            "Credential"
        ):

            self.publish(
                secret.encode(),
                forbidden_values=(secret,)
            )

        self.assertFalse(
            list(self.root.rglob("revision=*"))
        )

    def test_credential_in_metadata_rejected(self):

        secret = "synthetic-api-credential"

        with self.assertRaises(
            raw_storage.RawStorageError
        ):

            self.publish(
                evidence={"unsafe": secret},
                forbidden_values=(secret,)
            )

        self.assertFalse(
            list(self.root.rglob("revision=*"))
        )

    def test_staging_cleanup_after_write_failure(self):

        original_write = raw_storage.write_new_file

        def failing_write(path, content):

            if path.name == "manifest.json":

                raise OSError(
                    "Controlled write failure"
                )

            original_write(path, content)

        with patch.object(
            raw_storage,
            "write_new_file",
            side_effect=failing_write
        ):

            with self.assertRaises(OSError):

                self.publish()

        self.assertFalse(
            list(self.root.rglob(".staging-*"))
        )

        self.assertFalse(
            list(self.root.rglob("revision=*"))
        )

        recovered = self.publish()

        self.assertEqual(
            recovered["status"],
            "CREATED"
        )

    def test_dataset_symlink_rejected(self):

        external = self.root / "external"

        external.mkdir()

        path = (
            self.root / "raw" / "eia_region_data"
        )

        path.symlink_to(
            external,
            target_is_directory=True
        )

        with self.assertRaises(
            raw_storage.RawStorageError
        ):

            self.publish()

        self.assertFalse(list(external.iterdir()))

    def test_invalid_publication_parameters(self):

        scenarios = [
            ("unknown", self.scope, self.content, 1),
            ("eia_region_data", {}, self.content, 1),
            ("eia_region_data", self.scope, b"", 1),
            ("eia_region_data", self.scope, self.content, 0)
        ]

        for dataset, scope, content, count in scenarios:

            with self.subTest(dataset=dataset, count=count):

                with self.assertRaises(ValueError):

                    raw_storage.publish_raw(
                        dataset,
                        scope,
                        content,
                        count
                    )

    def test_weather_csv_preservation(self):

        content = (
            b"station,valid,tmpf\n"
            b"LAX,2024-07-01 00:53,64.0\n"
        )

        result = raw_storage.publish_raw(
            "iem_weather",
            {"station": "LAX"},
            content,
            1
        )

        self.assertEqual(
            (
                result["path"] / "observations.csv"
            ).read_bytes(),
            content
        )

        self.assertEqual(
            result["manifest"]["content_sha256"],
            raw_storage.sha256_bytes(content)
        )


if __name__ == "__main__":
    unittest.main()
