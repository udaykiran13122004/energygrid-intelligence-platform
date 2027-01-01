"""Regression tests for release integrity and archive safety."""

import io
import json
import tarfile
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts import verify_release as release

VERSION = "0.15.0-rc.1"
COMMIT = "a" * 40
PREFIX = f"energygrid-{VERSION}"
ARTIFACT = f"{PREFIX}.tar.gz"


class ReleaseVerificationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.bundle = self.root / "release"
        self.bundle.mkdir()

    def make_archive(
        self,
        extra=None,
        commit=COMMIT,
        missing=None,
    ):
        buffer = io.BytesIO()

        with tarfile.open(
            fileobj=buffer,
            mode="w:gz",
            format=tarfile.PAX_FORMAT,
            pax_headers={"comment": commit},
        ) as archive:
            for filename in sorted(release.REQUIRED_FILES):
                if filename == missing:
                    continue

                content = b"test fixture\n"
                member = tarfile.TarInfo(f"{PREFIX}/{filename}")
                member.size = len(content)

                archive.addfile(
                    member,
                    io.BytesIO(content),
                )

            if extra is not None:
                archive.addfile(extra)

        return buffer.getvalue()

    def create_bundle(self):
        (self.bundle / ARTIFACT).write_bytes(self.make_archive())

        return release.generate_release(
            self.bundle,
            VERSION,
            COMMIT,
        )

    def test_valid_versions(self):
        for version in ("0.15.0", VERSION, "1.0.0"):
            with self.subTest(version=version):
                release.validate_version(version)

    def test_invalid_versions(self):
        for version in (
            "../unsafe",
            "latest",
            "01.15.0",
            "0.15",
            "0.15.0-rc.0",
        ):
            with (
                self.subTest(version=version),
                self.assertRaises(ValueError),
            ):
                release.validate_version(version)

    def test_invalid_commit(self):
        with self.assertRaises(ValueError):
            release.validate_commit("invalid")

    def test_valid_archive(self):
        result = release.inspect_archive(
            self.make_archive(),
            VERSION,
            COMMIT,
        )

        self.assertEqual(
            result["file_count"],
            len(release.REQUIRED_FILES),
        )

    def test_commit_mismatch(self):
        with self.assertRaisesRegex(ValueError, "commit identity mismatch"):
            release.inspect_archive(
                self.make_archive(commit="b" * 40),
                VERSION,
                COMMIT,
            )

    def test_missing_required_file(self):
        with self.assertRaisesRegex(ValueError, "Required release files missing"):
            release.inspect_archive(
                self.make_archive(missing="README.md"),
                VERSION,
                COMMIT,
            )

    def test_path_traversal(self):
        member = tarfile.TarInfo(f"{PREFIX}/../../outside.txt")

        with self.assertRaisesRegex(ValueError, "Unsafe archive path"):
            release.inspect_archive(
                self.make_archive(extra=member),
                VERSION,
                COMMIT,
            )

    def test_absolute_path(self):
        member = tarfile.TarInfo("/outside.txt")

        with self.assertRaisesRegex(ValueError, "Unsafe archive path"):
            release.inspect_archive(
                self.make_archive(extra=member),
                VERSION,
                COMMIT,
            )

    def test_symbolic_link(self):
        member = tarfile.TarInfo(f"{PREFIX}/link")
        member.type = tarfile.SYMTYPE
        member.linkname = "/outside.txt"

        with self.assertRaisesRegex(ValueError, "Unsupported archive entry"):
            release.inspect_archive(
                self.make_archive(extra=member),
                VERSION,
                COMMIT,
            )

    def test_hard_link(self):
        member = tarfile.TarInfo(f"{PREFIX}/link")
        member.type = tarfile.LNKTYPE
        member.linkname = f"{PREFIX}/README.md"

        with self.assertRaisesRegex(ValueError, "Unsupported archive entry"):
            release.inspect_archive(
                self.make_archive(extra=member),
                VERSION,
                COMMIT,
            )

    def test_duplicate_entry(self):
        member = tarfile.TarInfo(f"{PREFIX}/README.md")

        with self.assertRaisesRegex(ValueError, "Duplicate archive entry"):
            release.inspect_archive(
                self.make_archive(extra=member),
                VERSION,
                COMMIT,
            )

    def test_forbidden_paths(self):
        for filename in (
            ".secrets/password",
            ".venv/runtime",
            ".git/config",
            ".env",
            ".env.production",
            "private.pem",
            "private.key",
        ):
            with (
                self.subTest(filename=filename),
                self.assertRaises(ValueError),
            ):
                member = tarfile.TarInfo(f"{PREFIX}/{filename}")

                release.inspect_archive(
                    self.make_archive(extra=member),
                    VERSION,
                    COMMIT,
                )

    def test_environment_example_allowed(self):
        member = tarfile.TarInfo(f"{PREFIX}/.env.example")

        result = release.inspect_archive(
            self.make_archive(extra=member),
            VERSION,
            COMMIT,
        )

        self.assertEqual(
            result["file_count"],
            len(release.REQUIRED_FILES) + 1,
        )

    def test_entry_limit(self):
        with (
            patch.object(release, "MAX_ENTRIES", 1),
            self.assertRaisesRegex(ValueError, "entry limit exceeded"),
        ):
            release.inspect_archive(
                self.make_archive(),
                VERSION,
                COMMIT,
            )

    def test_extracted_size_limit(self):
        with (
            patch.object(release, "MAX_EXTRACTED_BYTES", 1),
            self.assertRaisesRegex(ValueError, "size limit exceeded"),
        ):
            release.inspect_archive(
                self.make_archive(),
                VERSION,
                COMMIT,
            )

    def test_archive_size_limit(self):
        path = self.root / "oversized"
        path.write_bytes(b"12345")

        with self.assertRaisesRegex(ValueError, "size limit"):
            release.read_regular_file(path, 4)

    def test_manifest_round_trip(self):
        expected = self.create_bundle()

        actual = release.verify_release(
            self.bundle,
            VERSION,
            COMMIT,
        )

        self.assertEqual(expected, actual)

    def test_safe_extraction(self):
        self.create_bundle()
        destination = self.root / "extracted"

        release.verify_release(
            self.bundle,
            VERSION,
            COMMIT,
            destination,
        )

        self.assertTrue((destination / PREFIX / "README.md").is_file())

    def test_existing_destination_rejected(self):
        self.create_bundle()
        destination = self.root / "existing"
        destination.mkdir()

        with self.assertRaisesRegex(ValueError, "destination already exists"):
            release.verify_release(
                self.bundle,
                VERSION,
                COMMIT,
                destination,
            )

    def test_modified_archive_rejected(self):
        self.create_bundle()
        path = self.bundle / ARTIFACT

        with path.open("ab") as file:
            file.write(b"modified")

        with self.assertRaisesRegex(ValueError, "integrity mismatch"):
            release.verify_release(
                self.bundle,
                VERSION,
                COMMIT,
            )

    def test_modified_manifest_rejected(self):
        self.create_bundle()
        path = self.bundle / "release-manifest.json"

        manifest = json.loads(path.read_text())
        manifest["file_count"] = 999
        path.write_text(json.dumps(manifest))

        with self.assertRaisesRegex(ValueError, "integrity mismatch"):
            release.verify_release(
                self.bundle,
                VERSION,
                COMMIT,
            )

    def test_modified_checksum_rejected(self):
        self.create_bundle()

        (self.bundle / "SHA256SUMS").write_text("invalid\n")

        with self.assertRaisesRegex(ValueError, "checksum mismatch"):
            release.verify_release(
                self.bundle,
                VERSION,
                COMMIT,
            )

    def test_metadata_overwrite_rejected(self):
        self.create_bundle()

        with self.assertRaisesRegex(ValueError, "metadata already exists"):
            release.generate_release(
                self.bundle,
                VERSION,
                COMMIT,
            )


if __name__ == "__main__":
    unittest.main()
