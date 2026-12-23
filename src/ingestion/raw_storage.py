import os
import json
import hashlib

import shutil
import tempfile

from datetime import datetime, timezone
from pathlib import Path

from src.settings import get_storage_path


class RawStorageError(RuntimeError):
    pass


DATASET_FILES = {
    "eia_region_data": "records.json",
    "eia_fuel_data": "records.json",
    "iem_weather": "observations.csv"
}


def canonical_json(value):

    return (
        json.dumps(
            value,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False
        ) + "\n"
    ).encode("utf-8")


def sha256_bytes(content):

    return hashlib.sha256(content).hexdigest()


def sha256_file(path):

    digest = hashlib.sha256()

    with Path(path).open("rb") as file:

        while chunk := file.read(1024 * 1024):

            digest.update(chunk)

    return digest.hexdigest()


def ensure_child_directory(parent, name):

    parent = Path(parent).resolve()

    path = parent / name

    if path.is_symlink():

        raise RawStorageError(
            "Storage directory symlink rejected"
        )

    if path.resolve().parent != parent:

        raise RawStorageError(
            "Invalid child storage directory"
        )

    path.mkdir(exist_ok=True)

    if not path.is_dir() or path.is_symlink():

        raise RawStorageError(
            "Invalid storage directory"
        )

    return path


def write_new_file(path, content):

    with Path(path).open("xb") as file:

        file.write(content)

        file.flush()

        os.fsync(file.fileno())


def verify_publication(directory, expected=None):

    directory = Path(directory)

    if directory.is_symlink() or not directory.is_dir():

        raise RawStorageError(
            "Invalid publication directory"
        )

    manifest_path = directory / "manifest.json"

    if manifest_path.is_symlink() or not manifest_path.is_file():

        raise RawStorageError(
            "Publication manifest unavailable"
        )

    try:

        manifest = json.loads(
            manifest_path.read_text(encoding="utf-8")
        )

    except (ValueError, OSError):

        raise RawStorageError(
            "Invalid publication manifest"
        ) from None

    if not isinstance(manifest, dict):

        raise RawStorageError(
            "Invalid manifest structure"
        )

    dataset = manifest.get("dataset")

    if not isinstance(dataset, str) or dataset not in DATASET_FILES:

        raise RawStorageError(
            "Invalid publication dataset"
        )

    filename = DATASET_FILES[dataset]

    if manifest.get("filename") != filename:

        raise RawStorageError(
            "Unexpected publication filename"
        )

    if not isinstance(manifest.get("scope"), dict):

        raise RawStorageError(
            "Invalid publication scope"
        )

    scope_hash = sha256_bytes(
        canonical_json(manifest["scope"])
    )

    if manifest.get("scope_sha256") != scope_hash:

        raise RawStorageError(
            "Publication scope checksum mismatch"
        )

    path = directory / filename

    if path.is_symlink() or not path.is_file():

        raise RawStorageError(
            "Publication data file unavailable"
        )

    actual_hash = sha256_file(path)

    if manifest.get("content_sha256") != actual_hash:

        raise RawStorageError(
            "Publication content checksum mismatch"
        )

    if manifest.get("byte_count") != path.stat().st_size:

        raise RawStorageError(
            "Publication byte count mismatch"
        )

    if directory.name != f"revision={actual_hash}":

        raise RawStorageError(
            "Publication revision identity mismatch"
        )

    if directory.parent.name != f"scope={scope_hash}":

        raise RawStorageError(
            "Publication scope identity mismatch"
        )

    if directory.parent.parent.name != dataset:

        raise RawStorageError(
            "Publication dataset identity mismatch"
        )

    if expected is not None:

        for field, value in expected.items():

            if manifest.get(field) != value:

                raise RawStorageError(
                    "Existing publication metadata mismatch"
                )

    return manifest


def publish_raw(
    dataset,
    scope,
    content,
    record_count,
    *,
    config=None,
    evidence=None,
    forbidden_values=()
):

    if dataset not in DATASET_FILES:

        raise ValueError("Unsupported raw dataset")

    if not isinstance(scope, dict) or not scope:

        raise ValueError("Invalid publication scope")

    if not isinstance(content, bytes) or not content:

        raise ValueError("Invalid raw content")

    if type(record_count) is not int or record_count <= 0:

        raise ValueError("Invalid raw record count")

    filename = DATASET_FILES[dataset]

    scope_hash = sha256_bytes(
        canonical_json(scope)
    )

    content_hash = sha256_bytes(content)

    identity = {
        "schema_version": 1,
        "dataset": dataset,
        "scope": scope,
        "scope_sha256": scope_hash,
        "content_sha256": content_hash,
        "byte_count": len(content),
        "record_count": record_count,
        "filename": filename
    }

    manifest = {
        **identity,
        "created_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),
        "evidence": (
            {} if evidence is None else evidence
        )
    }

    manifest_content = canonical_json(manifest)

    for secret in forbidden_values:

        if not isinstance(secret, str) or not secret:

            raise ValueError(
                "Invalid credential protection value"
            )

        encoded = secret.encode("utf-8")

        if encoded in content or encoded in manifest_content:

            raise RawStorageError(
                "Credential detected in publication"
            )

    root = get_storage_path(
        "raw_directory",
        config
    )

    dataset_directory = ensure_child_directory(
        root,
        dataset
    )

    scope_directory = ensure_child_directory(
        dataset_directory,
        f"scope={scope_hash}"
    )

    destination = (
        scope_directory
        / f"revision={content_hash}"
    )

    if destination.exists() or destination.is_symlink():

        verified = verify_publication(
            destination,
            expected=identity
        )

        return {
            "status": "REUSED",
            "path": destination,
            "manifest": verified
        }

    staging = Path(
        tempfile.mkdtemp(
            prefix=".staging-",
            dir=scope_directory
        )
    )

    try:

        write_new_file(
            staging / filename,
            content
        )

        write_new_file(
            staging / "manifest.json",
            manifest_content
        )

        try:

            os.rename(staging, destination)

        except OSError:

            if not destination.exists():

                raise

            verified = verify_publication(
                destination,
                expected=identity
            )

            return {
                "status": "REUSED",
                "path": destination,
                "manifest": verified
            }

        verified = verify_publication(
            destination,
            expected=identity
        )

        return {
            "status": "CREATED",
            "path": destination,
            "manifest": verified
        }

    finally:

        if staging.exists():

            shutil.rmtree(staging)
