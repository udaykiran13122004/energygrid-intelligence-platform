import hashlib
import re

from azure.core import MatchConditions

from azure.core.exceptions import (
    AzureError,
    ResourceExistsError
)

from azure.storage.blob import ContentSettings

from src.ingestion.raw_storage import DATASET_FILES

from src.storage.blob_client import BlobStorageError


MAX_BLOB_BYTES = 20_000_000

SHA256_PATTERN = re.compile(r"[0-9a-f]{64}")


class BlobIntegrityError(BlobStorageError):
    pass


def validate_blob_name(name):

    if not isinstance(name, str):

        raise ValueError("Invalid blob name")

    parts = name.split("/")

    if len(parts) != 4:

        raise ValueError("Invalid blob path structure")

    dataset, scope, revision, filename = parts

    if dataset not in DATASET_FILES:

        raise ValueError("Unknown blob dataset")

    if not re.fullmatch(
        r"scope=[0-9a-f]{64}", scope
    ):

        raise ValueError("Invalid blob scope")

    if not re.fullmatch(
        r"revision=[0-9a-f]{64}", revision
    ):

        raise ValueError("Invalid blob revision")

    if filename not in {
        DATASET_FILES[dataset],
        "manifest.json"
    }:

        raise ValueError("Invalid blob filename")

    return parts


def sha256_bytes(content):

    return hashlib.sha256(content).hexdigest()


def verify_blob(
    container,
    name,
    expected_sha256,
    expected_size
):

    validate_blob_name(name)

    if (
        not isinstance(expected_sha256, str)
        or not SHA256_PATTERN.fullmatch(expected_sha256)
    ):

        raise ValueError("Invalid expected SHA-256")

    if (
        type(expected_size) is not int
        or not 1 <= expected_size <= MAX_BLOB_BYTES
    ):

        raise ValueError("Invalid expected blob size")

    try:

        blob = container.get_blob_client(name)

        properties = blob.get_blob_properties()

        if properties.size != expected_size:

            raise BlobIntegrityError(
                "Blob size mismatch"
            )

        metadata = properties.metadata or {}

        if metadata.get("sha256") != expected_sha256:

            raise BlobIntegrityError(
                "Blob checksum metadata mismatch"
            )

        downloader = blob.download_blob(
            etag=properties.etag,
            match_condition=MatchConditions.IfNotModified,
            max_concurrency=1
        )

        digest = hashlib.sha256()

        downloaded_size = 0

        for chunk in downloader.chunks():

            downloaded_size += len(chunk)

            if downloaded_size > expected_size:

                raise BlobIntegrityError(
                    "Unexpected downloaded content size"
                )

            digest.update(chunk)

    except AzureError as error:

        raise BlobStorageError(
            "Blob verification failed: "
            + type(error).__name__
        ) from None

    if downloaded_size != expected_size:

        raise BlobIntegrityError(
            "Downloaded blob size mismatch"
        )

    if digest.hexdigest() != expected_sha256:

        raise BlobIntegrityError(
            "Downloaded blob checksum mismatch"
        )

    return {
        "name": name,
        "sha256": expected_sha256,
        "byte_count": downloaded_size,
        "etag": properties.etag,
        "integrity": "VERIFIED"
    }


def upload_immutable_blob(
    container,
    name,
    content
):

    parts = validate_blob_name(name)

    if not isinstance(content, bytes):

        raise ValueError(
            "Blob content must be bytes"
        )

    if not 1 <= len(content) <= MAX_BLOB_BYTES:

        raise ValueError(
            "Blob content exceeds supported size limits"
        )

    digest = sha256_bytes(content)

    revision = parts[2].removeprefix("revision=")

    filename = parts[3]

    if filename != "manifest.json":

        if digest != revision:

            raise BlobIntegrityError(
                "Content does not match revision identifier"
            )

    content_type = (
        "application/json"
        if filename.endswith(".json")
        else "text/csv"
    )

    try:

        blob = container.get_blob_client(name)

        try:

            blob.upload_blob(
                content,
                blob_type="BlockBlob",
                overwrite=False,
                metadata={
                    "sha256": digest
                },
                content_settings=ContentSettings(
                    content_type=content_type
                ),
                max_concurrency=1
            )

            status = "CREATED"

        except ResourceExistsError:

            status = "REUSED"

    except AzureError as error:

        raise BlobStorageError(
            "Blob upload failed: "
            + type(error).__name__
        ) from None

    result = verify_blob(
        container,
        name,
        digest,
        len(content)
    )

    result["status"] = status

    return result
