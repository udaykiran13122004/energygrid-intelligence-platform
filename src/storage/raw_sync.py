import argparse
import json

from datetime import datetime, timezone

from azure.core.exceptions import AzureError

from src.settings import load_config, get_storage_path

from src.ingestion.raw_storage import (
    DATASET_FILES,
    verify_publication
)

from src.storage.blob_config import load_blob_config

from src.storage.blob_client import (
    BlobStorageError,
    create_blob_service,
    ensure_raw_container
)

from src.storage.blob_transfer import (
    MAX_BLOB_BYTES,
    sha256_bytes,
    validate_blob_name,
    upload_immutable_blob,
    verify_blob
)


def read_bounded(path):

    if path.is_symlink() or not path.is_file():

        raise ValueError("Invalid local publication file")

    with path.open("rb") as file:

        content = file.read(MAX_BLOB_BYTES + 1)

    if not 1 <= len(content) <= MAX_BLOB_BYTES:

        raise ValueError("Invalid local publication size")

    return content


def discover_publications(root):

    publications = []

    for dataset in sorted(root.iterdir()):

        if (
            dataset.name not in DATASET_FILES
            or dataset.is_symlink()
            or not dataset.is_dir()
        ):

            raise ValueError("Unexpected Raw dataset")

        for scope in sorted(dataset.iterdir()):

            if scope.is_symlink() or not scope.is_dir():

                raise ValueError("Invalid publication scope")

            for revision in sorted(scope.iterdir()):

                if (
                    revision.is_symlink()
                    or not revision.is_dir()
                ):

                    raise ValueError("Invalid publication revision")

                publications.append(revision)

    if not publications:

        raise ValueError("No Raw publications found")

    return publications


def plan_raw_publications(config=None):

    if config is None:
        config = load_config()

    root = get_storage_path(
        "raw_directory", config
    )

    publications = discover_publications(root)

    entries = []

    record_count = 0

    for directory in publications:

        dataset = directory.relative_to(root).parts[0]

        filename = DATASET_FILES[dataset]

        expected = {
            filename,
            "manifest.json"
        }

        actual = {
            path.name
            for path in directory.iterdir()
        }

        if actual != expected:

            raise ValueError(
                "Unexpected local publication inventory"
            )

        data_path = directory / filename

        manifest_path = directory / "manifest.json"

        data = read_bounded(data_path)

        manifest_content = read_bounded(manifest_path)

        manifest = verify_publication(directory)

        if json.loads(manifest_content) != manifest:

            raise ValueError("Manifest changed during validation")

        if sha256_bytes(data) != manifest["content_sha256"]:

            raise ValueError("Local publication checksum mismatch")

        if len(data) != manifest["byte_count"]:

            raise ValueError("Local publication size mismatch")

        record_count += manifest["record_count"]

        for path, content in [
            (data_path, data),
            (manifest_path, manifest_content)
        ]:

            name = path.relative_to(root).as_posix()

            validate_blob_name(name)

            entries.append({
                "path": path,
                "name": name,
                "sha256": sha256_bytes(content),
                "byte_count": len(content)
            })

    return {
        "publication_count": len(publications),
        "record_count": record_count,
        "entries": entries
    }


def run_raw_sync(config=None, verify_only=False):

    if config is None:
        config = load_config()

    settings = load_blob_config(config)

    plan = plan_raw_publications(config)

    entries = plan["entries"]

    expected = {
        entry["name"] for entry in entries
    }

    results = []

    with create_blob_service(config) as service:

        try:

            if not verify_only:

                ensure_raw_container(service, config)

            container = service.get_container_client(
                settings["raw_container"]
            )

            properties = container.get_container_properties()

            if properties.public_access is not None:

                raise BlobStorageError(
                    "Public storage containers are not allowed"
                )

            actual = {
                blob.name for blob in container.list_blobs()
            }

            if actual - expected:

                raise BlobStorageError(
                    "Unexpected remote blobs detected"
                )

            for entry in entries:

                content = read_bounded(entry["path"])

                if (
                    len(content) != entry["byte_count"]
                    or sha256_bytes(content) != entry["sha256"]
                ):

                    raise BlobStorageError(
                        "Local file changed during synchronization"
                    )

                if verify_only:

                    result = verify_blob(
                        container,
                        entry["name"],
                        entry["sha256"],
                        entry["byte_count"]
                    )

                    result["status"] = "VERIFIED"

                else:

                    result = upload_immutable_blob(
                        container,
                        entry["name"],
                        content
                    )

                results.append(result)

            actual = {
                blob.name for blob in container.list_blobs()
            }

            if actual != expected:

                raise BlobStorageError(
                    "Local and remote inventories differ"
                )

        except AzureError as error:

            raise BlobStorageError(
                "Storage synchronization failed: "
                + type(error).__name__
            ) from None

    return {
        "mode": "VERIFY_ONLY" if verify_only else "SYNC",
        "completed_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),
        "publication_count": plan["publication_count"],
        "record_count": plan["record_count"],
        "blob_count": len(results),
        "byte_count": sum(
            item["byte_count"] for item in results
        ),
        "created": sum(
            item["status"] == "CREATED"
            for item in results
        ),
        "reused": sum(
            item["status"] == "REUSED"
            for item in results
        ),
        "verified": sum(
            item["integrity"] == "VERIFIED"
            for item in results
        ),
        "results": results
    }


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--verify-only",
        action="store_true"
    )

    args = parser.parse_args()

    result = run_raw_sync(
        verify_only=args.verify_only
    )

    print(json.dumps(result, indent=4))


if __name__ == "__main__":
    main()
