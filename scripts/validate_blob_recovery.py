import tempfile
import uuid

from pathlib import Path
from unittest.mock import patch

from src.storage.blob_client import (
    create_blob_service,
    BlobStorageError
)

from src.storage.blob_transfer import (
    BlobIntegrityError,
    sha256_bytes,
    upload_immutable_blob,
    verify_blob
)

from src.storage.raw_sync import run_raw_sync


def main():

    data = b'[{"value":100}]\n'

    manifest = b'{"record_count":1}\n'

    digest = sha256_bytes(data)

    prefix = (
        "eia_region_data/"
        "scope=" + "a" * 64 + "/"
        f"revision={digest}/"
    )

    test_name = (
        "energygrid-recovery-" + uuid.uuid4().hex
    )

    with tempfile.TemporaryDirectory() as directory:

        root = Path(directory)

        entries = []

        for filename, content in [
            ("records.json", data),
            ("manifest.json", manifest)
        ]:

            path = root / filename

            path.write_bytes(content)

            entries.append({
                "path": path,
                "name": prefix + filename,
                "sha256": sha256_bytes(content),
                "byte_count": len(content)
            })

        plan = {
            "publication_count": 1,
            "record_count": 1,
            "entries": entries
        }

        with create_blob_service() as service:

            container = service.get_container_client(
                test_name
            )

            container.create_container(public_access=None)

            try:

                initial = upload_immutable_blob(
                    container,
                    prefix + "records.json",
                    data
                )

                with (
                    patch(
                        "src.storage.raw_sync.plan_raw_publications",
                        return_value=plan
                    ),
                    patch(
                        "src.storage.raw_sync.load_blob_config",
                        return_value={
                            "raw_container": test_name
                        }
                    ),
                    patch(
                        "src.storage.raw_sync.ensure_raw_container"
                    )
                ):

                    try:

                        run_raw_sync(verify_only=True)

                    except BlobStorageError:

                        print("Incomplete publication: DETECTED")

                    else:

                        raise AssertionError(
                            "Missing manifest was accepted"
                        )

                    recovered = run_raw_sync()

                    assert recovered["created"] == 1
                    assert recovered["reused"] == 1
                    assert recovered["verified"] == 2

                    final = run_raw_sync(verify_only=True)

                    assert final["verified"] == 2

                    print("Partial publication recovery: PASSED")

                verified = verify_blob(
                    container,
                    prefix + "records.json",
                    digest,
                    len(data)
                )

                assert verified["etag"] == initial["etag"]

                print("Original data ETag: PRESERVED")

                # Deliberately corrupt only the disposable test blob.
                blob = container.get_blob_client(
                    prefix + "records.json"
                )

                blob.upload_blob(
                    data.replace(b"100", b"200"),
                    overwrite=True,
                    metadata={"sha256": digest}
                )

                try:

                    verify_blob(
                        container,
                        prefix + "records.json",
                        digest,
                        len(data)
                    )

                except BlobIntegrityError:

                    print("Actual content corruption: DETECTED")

                else:

                    raise AssertionError(
                        "Corrupted data accepted"
                    )

            finally:

                container.delete_container()

                print("Disposable recovery container: REMOVED")

    print("BLOB FAILURE RECOVERY VALIDATION: PASSED")


if __name__ == "__main__":
    main()
