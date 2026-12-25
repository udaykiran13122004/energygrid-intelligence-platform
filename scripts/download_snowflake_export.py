import argparse
import hashlib
import json
import subprocess

from collections import Counter
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath


def sha256_file(path):
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def verify_file(path, entry):
    return (
        path.is_file()
        and path.stat().st_size == entry["size_bytes"]
        and sha256_file(path) == entry["sha256"]
    )


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument("--manifest", required=True, type=Path)
    parser.add_argument("--expected-sha256", required=True)
    parser.add_argument("--remote-run-dir", required=True)
    parser.add_argument("--profile", required=True)

    args = parser.parse_args()

    manifest_path = args.manifest.resolve()
    local_root = manifest_path.parent
    manifest_hash = sha256_file(manifest_path)

    if manifest_hash != args.expected_sha256:
        raise ValueError("Manifest checksum mismatch")

    manifest = json.loads(
        manifest_path.read_text(encoding="utf-8")
    )

    if manifest["status"] != "PASSED":
        raise ValueError("Source export is not validated")

    remote_root = args.remote_run_dir.rstrip("/")

    if not remote_root.endswith(
        f"run={manifest['transfer_run_id']}"
    ):
        raise ValueError("Remote transfer run ID mismatch")

    entries = manifest["file_inventory"]

    if len(entries) != manifest["total_files"]:
        raise ValueError("Manifest file count mismatch")

    if sum(e["records"] for e in entries) != manifest["total_records"]:
        raise ValueError("Manifest record count mismatch")

    if sum(e["size_bytes"] for e in entries) != manifest["total_bytes"]:
        raise ValueError("Manifest byte count mismatch")

    expected_paths = set()

    for entry in entries:
        relative = PurePosixPath(entry["relative_path"])

        if (
            relative.is_absolute()
            or ".." in relative.parts
            or len(relative.parts) != 2
            or relative.parts[0] != entry["dataset"]
            or relative.suffix != ".parquet"
        ):
            raise ValueError(f"Invalid file path: {relative}")

        if str(relative) in expected_paths:
            raise ValueError(f"Duplicate file path: {relative}")

        expected_paths.add(str(relative))

    downloaded = 0
    skipped = 0
    verified_bytes = 0
    verified_records = 0
    dataset_counts = Counter()

    # Smaller files first, providing an early transfer test.
    entries = sorted(entries, key=lambda e: e["size_bytes"])

    print("Manifest checksum: VERIFIED")
    print("Transfer run:", manifest["transfer_run_id"])
    print("Expected files:", len(entries))
    print("=" * 60, flush=True)

    for index, entry in enumerate(entries, start=1):

        relative = entry["relative_path"]
        destination = local_root / relative

        if not destination.resolve().is_relative_to(local_root):
            raise ValueError(f"Unsafe destination: {destination}")

        destination.parent.mkdir(
            parents=True,
            exist_ok=True
        )

        print(
            f"[{index}/{len(entries)}] {relative}",
            flush=True
        )

        if destination.exists():

            if not verify_file(destination, entry):
                raise ValueError(
                    f"Existing file failed verification: {destination}"
                )

            skipped += 1
            print("Already downloaded: VERIFIED")

        else:

            temporary = destination.with_name(
                destination.name + ".partial"
            )

            subprocess.run(
                [
                    "databricks",
                    "fs",
                    "cp",
                    f"{remote_root}/{relative}",
                    str(temporary),
                    "--overwrite",
                    "--profile",
                    args.profile
                ],
                check=True
            )

            if not verify_file(temporary, entry):
                raise ValueError(
                    f"Downloaded file integrity error: {relative}"
                )

            temporary.replace(destination)

            downloaded += 1
            print("Downloaded file: VERIFIED")

        verified_bytes += entry["size_bytes"]
        verified_records += entry["records"]
        dataset_counts[entry["dataset"]] += 1

        progress = (
            verified_bytes / manifest["total_bytes"]
        ) * 100

        print(
            f"Verified transfer progress: {progress:.2f}%",
            flush=True
        )

    actual_paths = {
        path.relative_to(local_root).as_posix()
        for path in local_root.rglob("*.parquet")
    }

    if actual_paths != expected_paths:
        raise ValueError("Local file inventory mismatch")

    if verified_bytes != manifest["total_bytes"]:
        raise ValueError("Final byte reconciliation failed")

    if verified_records != manifest["total_records"]:
        raise ValueError("Final record inventory reconciliation failed")

    evidence = {
        "transfer_run_id": manifest["transfer_run_id"],
        "manifest_sha256": manifest_hash,
        "verified_at_utc": datetime.now(timezone.utc).isoformat(),
        "verified_files": len(actual_paths),
        "downloaded_this_run": downloaded,
        "previously_verified": skipped,
        "verified_bytes": verified_bytes,
        "manifest_records": verified_records,
        "dataset_file_counts": dict(dataset_counts),
        "checksum_mismatches": 0,
        "status": "PASSED"
    }

    evidence_path = local_root / "local_transfer_reconciliation.json"

    evidence_path.write_text(
        json.dumps(evidence, indent=4),
        encoding="utf-8"
    )

    print("=" * 60)
    print(json.dumps(evidence, indent=4))
    print("Evidence path:", evidence_path)
    print("DATabricks".upper() + " LOCAL TRANSFER: PASSED")


if __name__ == "__main__":
    main()
