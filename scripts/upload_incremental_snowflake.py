"""Validate and upload incremental Parquet exports to Snowflake."""

import argparse
import hashlib
import json
import re
import subprocess

from pathlib import Path
from uuid import UUID


EXPECTED_DATASETS = {
    "region_observations",
    "fuel_observations",
    "weather_observations",
    "hourly_electricity",
    "hourly_weather",
}

STAGE = "ENERGYGRID.M12_LANDING.M12_TRANSFER_STAGE"


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def sha256_file(path):
    digest = hashlib.sha256()

    with path.open("rb") as stream:
        for chunk in iter(
            lambda: stream.read(1024 * 1024),
            b"",
        ):
            digest.update(chunk)

    return digest.hexdigest()


def validate_exports(run_id, expected_manifest_sha256):

    root = (
        Path.home()
        / ".local/share/energygrid-incremental"
        / "snowflake_exports"
        / run_id
    ).resolve()

    manifest_path = root / "transfer_manifest.json"

    require(
        manifest_path.is_file(),
        "Transfer manifest not found",
    )

    require(
        sha256_file(manifest_path)
        == expected_manifest_sha256,
        "Transfer manifest checksum mismatch",
    )

    manifest = json.loads(
        manifest_path.read_text(encoding="utf-8")
    )

    require(
        manifest["status"] == "PASSED",
        "Transfer manifest is not PASSED",
    )

    entries = manifest["files"]

    require(
        len(entries) == len(EXPECTED_DATASETS),
        "Unexpected manifest file count",
    )

    require(
        {entry["dataset"] for entry in entries}
        == EXPECTED_DATASETS,
        "Unexpected manifest datasets",
    )

    validated = []

    print("===== LOCAL EXPORT VALIDATION =====")

    for entry in entries:

        dataset = entry["dataset"]
        relative = Path(entry["relative_path"])
        path = (root / relative).resolve()

        require(
            path.is_relative_to(root),
            "Invalid export path",
        )

        require(
            relative.parent == Path(dataset),
            "Unexpected dataset directory",
        )

        require(
            path.is_file()
            and path.suffix == ".parquet",
            f"Missing Parquet file: {path}",
        )

        require(
            re.fullmatch(
                r"[A-Za-z0-9_.-]+",
                path.name,
            ),
            "Unsafe Parquet filename",
        )

        require(
            entry["file_format"] == "PARQUET",
            "Unexpected file format",
        )

        require(
            path.stat().st_size
            == entry["size_bytes"],
            f"File size mismatch: {dataset}",
        )

        require(
            sha256_file(path) == entry["sha256"],
            f"Checksum mismatch: {dataset}",
        )

        require(
            isinstance(entry["record_count"], int)
            and entry["record_count"] >= 0,
            "Invalid record count",
        )

        validated.append((entry, path))

        print(
            f"PASSED: {dataset} | "
            f"records={entry['record_count']} | "
            f"bytes={entry['size_bytes']}"
        )

    actual_files = {
        path.resolve()
        for path in root.rglob("*.parquet")
    }

    expected_files = {
        path for _, path in validated
    }

    require(
        actual_files == expected_files,
        "Local Parquet inventory mismatch",
    )

    return validated


def snow_sql(connection, query):

    subprocess.run(
        [
            "snow",
            "sql",
            "--connection",
            connection,
            "--role",
            "ENERGYGRID_ENGINEER",
            "--warehouse",
            "ENERGYGRID_WH",
            "--query",
            "USE SECONDARY ROLES NONE;\n"
            + query,
        ],
        check=True,
    )


def upload_exports(connection, run_id, validated):

    print("\n===== SNOWFLAKE PARQUET UPLOAD =====")

    for entry, path in validated:

        dataset = entry["dataset"]

        require(
            "'" not in str(path),
            "Unsupported local path",
        )

        destination = (
            f"@{STAGE}/{run_id}/{dataset}/"
        )

        query = (
            f"PUT 'file://{path}' "
            f"{destination} "
            "AUTO_COMPRESS = FALSE "
            "OVERWRITE = FALSE "
            "PARALLEL = 4;"
        )

        print(f"\nUploading: {dataset}", flush=True)

        snow_sql(connection, query)

    print("\n===== STAGED FILE INVENTORY =====")

    snow_sql(
        connection,
        f"LIST @{STAGE}/{run_id}/;",
    )


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--run-id",
        required=True,
    )

    parser.add_argument(
        "--manifest-sha256",
        required=True,
    )

    parser.add_argument(
        "--connection",
        required=True,
    )

    parser.add_argument(
        "--upload",
        action="store_true",
    )

    args = parser.parse_args()

    run_id = str(UUID(args.run_id))

    require(
        re.fullmatch(
            r"[0-9a-f]{64}",
            args.manifest_sha256,
        ),
        "Invalid manifest SHA-256",
    )

    validated = validate_exports(
        run_id,
        args.manifest_sha256,
    )

    print("\n===== VALIDATION SUMMARY =====")

    print("Run ID:", run_id)
    print("Validated files:", len(validated))

    print(
        "Expected records:",
        sum(
            entry["record_count"]
            for entry, _ in validated
        ),
    )

    print(
        "Total bytes:",
        sum(
            entry["size_bytes"]
            for entry, _ in validated
        ),
    )

    print("LOCAL VALIDATION: PASSED")

    if not args.upload:
        print("MODE: VALIDATION ONLY")
        return

    upload_exports(
        args.connection,
        run_id,
        validated,
    )

    print("\nUPLOAD COMMANDS COMPLETED")
    print("STAGE RECONCILIATION: PENDING")


if __name__ == "__main__":
    main()
