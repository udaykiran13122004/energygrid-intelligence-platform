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


def snowflake_type(source_type):

    require(
        isinstance(source_type, str),
        "Invalid source type structure",
    )

    mapping = {
        "string": "VARCHAR",
        "bigint": "NUMBER(19,0)",
        "double": "FLOAT",
        "date": "DATE",
        "boolean": "BOOLEAN",
    }

    if source_type in mapping:
        return mapping[source_type]

    decimal = re.fullmatch(
        r"decimal\((\d+),(\d+)\)",
        source_type,
    )

    if decimal:
        precision = int(decimal.group(1))
        scale = int(decimal.group(2))

        require(
            1 <= precision <= 38 and 0 <= scale <= precision,
            f"Invalid decimal type: {source_type}",
        )

        return f"NUMBER({precision},{scale})"

    raise ValueError(f"Unsupported source type: {source_type}")


def validate_export_columns(entry):

    columns = entry.get("columns")

    require(
        isinstance(columns, list) and bool(columns),
        "Invalid export column inventory",
    )

    reserved = {
        "transfer_file_name",
        "transfer_file_row_number",
        "transfer_file_content_key",
        "transfer_loaded_at",
    }

    seen = set()

    for column in columns:
        require(
            isinstance(column, dict),
            "Invalid export column structure",
        )

        name = column.get("name")

        require(
            isinstance(name, str)
            and re.fullmatch(
                r"[a-z][a-z0-9_]*",
                name,
            )
            is not None,
            "Invalid export column identifier",
        )

        require(
            name not in seen,
            "Duplicate export column identifier",
        )

        require(
            name not in reserved,
            "Source and metadata column collision",
        )

        snowflake_type(column.get("type"))

        seen.add(name)


def validate_export_numbers(entry):

    for field in ("record_count", "size_bytes"):
        value = entry.get(field)

        require(
            type(value) is int and value >= 0,
            f"Invalid export numeric field: {field}",
        )


def validate_transfer_manifest_hash(manifest_hash):
    require(
        isinstance(manifest_hash, str)
        and re.fullmatch(r"[0-9a-f]{64}", manifest_hash) is not None,
        "Invalid transfer manifest checksum",
    )


def validate_sql_manifest_metadata(run_id, manifest):
    from datetime import date

    require(
        isinstance(run_id, str) and str(UUID(run_id)) == run_id,
        "Invalid canonical run ID",
    )

    require(
        isinstance(manifest, dict),
        "Invalid manifest structure",
    )

    require(
        manifest.get("source_run_id") == run_id,
        "Manifest source run mismatch",
    )

    source_hash = manifest.get("source_manifest_sha256")

    require(
        isinstance(source_hash, str)
        and re.fullmatch(r"[0-9a-f]{64}", source_hash) is not None,
        "Invalid source manifest checksum",
    )

    batch_key = manifest.get("batch_key")

    require(
        isinstance(batch_key, str),
        "Invalid manifest batch key",
    )

    match = re.fullmatch(
        r"energygrid_incremental_pipeline:"
        r"([0-9]{4}-[0-9]{2}-[0-9]{2}):"
        r"([0-9]{4}-[0-9]{2}-[0-9]{2})",
        batch_key,
    )

    require(
        match is not None,
        "Invalid manifest batch key",
    )

    start = date.fromisoformat(match.group(1))
    end = date.fromisoformat(match.group(2))

    require(
        (end - start).days == 1,
        "Invalid manifest batch window",
    )


def validate_sql_generator_inputs(run_id, entry, path):

    require(
        isinstance(run_id, str) and str(UUID(run_id)) == run_id,
        "Invalid canonical run ID",
    )

    require(
        isinstance(entry, dict),
        "Invalid export entry structure",
    )

    dataset = entry.get("dataset")

    require(
        isinstance(dataset, str) and dataset in EXPECTED_DATASETS,
        "Unexpected export dataset",
    )

    require(
        isinstance(path, Path)
        and path.suffix == ".parquet"
        and re.fullmatch(
            r"[A-Za-z0-9_.-]+",
            path.name,
        )
        is not None,
        "Unsafe Parquet filename",
    )

    validate_export_columns(entry)
    validate_export_numbers(entry)


def validate_sql_entry_metadata(run_id, entry, path):
    validate_sql_generator_inputs(run_id, entry, path)

    dataset = entry["dataset"]

    layer = "m12_gold" if dataset.startswith("hourly_") else "m12_silver"

    expected_table = f"energygrid.{layer}.{dataset}"

    require(
        entry.get("source_table") == expected_table,
        "Unexpected export source table",
    )

    require(
        entry.get("relative_path") == f"{dataset}/{path.name}",
        "Unexpected export relative path",
    )

    checksum = entry.get("sha256")

    require(
        isinstance(checksum, str)
        and re.fullmatch(r"[0-9a-f]{64}", checksum) is not None,
        "Invalid export file checksum",
    )


def validate_sql_inventory(run_id, validated):
    require(
        isinstance(validated, list),
        "Invalid SQL inventory structure",
    )

    require(
        len(validated) == len(EXPECTED_DATASETS),
        "Unexpected SQL inventory count",
    )

    seen = set()

    for item in validated:
        require(
            isinstance(item, tuple) and len(item) == 2,
            "Invalid SQL inventory entry",
        )

        entry, path = item

        validate_sql_entry_metadata(run_id, entry, path)

        dataset = entry["dataset"]

        require(
            dataset not in seen,
            "Duplicate SQL inventory dataset",
        )

        seen.add(dataset)

    require(
        seen == EXPECTED_DATASETS,
        "Unexpected SQL inventory datasets",
    )


def validate_manifest_inventory_consistency(run_id, manifest, validated):
    validate_sql_manifest_metadata(run_id, manifest)
    validate_sql_inventory(run_id, validated)

    files = manifest.get("files")

    require(
        isinstance(files, list),
        "Invalid manifest file inventory",
    )

    require(
        len(files) == len(EXPECTED_DATASETS),
        "Unexpected manifest file count",
    )

    manifest_entries = {}

    for entry in files:
        require(
            isinstance(entry, dict),
            "Invalid manifest file entry",
        )

        dataset = entry.get("dataset")

        require(
            isinstance(dataset, str) and dataset in EXPECTED_DATASETS,
            "Unexpected manifest dataset",
        )

        require(
            dataset not in manifest_entries,
            "Duplicate manifest dataset",
        )

        manifest_entries[dataset] = entry

    require(
        set(manifest_entries) == EXPECTED_DATASETS,
        "Unexpected manifest dataset inventory",
    )

    for entry, path in validated:
        dataset = entry["dataset"]
        original = manifest_entries[dataset]

        validate_sql_entry_metadata(run_id, original, path)

        require(
            original == entry,
            f"Manifest inventory mismatch: {dataset}",
        )


def validate_exports(run_id, expected_manifest_sha256):

    require(
        isinstance(run_id, str) and str(UUID(run_id)) == run_id,
        "Invalid canonical run ID",
    )

    require(
        isinstance(expected_manifest_sha256, str)
        and re.fullmatch(
            r"[0-9a-f]{64}",
            expected_manifest_sha256,
        )
        is not None,
        "Invalid manifest SHA-256",
    )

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

    # Verify and parse the same manifest bytes.
    manifest_bytes = manifest_path.read_bytes()

    require(
        hashlib.sha256(manifest_bytes).hexdigest() == expected_manifest_sha256,
        "Transfer manifest checksum mismatch",
    )

    manifest = json.loads(manifest_bytes.decode("utf-8"))

    require(
        isinstance(manifest, dict),
        "Invalid manifest structure",
    )

    require(
        manifest.get("source_run_id") == run_id,
        "Manifest source run mismatch",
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
        {entry["dataset"] for entry in entries} == EXPECTED_DATASETS,
        "Unexpected manifest datasets",
    )

    validated = []

    print("===== LOCAL EXPORT VALIDATION =====")

    for entry in entries:
        validate_export_columns(entry)
        validate_export_numbers(entry)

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
            path.is_file() and path.suffix == ".parquet",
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
            path.stat().st_size == entry["size_bytes"],
            f"File size mismatch: {dataset}",
        )

        require(
            sha256_file(path) == entry["sha256"],
            f"Checksum mismatch: {dataset}",
        )

        validated.append((entry, path))

        print(
            f"PASSED: {dataset} | "
            f"records={entry['record_count']} | "
            f"bytes={entry['size_bytes']}"
        )

    actual_files = {path.resolve() for path in root.rglob("*.parquet")}

    expected_files = {path for _, path in validated}

    require(
        actual_files == expected_files,
        "Local Parquet inventory mismatch",
    )

    return manifest, validated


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
            "USE SECONDARY ROLES NONE;\n" + query,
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

        destination = f"@{STAGE}/{run_id}/{dataset}/"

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

    _, validated = validate_exports(
        run_id,
        args.manifest_sha256,
    )

    print("\n===== VALIDATION SUMMARY =====")

    print("Run ID:", run_id)
    print("Validated files:", len(validated))

    print(
        "Expected records:",
        sum(entry["record_count"] for entry, _ in validated),
    )

    print(
        "Total bytes:",
        sum(entry["size_bytes"] for entry, _ in validated),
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
