"""Build a verified Databricks transfer bundle."""

import argparse
import hashlib
import json
import os
import re

from collections import Counter
from pathlib import Path
from urllib.parse import urlsplit, unquote
from uuid import UUID

from src.operations.db import OpsDatabase

from src.operations.incremental_contract import PIPELINE_KEY

from src.operations.historical_context import HISTORICAL_ROOT


EXPORT_ROOT = (
    Path.home()
    / ".local/share/energygrid-incremental/exports"
)


def require(condition, message):

    if not condition:

        raise RuntimeError(message)


def sha256(content):

    return hashlib.sha256(content).hexdigest()


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument("--run-id", required=True)

    args = parser.parse_args()

    run_id = str(UUID(args.run_id))

    os.umask(0o077)

    db = OpsDatabase()

    health = db.healthcheck()

    require(
        health["database_name"] == "energygrid_ops"
        and health["database_user"] == "energygrid_ops_app"
        and db.config.host == "127.0.0.1"
        and db.config.port == 55480,
        "Incorrect operational database configuration.",
    )

    with db.transaction() as conn:

        run = conn.execute(
            """
            SELECT *
            FROM ops.pipeline_runs
            WHERE run_id = %s::UUID
            """,
            (run_id,),
        ).fetchone()

        require(
            run is not None
            and run["pipeline_key"] == PIPELINE_KEY
            and run["status"] == "RUNNING",
            "Invalid incremental execution.",
        )

        tasks = conn.execute(
            """
            SELECT DISTINCT ON (task_key)
                task_key, status
            FROM ops.task_attempts
            WHERE run_id = %s::UUID
            ORDER BY task_key, attempt_number DESC
            """,
            (run_id,),
        ).fetchall()

        require(
            {
                row["task_key"]: row["status"]
                for row in tasks
            }.get("verify_incremental_storage") == "SUCCEEDED",
            "Storage verification has not succeeded.",
        )

        checks = conn.execute(
            """
            SELECT DISTINCT ON (check_key)
                check_key, result
            FROM ops.quality_checks
            WHERE run_id = %s::UUID
            ORDER BY check_key, attempt_number DESC
            """,
            (run_id,),
        ).fetchall()

        results = {
            row["check_key"]: row["result"]
            for row in checks
        }

        for key in (
            "historical_publication_reconciliation",
            "incremental_source_coverage",
            "historical_blob_upload_integrity",
            "historical_blob_reconciliation",
        ):

            require(
                results.get(key) == "PASSED",
                f"Required quality gate missing: {key}",
            )

        artifacts = conn.execute(
            """
            SELECT *
            FROM ops.artifacts
            WHERE run_id = %s::UUID
            ORDER BY artifact_key
            """,
            (run_id,),
        ).fetchall()

    def inventory(artifact_type):

        return Counter(
            (
                row["record_count"],
                row["size_bytes"],
                row["sha256_checksum"],
            )
            for row in artifacts
            if row["artifact_type"] == artifact_type
        )

    for local_type, blob_type in (
        ("RAW_DATA", "BLOB_DATA"),
        ("RAW_MANIFEST", "BLOB_MANIFEST"),
    ):

        local = inventory(local_type)
        remote = inventory(blob_type)

        require(
            sum(local.values()) == 4
            and local == remote,
            "Local and blob artifact inventory mismatch.",
        )

    root = (HISTORICAL_ROOT / run_id).resolve()

    files = {}
    entries = []
    total_records = 0

    for artifact in artifacts:

        if artifact["artifact_type"] not in {
            "RAW_DATA",
            "RAW_MANIFEST",
        }:

            continue

        uri = urlsplit(artifact["artifact_uri"])

        require(
            uri.scheme == "file"
            and uri.netloc in ("", "localhost"),
            "Invalid local artifact URI.",
        )

        path = Path(unquote(uri.path)).resolve()

        require(
            path.is_relative_to(root)
            and path.is_file(),
            "Artifact escaped run workspace.",
        )

        content = path.read_bytes()

        require(
            len(content) == artifact["size_bytes"]
            and sha256(content) == artifact["sha256_checksum"],
            "Artifact content reconciliation failed.",
        )

        filename = artifact["artifact_key"] + path.suffix

        require(
            re.fullmatch(r"[A-Za-z0-9_.-]+", filename)
            is not None,
            "Invalid transfer filename.",
        )

        require(
            filename not in files,
            "Duplicate transfer filename.",
        )

        files[filename] = content

        entries.append({
            "filename": filename,
            "artifact_key": artifact["artifact_key"],
            "artifact_type": artifact["artifact_type"],
            "original_filename": path.name,
            "record_count": artifact["record_count"],
            "size_bytes": len(content),
            "sha256": sha256(content),
        })

        if artifact["artifact_type"] == "RAW_DATA":

            total_records += artifact["record_count"]

    require(len(entries) == 8, "Invalid transfer inventory.")

    manifest = {
        "version": 1,
        "source_run_id": run_id,
        "batch_key": run["metadata"]["batch_key"],
        "window_start": run["logical_window_start"].isoformat(),
        "window_end": run["logical_window_end"].isoformat(),
        "record_count": total_records,
        "file_count": len(entries),
        "files": entries,
    }

    manifest_bytes = (
        json.dumps(manifest, indent=2, sort_keys=True)
        + "\n"
    ).encode("utf-8")

    files["transfer_manifest.json"] = manifest_bytes

    EXPORT_ROOT.mkdir(parents=True, exist_ok=True)

    require(
        not EXPORT_ROOT.is_symlink(),
        "Export root cannot be a symlink.",
    )

    destination = EXPORT_ROOT / run_id

    require(
        not destination.is_symlink(),
        "Export destination cannot be a symlink.",
    )

    if destination.exists():

        require(
            destination.is_dir(),
            "Invalid export destination.",
        )

        require(
            {path.name for path in destination.iterdir()}
            == set(files),
            "Existing export inventory differs.",
        )

        for filename, content in files.items():

            existing = destination / filename

            require(
                not existing.is_symlink()
                and existing.is_file()
                and existing.read_bytes() == content,
                "Existing export differs. No overwrite permitted.",
            )

        print("PASSED: Existing export safely reused")

    else:

        destination.mkdir(mode=0o700)

        for filename, content in files.items():

            with (destination / filename).open("xb") as file:

                file.write(content)

        print("PASSED: New transfer bundle created")

    print("\n===== DATABRICKS TRANSFER BUNDLE =====")

    print("Run ID:", run_id)
    print("Source records:", total_records)
    print("Source files:", len(entries))
    print("Transfer files:", len(files))
    print("Manifest SHA-256:", sha256(manifest_bytes))
    print("Export directory:", destination)

    print("\n===== FILE INVENTORY =====")

    for filename in sorted(files):

        print(filename, len(files[filename]), "bytes")

    print("\nFINAL STATUS: PASSED")


if __name__ == "__main__":

    main()
