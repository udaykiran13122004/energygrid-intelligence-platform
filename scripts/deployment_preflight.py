"""Read-only preflight validation for controlled releases."""

import argparse
import json
import os
import shutil
import stat
import sys
from importlib.metadata import version
from pathlib import Path

from scripts.verify_release import verify_release
from src.operations.config import OpsDatabaseConfig
from src.operations.db import OpsDatabase

EXPECTED_PYTHON = (3, 14, 4)

EXPECTED_DEPENDENCIES = (
    ("azure-storage-blob", "12.30.3"),
    ("confluent-kafka", "2.16.2"),
    ("psycopg", "3.3.11"),
    ("psycopg-binary", "3.3.11"),
)

EXPECTED_MIGRATIONS = ("001", "002", "003", "004")

EXPECTED_SCHEMAS = {
    "ops": 8,
    "monitoring": 6,
    "investigation": 6,
}

MIN_FREE_BYTES = 100 * 1024 * 1024


def require(condition, message):
    if not condition:
        raise ValueError(message)


def validate_runtime():
    require(
        tuple(sys.version_info[:3]) == EXPECTED_PYTHON,
        "Unexpected Python runtime",
    )

    installed = {}

    for package, expected in EXPECTED_DEPENDENCIES:
        actual = version(package)

        require(
            actual == expected,
            f"Dependency version mismatch: {package}",
        )

        installed[package] = actual

    return {
        "python": sys.version.split()[0],
        "dependencies": installed,
    }


def validate_destination(destination, extracted_bytes):
    require(
        destination.is_absolute(),
        "Deployment destination must be absolute",
    )

    require(
        destination.is_dir() and not destination.is_symlink(),
        "Invalid deployment directory",
    )

    require(
        destination.resolve() == destination,
        "Deployment path must not contain symbolic links",
    )

    metadata = destination.stat()

    require(
        metadata.st_uid == os.getuid(),
        "Deployment directory ownership mismatch",
    )

    require(
        stat.S_IMODE(metadata.st_mode) == 0o700,
        "Deployment directory must have mode 0700",
    )

    project = Path(__file__).resolve().parents[1]

    require(
        destination != project
        and project not in destination.parents
        and destination not in project.parents,
        "Deployment directory must be isolated from project",
    )

    available = shutil.disk_usage(destination).free

    required = max(
        MIN_FREE_BYTES,
        extracted_bytes * 3,
    )

    require(
        available >= required,
        "Insufficient deployment storage",
    )

    return {
        "destination": str(destination),
        "available_bytes": available,
        "required_bytes": required,
    }


def validate_database(config):
    require(
        config.host == "127.0.0.1"
        and config.port == 55480
        and config.database == "energygrid_ops",
        "Unexpected deployment database target",
    )

    database = OpsDatabase(config)

    with database.transaction() as conn:
        conn.execute("SET TRANSACTION READ ONLY")

        identity = conn.execute("""
            SELECT
                current_database() AS database_name,
                current_user AS database_user,
                current_setting('server_version_num')
                    AS server_version_num,
                current_setting('TimeZone') AS timezone,
                current_setting('transaction_read_only')
                    AS read_only
        """).fetchone()

        require(
            identity["database_name"] == config.database
            and identity["database_user"] == config.user
            and identity["timezone"] == "UTC"
            and identity["read_only"] == "on",
            "Database identity validation failed",
        )

        require(
            170000 <= int(identity["server_version_num"]) < 180000,
            "Unexpected PostgreSQL major version",
        )

        migrations = conn.execute("""
            SELECT version
            FROM ops.schema_migrations
            ORDER BY version
        """).fetchall()

        actual_migrations = tuple(row["version"] for row in migrations)

        require(
            actual_migrations == EXPECTED_MIGRATIONS,
            "Database migration compatibility mismatch",
        )

        rows = conn.execute("""
            SELECT table_schema, COUNT(*) AS total
            FROM information_schema.tables
            WHERE table_schema IN (
                'ops', 'monitoring', 'investigation'
            )
            AND table_type = 'BASE TABLE'
            GROUP BY table_schema
        """).fetchall()

        schemas = {row["table_schema"]: row["total"] for row in rows}

        require(
            schemas == EXPECTED_SCHEMAS,
            "Database schema inventory mismatch",
        )

    return {
        "identity": identity,
        "migrations": list(actual_migrations),
        "schemas": schemas,
    }


def run_preflight(bundle, release_version, commit, destination):
    manifest = verify_release(
        bundle,
        release_version,
        commit,
    )

    runtime = validate_runtime()

    storage = validate_destination(
        destination,
        manifest["uncompressed_file_bytes"],
    )

    config = OpsDatabaseConfig.from_env({})

    database = validate_database(config)

    return {
        "status": "PASSED",
        "release_version": release_version,
        "git_commit": commit,
        "artifact_sha256": manifest["sha256"],
        "runtime": runtime,
        "storage": storage,
        "database": database,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)

    parser.add_argument("bundle", type=Path)
    parser.add_argument("--version", required=True)
    parser.add_argument("--commit", required=True)
    parser.add_argument("--destination", type=Path, required=True)

    args = parser.parse_args()

    try:
        result = run_preflight(
            args.bundle,
            args.version,
            args.commit,
            args.destination,
        )
    except (OSError, ValueError, RuntimeError) as error:
        print(f"PREFLIGHT FAILED: {error}")
        return 1

    print(json.dumps(result, indent=2, sort_keys=True))
    print("PASS: Deployment preflight")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
