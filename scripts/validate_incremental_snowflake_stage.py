"""Reconcile staged incremental Parquet files against their manifest."""

import argparse
import tempfile
from pathlib import Path
from uuid import UUID

from upload_incremental_snowflake import (
    STAGE,
    require,
    sha256_file,
    snow_sql,
    validate_exports,
    validate_sql_inventory,
)


def validate_remote_files(connection, run_id, validated):
    validate_sql_inventory(run_id, validated)

    print("\n===== REMOTE FILE INTEGRITY VALIDATION =====")

    total_bytes = 0

    with tempfile.TemporaryDirectory(
        prefix="energygrid-stage-validation-"
    ) as temporary:
        root = Path(temporary)

        require(
            "'" not in str(root)
            and chr(92) not in str(root)
            and not any(ord(character) < 32 for character in str(root)),
            "Unsafe temporary download directory",
        )

        for entry, local_path in validated:
            dataset = entry["dataset"]

            destination = root / dataset

            destination.mkdir(
                parents=True,
                exist_ok=True,
            )

            remote_path = f"@{STAGE}/{run_id}/{dataset}/{local_path.name}"

            print(
                f"\nDownloading: {dataset}",
                flush=True,
            )

            snow_sql(
                connection,
                f"GET {remote_path} 'file://{destination}/' PARALLEL = 4;",
            )

            downloaded_files = [
                path for path in destination.iterdir() if path.is_file()
            ]

            require(
                len(downloaded_files) == 1,
                f"Unexpected download inventory: {dataset}",
            )

            downloaded = destination / local_path.name

            require(
                downloaded.is_file(),
                f"Downloaded file missing: {dataset}",
            )

            require(
                downloaded.stat().st_size == entry["size_bytes"],
                f"Remote file size mismatch: {dataset}",
            )

            checksum = sha256_file(downloaded)

            require(
                checksum == entry["sha256"],
                f"Remote SHA256 mismatch: {dataset}",
            )

            total_bytes += downloaded.stat().st_size

            print("Dataset:", dataset)
            print("Downloaded bytes:", downloaded.stat().st_size)
            print("Downloaded SHA256:", checksum)
            print("REMOTE FILE VALIDATION: PASSED")

    print("\n===== REMOTE INTEGRITY SUMMARY =====")
    print("Verified files:", len(validated))
    print("Verified bytes:", total_bytes)
    print("REMOTE SHA256 RECONCILIATION: PASSED")
    print("TEMPORARY FILE CLEANUP: COMPLETED")


def validate_staged_records(connection, run_id, validated):
    validate_sql_inventory(run_id, validated)

    print("\n===== SNOWFLAKE STAGED RECORD VALIDATION =====")

    queries = []

    for entry, local_path in validated:
        dataset = entry["dataset"]
        expected = entry["record_count"]

        remote_path = f"@{STAGE}/{run_id}/{dataset}/{local_path.name}"

        queries.append(
            # Security: Validated inventory, stage paths and numeric fields.
            f"""
            SELECT
                '{dataset}' AS DATASET,
                {expected} AS EXPECTED_RECORDS,
                COUNT(*) AS STAGED_RECORDS,
                COUNT(DISTINCT $1:record_key::VARCHAR)
                    AS DISTINCT_RECORD_KEYS,
                COUNT(*) - COUNT($1:record_key::VARCHAR)
                    AS NULL_RECORD_KEYS,
                COUNT(DISTINCT METADATA$FILENAME)
                    AS STAGED_FILES,
                IFF(
                    COUNT(*) = {expected}
                    AND COUNT(DISTINCT $1:record_key::VARCHAR)
                        = {expected}
                    AND COUNT($1:record_key::VARCHAR)
                        = {expected}
                    AND COUNT(DISTINCT METADATA$FILENAME) = 1,
                    'PASSED',
                    'FAILED'
                ) AS VALIDATION_STATUS
            FROM {remote_path}
            (
                FILE_FORMAT =>
                'ENERGYGRID.M12_LANDING.M12_PARQUET_FORMAT'
            )
            """  # noqa: S608
        )

    combined = "\nUNION ALL\n".join(queries)

    snow_sql(
        connection,
        # Security: Combined SQL fragments generated from validated inventory.
        f"""
        ALTER SESSION SET TIMEZONE = 'UTC';

        WITH reconciliation AS (
            {combined}
        )
        SELECT *
        FROM reconciliation
        ORDER BY DATASET;

        WITH reconciliation AS (
            {combined}
        )
        SELECT
            COUNT(*) AS DATASETS,
            SUM(EXPECTED_RECORDS) AS EXPECTED_RECORDS,
            SUM(STAGED_RECORDS) AS STAGED_RECORDS,
            SUM(DISTINCT_RECORD_KEYS) AS DISTINCT_RECORD_KEYS,
            SUM(NULL_RECORD_KEYS) AS NULL_RECORD_KEYS,
            SUM(STAGED_FILES) AS STAGED_FILES,
            COUNT_IF(VALIDATION_STATUS = 'FAILED')
                AS FAILED_DATASETS,
            IFF(
                COUNT(*) = {len(validated)}
                AND COUNT_IF(VALIDATION_STATUS = 'PASSED')
                    = {len(validated)},
                'PASSED',
                'FAILED'
            ) AS FINAL_STATUS
        FROM reconciliation;
        """,  # noqa: S608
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

    args = parser.parse_args()

    run_id = str(UUID(args.run_id))

    _, validated = validate_exports(
        run_id,
        args.manifest_sha256,
    )

    validate_remote_files(
        args.connection,
        run_id,
        validated,
    )

    validate_staged_records(
        args.connection,
        run_id,
        validated,
    )

    print("\nSTAGE VALIDATION COMMANDS COMPLETED")
    print("Review SQL FINAL_STATUS before loading.")


if __name__ == "__main__":
    main()
