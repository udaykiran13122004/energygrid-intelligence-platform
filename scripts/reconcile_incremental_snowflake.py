"""Reconcile incremental Snowflake landing data against staged exports."""

import argparse
from uuid import UUID

from load_incremental_snowflake import (
    FILE_FORMAT,
    LANDING_SCHEMA,
    snowflake_type,
)
from upload_incremental_snowflake import (
    STAGE,
    require,
    snow_sql,
    validate_exports,
    validate_sql_generator_inputs,
    validate_sql_manifest_metadata,
)


def sql_literal(value):

    # Snowflake recognizes backslash escape sequences in SQL literals.
    # Escape existing backslashes before doubling single quotes.
    escaped = str(value).replace("\\", "\\\\")
    escaped = escaped.replace("'", "''")
    return "'" + escaped + "'"


def generate_reconciliation(run_id, manifest, entry, path):

    validate_sql_manifest_metadata(run_id, manifest)

    validate_sql_generator_inputs(run_id, entry, path)

    dataset = entry["dataset"]
    expected = entry["record_count"]

    table = f"{LANDING_SCHEMA}.{dataset.upper()}"

    stage_file = f"@{STAGE}/{run_id}/{dataset}/{path.name}"

    relative_path = f"{run_id}/{dataset}/{path.name}"

    source_run = sql_literal(manifest["source_run_id"])
    batch_key = sql_literal(manifest["batch_key"])
    source_hash = sql_literal(manifest["source_manifest_sha256"])

    filename_suffix = sql_literal(relative_path)

    hash_column = (
        "ANALYTICS_SHA256" if dataset.startswith("hourly_") else "PAYLOAD_SHA256"
    )

    comparisons = []

    for column in entry["columns"]:
        name = column["name"]
        target_type = snowflake_type(column["type"])

        comparisons.append(
            f'EQUAL_NULL(l.{name.upper()}, s.$1:"{name}"::{target_type})'
        )

    comparison_sql = "\n            AND ".join(comparisons)

    # SQL identifiers and stage paths are restricted by generator validation.
    # Manifest text values are escaped through sql_literal.
    return f"""
WITH landing AS (
    SELECT *
    FROM {table}
    WHERE ENDSWITH(
        TRANSFER_FILE_NAME,
        {filename_suffix}
    )
),

landing_metrics AS (
    SELECT
        COUNT(*) AS LOADED_RECORDS,

        COUNT(DISTINCT RECORD_KEY)
            AS UNIQUE_RECORD_KEYS,

        COUNT(DISTINCT TRANSFER_FILE_ROW_NUMBER)
            AS UNIQUE_FILE_ROWS,

        MIN(TRANSFER_FILE_ROW_NUMBER)
            AS FIRST_FILE_ROW,

        MAX(TRANSFER_FILE_ROW_NUMBER)
            AS LAST_FILE_ROW,

        COUNT(DISTINCT TRANSFER_FILE_NAME)
            AS DISTINCT_FILES,

        COUNT(DISTINCT TRANSFER_FILE_CONTENT_KEY)
            AS DISTINCT_CONTENT_KEYS,

        COALESCE(COUNT_IF(
            RECORD_KEY IS NULL
            OR SOURCE_RUN_ID IS DISTINCT FROM {source_run}
            OR BATCH_KEY IS DISTINCT FROM {batch_key}
            OR SOURCE_MANIFEST_SHA256
                IS DISTINCT FROM {source_hash}
        ), 0) AS LINEAGE_ERRORS,

        COALESCE(COUNT_IF(
            TRANSFER_FILE_NAME IS NULL
            OR TRANSFER_FILE_ROW_NUMBER IS NULL
            OR TRANSFER_FILE_CONTENT_KEY IS NULL
            OR TRIM(TRANSFER_FILE_CONTENT_KEY) = ''
            OR TRANSFER_LOADED_AT IS NULL
        ), 0) AS METADATA_ERRORS,

        COALESCE(COUNT_IF(
            {hash_column} IS NULL
            OR NOT REGEXP_LIKE(
                {hash_column},
                '[0-9a-fA-F]{{64}}'
            )
        ), 0) AS INVALID_HASHES

    FROM landing
),

stage_metrics AS (
    SELECT
        COUNT(*) AS STAGED_RECORDS,

        COALESCE(COUNT_IF(
            l.TRANSFER_FILE_ROW_NUMBER IS NULL
            OR NOT EQUAL_NULL(
                l.TRANSFER_FILE_CONTENT_KEY,
                METADATA$FILE_CONTENT_KEY
            )
            OR NOT (
                {comparison_sql}
            )
        ), 0) AS VALUE_MISMATCHES

    FROM {stage_file}
        (FILE_FORMAT => '{FILE_FORMAT}') s

    LEFT JOIN landing l
        ON l.TRANSFER_FILE_ROW_NUMBER =
            METADATA$FILE_ROW_NUMBER
)

SELECT
    '{dataset}' AS DATASET,
    {expected} AS EXPECTED_RECORDS,
    l.*,
    s.*,

    CASE
        WHEN LOADED_RECORDS = {expected}
         AND UNIQUE_RECORD_KEYS = {expected}
         AND UNIQUE_FILE_ROWS = {expected}
         AND FIRST_FILE_ROW = 1
         AND LAST_FILE_ROW = {expected}
         AND DISTINCT_FILES = 1
         AND DISTINCT_CONTENT_KEYS = 1
         AND LINEAGE_ERRORS = 0
         AND METADATA_ERRORS = 0
         AND INVALID_HASHES = 0
         AND STAGED_RECORDS = {expected}
         AND VALUE_MISMATCHES = 0

        THEN 'PASSED'
        ELSE 'FAILED'
    END AS VALIDATION_STATUS

FROM landing_metrics l
CROSS JOIN stage_metrics s;
""".strip()  # noqa: S608


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument("--run-id", required=True)
    parser.add_argument("--manifest-sha256", required=True)
    parser.add_argument("--connection", required=True)
    parser.add_argument("--execute", action="store_true")

    args = parser.parse_args()

    run_id = str(UUID(args.run_id))

    manifest, validated = validate_exports(
        run_id,
        args.manifest_sha256,
    )

    require(
        manifest["source_run_id"] == run_id,
        "Manifest source run mismatch",
    )

    print("\n===== LANDING RECONCILIATION =====")

    for entry, path in validated:
        query = generate_reconciliation(
            run_id,
            manifest,
            entry,
            path,
        )

        print(
            f"\nDataset: {entry['dataset']}",
            flush=True,
        )

        if args.execute:
            snow_sql(
                args.connection,
                "ALTER SESSION SET TIMEZONE = 'UTC';\n" + query,
            )

        else:
            print(query)

    print("\nDatasets checked:", len(validated))

    if args.execute:
        print("RECONCILIATION QUERIES COMPLETED")
        print("RESULT VERIFICATION: REQUIRED")
    else:
        print("MODE: DRY RUN")

    print("LANDING TABLES MODIFIED: NO")


if __name__ == "__main__":
    main()
