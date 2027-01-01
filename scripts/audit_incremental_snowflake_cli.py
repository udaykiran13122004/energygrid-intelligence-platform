"""Persist incremental transfer audit results through Snowflake CLI."""

import argparse
import subprocess
import tempfile
from pathlib import Path
from uuid import UUID

from load_incremental_snowflake import LANDING_SCHEMA
from reconcile_incremental_snowflake import (
    generate_reconciliation,
    sql_literal,
)
from upload_incremental_snowflake import (
    require,
    validate_exports,
    validate_manifest_inventory_consistency,
    validate_sql_manifest_metadata,
    validate_transfer_manifest_hash,
)

AUDIT_SCHEMA = "ENERGYGRID.M12_AUDIT"

RUN_TABLE = f"{AUDIT_SCHEMA}.TRANSFER_RUNS"

DATASET_TABLE = f"{AUDIT_SCHEMA}.TRANSFER_DATASET_RECONCILIATION"

WORK_DATASETS = "M12_AUDIT_WORK_DATASETS"
WORK_RUN = "M12_AUDIT_WORK_RUN"

ERROR_COLUMNS = (
    "LINEAGE_ERRORS",
    "METADATA_ERRORS",
    "INVALID_HASHES",
    "VALUE_MISMATCHES",
)

DATASET_COLUMNS = [
    "TRANSFER_RUN_ID",
    "DATASET",
    "SOURCE_TABLE",
    "TARGET_TABLE",
    "RELATIVE_FILE_PATH",
    "FILE_SHA256",
    "FILE_SIZE_BYTES",
    "EXPECTED_RECORDS",
    "LOADED_RECORDS",
    "STAGED_RECORDS",
    "UNIQUE_RECORD_KEYS",
    "UNIQUE_FILE_ROWS",
    "FIRST_FILE_ROW",
    "LAST_FILE_ROW",
    "DISTINCT_FILES",
    "DISTINCT_CONTENT_KEYS",
    *ERROR_COLUMNS,
    "VALIDATION_STATUS",
]

RUN_COLUMNS = [
    "TRANSFER_RUN_ID",
    "SOURCE_RUN_ID",
    "BATCH_KEY",
    "SOURCE_MANIFEST_SHA256",
    "TRANSFER_MANIFEST_SHA256",
    "EXPECTED_DATASETS",
    "VALIDATED_DATASETS",
    "EXPECTED_FILES",
    "VALIDATED_FILES",
    "EXPECTED_RECORDS",
    "LOADED_RECORDS",
    "STAGED_RECORDS",
    *ERROR_COLUMNS,
    "VALIDATION_STATUS",
]


def generate_merge(table, source, columns, keys):

    # Only approved audit table and column combinations
    # may participate in generated MERGE statements.
    allowed = (
        (
            RUN_TABLE,
            WORK_RUN,
            RUN_COLUMNS,
            ("TRANSFER_RUN_ID",),
        ),
        (
            DATASET_TABLE,
            WORK_DATASETS,
            DATASET_COLUMNS,
            ("TRANSFER_RUN_ID", "DATASET"),
        ),
    )

    require(
        (table, source, columns, keys) in allowed,
        "Invalid audit MERGE configuration",
    )

    condition = " AND ".join(f"t.{key} = s.{key}" for key in keys)

    updates = [f"{column} = s.{column}" for column in columns if column not in keys]

    updates.append("VALIDATED_AT = CURRENT_TIMESTAMP()")

    if table == RUN_TABLE:
        updates.append("UPDATED_AT = CURRENT_TIMESTAMP()")

    insert_columns = ", ".join(columns + ["VALIDATED_AT"])

    insert_values = ", ".join(
        [f"s.{column}" for column in columns] + ["CURRENT_TIMESTAMP()"]
    )

    # Security: Approved audit table, column and key combinations.
    return f"""
MERGE INTO {table} t
USING {source} s
ON {condition}

WHEN MATCHED THEN
    UPDATE SET {", ".join(updates)}

WHEN NOT MATCHED THEN
    INSERT ({insert_columns})
    VALUES ({insert_values});
"""  # noqa: S608


def generate_sql(run_id, manifest_hash, manifest, validated):

    validate_sql_manifest_metadata(run_id, manifest)
    validate_transfer_manifest_hash(manifest_hash)
    validate_manifest_inventory_consistency(run_id, manifest, validated)

    run = sql_literal(run_id)
    checksum = sql_literal(manifest_hash)

    dataset_queries = []

    for entry, path in validated:
        dataset = entry["dataset"]

        reconciliation = (
            generate_reconciliation(
                run_id,
                manifest,
                entry,
                path,
            )
            .strip()
            .rstrip(";")
        )

        target = f"{LANDING_SCHEMA}.{dataset.upper()}"

        # Security: Validated inventory, numeric fields and escaped literals.
        dataset_queries.append(f"""
SELECT
    {run} AS TRANSFER_RUN_ID,
    {sql_literal(entry["source_table"])} AS SOURCE_TABLE,
    {sql_literal(target)} AS TARGET_TABLE,
    {sql_literal(entry["relative_path"])} AS RELATIVE_FILE_PATH,
    {sql_literal(entry["sha256"])} AS FILE_SHA256,
    {entry["size_bytes"]} AS FILE_SIZE_BYTES,
    r.*
FROM (
    {reconciliation}
) r
""")  # noqa: S608

    combined = "\nUNION ALL\n".join(dataset_queries)

    expected_datasets = len(validated)

    expected_records = sum(entry["record_count"] for entry, _ in validated)

    error_totals = ",\n".join(
        f"COALESCE(SUM({column}), 0) AS {column}" for column in ERROR_COLUMNS
    )

    no_errors = " AND ".join(
        f"COALESCE(SUM({column}), 0) = 0" for column in ERROR_COLUMNS
    )

    merge_run = generate_merge(
        RUN_TABLE,
        WORK_RUN,
        RUN_COLUMNS,
        ("TRANSFER_RUN_ID",),
    )

    merge_datasets = generate_merge(
        DATASET_TABLE,
        WORK_DATASETS,
        DATASET_COLUMNS,
        ("TRANSFER_RUN_ID", "DATASET"),
    )

    # Security: Validated manifest metadata and controlled SQL fragments.
    return f"""
USE ROLE ENERGYGRID_ENGINEER;
USE SECONDARY ROLES NONE;
USE WAREHOUSE ENERGYGRID_WH;
USE SCHEMA {AUDIT_SCHEMA};

ALTER SESSION SET TIMEZONE = 'UTC';

CREATE TEMPORARY TABLE {WORK_DATASETS} AS
{combined};

CREATE TEMPORARY TABLE {WORK_RUN} AS
SELECT
    {run} AS TRANSFER_RUN_ID,
    {sql_literal(manifest["source_run_id"])}
        AS SOURCE_RUN_ID,
    {sql_literal(manifest["batch_key"])}
        AS BATCH_KEY,
    {sql_literal(manifest["source_manifest_sha256"])}
        AS SOURCE_MANIFEST_SHA256,
    {checksum} AS TRANSFER_MANIFEST_SHA256,

    {expected_datasets} AS EXPECTED_DATASETS,

    COALESCE(COUNT_IF(VALIDATION_STATUS = 'PASSED'), 0)
        AS VALIDATED_DATASETS,

    {expected_datasets} AS EXPECTED_FILES,

    COALESCE(SUM(IFF(
        VALIDATION_STATUS = 'PASSED',
        DISTINCT_FILES,
        0
    )), 0) AS VALIDATED_FILES,

    {expected_records} AS EXPECTED_RECORDS,

    COALESCE(SUM(LOADED_RECORDS), 0) AS LOADED_RECORDS,

    COALESCE(SUM(STAGED_RECORDS), 0) AS STAGED_RECORDS,

    {error_totals},

    CASE
        WHEN COUNT(*) = {expected_datasets}

         AND COUNT(DISTINCT DATASET)
            = {expected_datasets}

         AND COUNT_IF(VALIDATION_STATUS = 'PASSED')
            = {expected_datasets}

         AND SUM(DISTINCT_FILES)
            = {expected_datasets}

         AND SUM(EXPECTED_RECORDS)
            = {expected_records}

         AND SUM(LOADED_RECORDS)
            = {expected_records}

         AND SUM(STAGED_RECORDS)
            = {expected_records}

         AND {no_errors}

        THEN 'PASSED'
        ELSE 'FAILED'
    END AS VALIDATION_STATUS

FROM {WORK_DATASETS};


EXECUTE IMMEDIATE $$
DECLARE
    n INTEGER;

    audit_conflict EXCEPTION (
        -20001,
        'Audit uniqueness or manifest conflict'
    );

BEGIN

    BEGIN TRANSACTION;

    SELECT COUNT(*) INTO :n
    FROM {RUN_TABLE}
    WHERE TRANSFER_RUN_ID = {run};

    IF (n > 1) THEN
        RAISE audit_conflict;
    END IF;

    SELECT COUNT(*) INTO :n
    FROM {RUN_TABLE}
    WHERE TRANSFER_RUN_ID = {run}
      AND TRANSFER_MANIFEST_SHA256
          IS DISTINCT FROM {checksum};

    IF (n > 0) THEN
        RAISE audit_conflict;
    END IF;

    SELECT COUNT(*) INTO :n
    FROM (
        SELECT DATASET
        FROM {DATASET_TABLE}
        WHERE TRANSFER_RUN_ID = {run}
        GROUP BY DATASET
        HAVING COUNT(*) > 1
    );

    IF (n > 0) THEN
        RAISE audit_conflict;
    END IF;

    SELECT COUNT(*) INTO :n
    FROM {DATASET_TABLE} d
    WHERE d.TRANSFER_RUN_ID = {run}
      AND (
          NOT EXISTS (
              SELECT 1
              FROM {RUN_TABLE} r
              WHERE r.TRANSFER_RUN_ID =
                    d.TRANSFER_RUN_ID
          )
          OR NOT EXISTS (
              SELECT 1
              FROM {WORK_DATASETS} w
              WHERE w.DATASET = d.DATASET
          )
      );

    IF (n > 0) THEN
        RAISE audit_conflict;
    END IF;

    {merge_run}

    {merge_datasets}

    SELECT COUNT(*) INTO :n
    FROM {RUN_TABLE}
    WHERE TRANSFER_RUN_ID = {run};

    IF (n <> 1) THEN
        RAISE audit_conflict;
    END IF;

    SELECT COUNT(*) INTO :n
    FROM {DATASET_TABLE}
    WHERE TRANSFER_RUN_ID = {run};

    IF (n <> {expected_datasets}) THEN
        RAISE audit_conflict;
    END IF;

    COMMIT;

    RETURN 'AUDIT TRANSACTION COMMITTED';

EXCEPTION
    WHEN OTHER THEN
        ROLLBACK;
        RAISE;
END;
$$;


SELECT
    DATASET,
    EXPECTED_RECORDS,
    LOADED_RECORDS,
    STAGED_RECORDS,
    LINEAGE_ERRORS,
    METADATA_ERRORS,
    INVALID_HASHES,
    VALUE_MISMATCHES,
    VALIDATION_STATUS
FROM {DATASET_TABLE}
WHERE TRANSFER_RUN_ID = {run}
ORDER BY DATASET;


SELECT
    EXPECTED_DATASETS,
    VALIDATED_DATASETS,
    EXPECTED_FILES,
    VALIDATED_FILES,
    EXPECTED_RECORDS,
    LOADED_RECORDS,
    STAGED_RECORDS,
    VALIDATION_STATUS AS FINAL_STATUS
FROM {RUN_TABLE}
WHERE TRANSFER_RUN_ID = {run};


EXECUTE IMMEDIATE $$
DECLARE
    n INTEGER;

    validation_failed EXCEPTION (
        -20002,
        'Transfer reconciliation failed'
    );

BEGIN

    SELECT COUNT(*) INTO :n
    FROM {RUN_TABLE}
    WHERE TRANSFER_RUN_ID = {run}
      AND VALIDATION_STATUS = 'PASSED';

    IF (n <> 1) THEN
        RAISE validation_failed;
    END IF;

    RETURN 'FINAL STATUS: PASSED';

END;
$$;
"""  # noqa: S608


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

    sql = generate_sql(
        run_id,
        args.manifest_sha256,
        manifest,
        validated,
    )

    print("\n===== AUDIT PLAN =====")
    print("Run ID:", run_id)
    print("Datasets:", len(validated))
    print("SQL generation: PASSED")

    if not args.execute:
        print(sql)
        print("\nMODE: DRY RUN")
        print("Audit tables modified: NO")
        return

    with tempfile.TemporaryDirectory(prefix="energygrid-audit-") as temporary:
        sql_path = Path(temporary) / "transfer_audit.sql"

        sql_path.write_text(
            sql,
            encoding="utf-8",
        )

        subprocess.run(
            [
                "snow",
                "sql",
                "--connection",
                args.connection,
                "--role",
                "ENERGYGRID_ENGINEER",
                "--warehouse",
                "ENERGYGRID_WH",
                "--filename",
                str(sql_path),
            ],
            check=True,
        )

    print("\nAUDIT CLI EXECUTION COMPLETED")


if __name__ == "__main__":
    main()
