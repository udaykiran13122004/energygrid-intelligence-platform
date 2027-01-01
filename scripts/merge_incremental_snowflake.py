"""Merge validated incremental datasets into current-state Snowflake tables."""

import argparse
import subprocess
import tempfile
from pathlib import Path
from uuid import UUID

from load_incremental_snowflake import (
    LANDING_SCHEMA,
    METADATA_COLUMNS,
)
from reconcile_incremental_snowflake import (
    generate_reconciliation,
    sql_literal,
)
from upload_incremental_snowflake import (
    require,
    validate_exports,
    validate_manifest_inventory_consistency,
    validate_sql_entry_metadata,
    validate_sql_manifest_metadata,
    validate_transfer_manifest_hash,
)

CORE_SCHEMA = "ENERGYGRID.M12_CORE"
AUDIT_SCHEMA = "ENERGYGRID.M12_AUDIT"

LINEAGE_COLUMNS = {
    "SOURCE_RUN_ID",
    "BATCH_KEY",
    "SOURCE_FILE",
    "SOURCE_MANIFEST_SHA256",
}


def generate_dataset_sql(run_id, manifest, entry, path):
    validate_sql_manifest_metadata(run_id, manifest)
    validate_sql_entry_metadata(run_id, entry, path)

    dataset = entry["dataset"]
    expected = entry["record_count"]

    landing = f"{LANDING_SCHEMA}.{dataset.upper()}"
    target = f"{CORE_SCHEMA}.{dataset.upper()}"

    run = sql_literal(run_id)

    file_suffix = sql_literal(f"{run_id}/{entry['relative_path']}")

    # Security: Allowlisted dataset identifier and escaped source literals.
    source = f"""
        SELECT *
        FROM {landing}
        WHERE SOURCE_RUN_ID = {run}
          AND ENDSWITH(
              TRANSFER_FILE_NAME,
              {file_suffix}
          )
    """  # noqa: S608

    columns = [column["name"].upper() for column in entry["columns"]] + list(
        METADATA_COLUMNS
    )

    require(
        "RECORD_KEY" in columns,
        f"Missing record key: {dataset}",
    )

    hash_column = (
        "ANALYTICS_SHA256" if dataset.startswith("hourly_") else "PAYLOAD_SHA256"
    )

    require(
        hash_column in columns,
        f"Missing change hash: {dataset}",
    )

    business_columns = [
        column
        for column in columns
        if column not in LINEAGE_COLUMNS
        and column not in METADATA_COLUMNS
        and column not in {"RECORD_KEY", hash_column}
    ]

    business_mismatch = " OR ".join(
        f"NOT EQUAL_NULL(t.{column}, s.{column})" for column in business_columns
    )

    updates = ",\n".join(
        f"{column} = s.{column}" for column in columns if column != "RECORD_KEY"
    )

    inserts = ", ".join(columns)

    values = ", ".join(f"s.{column}" for column in columns)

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

    # Security: Validated dataset metadata, columns and numeric fields.
    return f"""

-- Validate the persisted dataset audit.

SELECT COUNT(*) INTO :n
FROM {AUDIT_SCHEMA}.TRANSFER_DATASET_RECONCILIATION
WHERE TRANSFER_RUN_ID = {run}
  AND DATASET = {sql_literal(dataset)}
  AND TARGET_TABLE = {sql_literal(landing)}
  AND RELATIVE_FILE_PATH =
      {sql_literal(entry["relative_path"])}
  AND FILE_SHA256 = {sql_literal(entry["sha256"])}
  AND FILE_SIZE_BYTES = {entry["size_bytes"]}
  AND EXPECTED_RECORDS = {expected}
  AND LOADED_RECORDS = {expected}
  AND STAGED_RECORDS = {expected}
  AND UNIQUE_RECORD_KEYS = {expected}
  AND VALIDATION_STATUS = 'PASSED';

IF (n <> 1) THEN
    RAISE merge_validation_failed;
END IF;


-- Revalidate live landing values against the staged file.

SELECT COUNT(*) INTO :n
FROM (
    {reconciliation}
) r
WHERE VALIDATION_STATUS = 'PASSED';

IF (n <> 1) THEN
    RAISE merge_validation_failed;
END IF;


-- Reject missing or unexpected source records.

SELECT COUNT(*) INTO :n
FROM {landing}
WHERE SOURCE_RUN_ID = {run};

IF (n <> {expected}) THEN
    RAISE merge_validation_failed;
END IF;

SELECT COUNT(*) INTO :n
FROM ({source}) s;

IF (n <> {expected}) THEN
    RAISE merge_validation_failed;
END IF;


-- Reject duplicate or invalid incoming keys.

SELECT COUNT(*) INTO :n
FROM (
    SELECT RECORD_KEY
    FROM ({source}) s
    GROUP BY RECORD_KEY
    HAVING COUNT(*) > 1
        OR RECORD_KEY IS NULL
        OR TRIM(RECORD_KEY) = ''
);

IF (n > 0) THEN
    RAISE merge_validation_failed;
END IF;


-- Reject duplicate or invalid target keys.

SELECT COUNT(*) INTO :n
FROM (
    SELECT RECORD_KEY
    FROM {target}
    GROUP BY RECORD_KEY
    HAVING COUNT(*) > 1
        OR RECORD_KEY IS NULL
        OR TRIM(RECORD_KEY) = ''
);

IF (n > 0) THEN
    RAISE merge_validation_failed;
END IF;


-- Reject identical hashes with different business values.

SELECT COUNT(*) INTO :n
FROM ({source}) s
JOIN {target} t
    ON t.RECORD_KEY = s.RECORD_KEY
WHERE EQUAL_NULL(t.{hash_column}, s.{hash_column})
  AND ({business_mismatch});

IF (n > 0) THEN
    RAISE merge_validation_failed;
END IF;


-- Classify expected insert, update and no-op operations.

INSERT INTO M12_MERGE_METRICS
SELECT
    {sql_literal(dataset)},
    COUNT(*),

    COALESCE(COUNT_IF(
        t.RECORD_KEY IS NULL
    ), 0),

    COALESCE(COUNT_IF(
        t.RECORD_KEY IS NOT NULL
        AND t.{hash_column}
            IS DISTINCT FROM s.{hash_column}
    ), 0),

    COALESCE(COUNT_IF(
        t.RECORD_KEY IS NOT NULL
        AND EQUAL_NULL(
            t.{hash_column},
            s.{hash_column}
        )
    ), 0)

FROM ({source}) s
LEFT JOIN {target} t
    ON t.RECORD_KEY = s.RECORD_KEY;


-- Apply deterministic incremental changes.

MERGE INTO {target} t

USING ({source}) s

ON t.RECORD_KEY = s.RECORD_KEY

WHEN MATCHED
    AND t.{hash_column}
        IS DISTINCT FROM s.{hash_column}

THEN UPDATE SET

{updates}

WHEN NOT MATCHED THEN

    INSERT ({inserts})

    VALUES ({values});


-- Ensure all incoming business values exist in current state.

SELECT COUNT(*) INTO :n
FROM ({source}) s

LEFT JOIN {target} t
    ON t.RECORD_KEY = s.RECORD_KEY

WHERE t.RECORD_KEY IS NULL
   OR NOT EQUAL_NULL(
       t.{hash_column},
       s.{hash_column}
   )
   OR ({business_mismatch});

IF (n > 0) THEN
    RAISE merge_validation_failed;
END IF;
"""  # noqa: S608


def validate_merge_sql_boundary(query):
    require(
        isinstance(query, str) and query.count("$$") == 2,
        "Invalid MERGE SQL delimiter count",
    )

    opening, body, closing = query.split("$$")

    require(
        opening.rstrip().endswith("EXECUTE IMMEDIATE"),
        "Invalid MERGE SQL opening boundary",
    )

    require(
        closing.lstrip().startswith(";"),
        "Invalid MERGE SQL closing boundary",
    )

    require(
        bool(body.strip()),
        "Empty MERGE SQL block",
    )

    return query


def generate_sql(run_id, manifest_hash, manifest, validated):

    validate_sql_manifest_metadata(run_id, manifest)
    validate_transfer_manifest_hash(manifest_hash)
    validate_manifest_inventory_consistency(run_id, manifest, validated)

    run = sql_literal(run_id)

    expected_records = sum(entry["record_count"] for entry, _ in validated)

    dataset_sql = "\n".join(
        generate_dataset_sql(
            run_id,
            manifest,
            entry,
            path,
        )
        for entry, path in validated
    )

    # Security: Validated inventory and enforced SQL delimiter boundary.
    return validate_merge_sql_boundary(f"""
USE ROLE ENERGYGRID_ENGINEER;
USE SECONDARY ROLES NONE;
USE WAREHOUSE ENERGYGRID_WH;
USE SCHEMA {CORE_SCHEMA};

ALTER SESSION SET TIMEZONE = 'UTC';

ALTER SESSION SET
    ERROR_ON_NONDETERMINISTIC_MERGE = TRUE;

CREATE TEMPORARY TABLE M12_MERGE_METRICS (
    DATASET VARCHAR,
    SOURCE_RECORDS NUMBER,
    EXPECTED_INSERTS NUMBER,
    EXPECTED_UPDATES NUMBER,
    EXPECTED_UNCHANGED NUMBER
);

EXECUTE IMMEDIATE $$
DECLARE
    n INTEGER;

    merge_validation_failed EXCEPTION (
        -20003,
        'Incremental MERGE validation failed'
    );

BEGIN

    BEGIN TRANSACTION;

    SELECT COUNT(*) INTO :n
    FROM {AUDIT_SCHEMA}.TRANSFER_RUNS
    WHERE TRANSFER_RUN_ID = {run}
      AND SOURCE_RUN_ID = {run}
      AND TRANSFER_MANIFEST_SHA256 =
          {sql_literal(manifest_hash)}
      AND EXPECTED_DATASETS = {len(validated)}
      AND VALIDATED_DATASETS = {len(validated)}
      AND EXPECTED_FILES = {len(validated)}
      AND VALIDATED_FILES = {len(validated)}
      AND EXPECTED_RECORDS = {expected_records}
      AND LOADED_RECORDS = {expected_records}
      AND STAGED_RECORDS = {expected_records}
      AND LINEAGE_ERRORS = 0
      AND METADATA_ERRORS = 0
      AND INVALID_HASHES = 0
      AND VALUE_MISMATCHES = 0
      AND VALIDATION_STATUS = 'PASSED';

    IF (n <> 1) THEN
        RAISE merge_validation_failed;
    END IF;

    {dataset_sql}

    SELECT COUNT(*) INTO :n
    FROM M12_MERGE_METRICS
    WHERE SOURCE_RECORDS <>
          EXPECTED_INSERTS
          + EXPECTED_UPDATES
          + EXPECTED_UNCHANGED;

    IF (n > 0) THEN
        RAISE merge_validation_failed;
    END IF;

    COMMIT;

    RETURN 'INCREMENTAL MERGE TRANSACTION COMMITTED';

EXCEPTION
    WHEN OTHER THEN
        ROLLBACK;
        RAISE;
END;
$$;

SELECT *
FROM M12_MERGE_METRICS
ORDER BY DATASET;

SELECT
    COUNT(*) AS DATASETS,
    SUM(SOURCE_RECORDS) AS SOURCE_RECORDS,
    SUM(EXPECTED_INSERTS) AS EXPECTED_INSERTS,
    SUM(EXPECTED_UPDATES) AS EXPECTED_UPDATES,
    SUM(EXPECTED_UNCHANGED) AS EXPECTED_UNCHANGED
FROM M12_MERGE_METRICS;
""")  # noqa: S608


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

    print("\n===== INCREMENTAL MERGE PLAN =====")
    print("Run ID:", run_id)
    print("Datasets:", len(validated))
    print("SQL GENERATION: PASSED")

    if not args.execute:
        print(sql)
        print("\nMODE: DRY RUN")
        print("CORE TABLES MODIFIED: NO")
        return

    with tempfile.TemporaryDirectory(prefix="energygrid-merge-") as temporary:
        path = Path(temporary) / "incremental_merge.sql"

        path.write_text(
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
                str(path),
            ],
            check=True,
        )

    print("\nMERGE CLI EXECUTION COMPLETED")


if __name__ == "__main__":
    main()
