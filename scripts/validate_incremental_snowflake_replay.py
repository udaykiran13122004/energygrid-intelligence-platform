"""Verify incremental Snowflake replay and correction behaviour."""

import argparse
import re
import subprocess
import tempfile
from pathlib import Path
from uuid import UUID

from merge_incremental_snowflake import (
    AUDIT_SCHEMA,
    CORE_SCHEMA,
    generate_sql,
)
from reconcile_incremental_snowflake import sql_literal
from upload_incremental_snowflake import (
    EXPECTED_DATASETS,
    require,
    validate_exports,
    validate_manifest_inventory_consistency,
    validate_transfer_manifest_hash,
)


def validate_comparison_tables(actual, expected):
    datasets = {dataset.upper() for dataset in EXPECTED_DATASETS}

    require(
        isinstance(actual, str) and isinstance(expected, str),
        "Invalid comparison expression",
    )

    for dataset in datasets:
        target = f"{CORE_SCHEMA}.{dataset}"
        baseline = f"{CORE_SCHEMA}.M12_BASELINE_{dataset}"
        fixture = f"{CORE_SCHEMA}.M12_FIXTURE_{dataset}"

        if (actual, expected) in (
            (target, baseline),
            (fixture, baseline),
        ):
            return

        if actual != target:
            continue

        landing = f"ENERGYGRID.M12_LANDING.{dataset}"

        pattern = (
            r"\s*\(\s*SELECT \*\s+FROM "
            + re.escape(landing)
            + r"\s+WHERE SOURCE_RUN_ID = "
            + r"'([0-9a-f-]{36})'\s*\)\s*"
        )

        match = re.fullmatch(pattern, expected)

        if match:
            run_id = match.group(1)
            try:
                canonical = str(UUID(run_id))
            except ValueError:
                continue

            if canonical == run_id:
                return

    raise RuntimeError("Unsupported replay comparison expression")


def compare_tables(actual, expected):
    validate_comparison_tables(actual, expected)

    # Security: Allowlisted replay table comparison expressions.
    return f"""
SELECT COUNT(*) INTO :n
FROM (
    SELECT * FROM {actual}
    MINUS
    SELECT * FROM {expected}
);

IF (n <> 0) THEN
    RAISE replay_failed;
END IF;

SELECT COUNT(*) INTO :n
FROM (
    SELECT * FROM {expected}
    MINUS
    SELECT * FROM {actual}
);

IF (n <> 0) THEN
    RAISE replay_failed;
END IF;

SELECT ABS(a.ROW_COUNT - b.ROW_COUNT)
INTO :n
FROM (
    SELECT COUNT(*) AS ROW_COUNT
    FROM {actual}
) a
CROSS JOIN (
    SELECT COUNT(*) AS ROW_COUNT
    FROM {expected}
) b;

IF (n <> 0) THEN
    RAISE replay_failed;
END IF;
"""  # noqa: S608


def validation_block(statements, message):
    require(
        message
        in (
            "INITIAL CORE AND AUDIT VALIDATION PASSED",
            "FULL RECORD REPLAY VALIDATION PASSED",
            "INSERT UPDATE AND ISOLATION VALIDATION PASSED",
        ),
        "Unsupported replay validation message",
    )

    require(
        isinstance(statements, str)
        and bool(statements.strip())
        and "$$" not in statements,
        "Invalid replay validation block",
    )

    return f"""
EXECUTE IMMEDIATE $$
DECLARE

    n INTEGER;

    replay_failed EXCEPTION (
        -20004,
        'Incremental replay verification failed'
    );

BEGIN

    {statements}

    RETURN '{message}';

END;
$$;
"""


def build_replay_sql(run_id, manifest_hash, manifest, validated):
    validate_transfer_manifest_hash(manifest_hash)

    validate_manifest_inventory_consistency(run_id, manifest, validated)

    setup = []
    initial_checks = []
    replay_checks = []
    fixture_checks = []

    run = sql_literal(run_id)

    for entry, path in validated:
        dataset = entry["dataset"].upper()

        expected = entry["record_count"]

        target = f"{CORE_SCHEMA}.{dataset}"

        landing = f"ENERGYGRID.M12_LANDING.{dataset}"

        baseline = f"{CORE_SCHEMA}.M12_BASELINE_{dataset}"

        fixture = f"{CORE_SCHEMA}.M12_FIXTURE_{dataset}"

        # Security: Temporary table names derived from validated datasets.
        setup.append(f"""
CREATE TEMPORARY TABLE {baseline} AS
SELECT * FROM {target};

CREATE TEMPORARY TABLE {fixture} AS
SELECT * FROM {target};
""")  # noqa: S608

        # Security: Validated dataset identifiers and record counts.
        initial_checks.append(f"""
SELECT COUNT(*) INTO :n
FROM {baseline};

IF (n <> {expected}) THEN
    RAISE replay_failed;
END IF;

SELECT COUNT(DISTINCT RECORD_KEY) INTO :n
FROM {baseline};

IF (n <> {expected}) THEN
    RAISE replay_failed;
END IF;
""")  # noqa: S608

        # Security: Allowlisted landing table and canonical run identifier.
        source = f"""
(
    SELECT *
    FROM {landing}
    WHERE SOURCE_RUN_ID = {run}
)
"""  # noqa: S608

        initial_checks.append(compare_tables(target, source))

        replay_checks.append(compare_tables(target, baseline))

        fixture_checks.append(compare_tables(fixture, baseline))

    production_merge = generate_sql(
        run_id,
        manifest_hash,
        manifest,
        validated,
    )

    fixture_merge = production_merge

    for entry, _ in validated:
        dataset = entry["dataset"].upper()

        original = f"{CORE_SCHEMA}.{dataset}"

        fixture = f"{CORE_SCHEMA}.M12_FIXTURE_{dataset}"

        fixture_merge = fixture_merge.replace(
            original,
            fixture,
        )

    fixture_merge = fixture_merge.replace(
        "M12_MERGE_METRICS",
        "M12_FIXTURE_METRICS",
    )

    replay_metrics = """
SELECT COUNT(*) INTO :n
FROM M12_MERGE_METRICS
WHERE EXPECTED_INSERTS = 0
  AND EXPECTED_UPDATES = 0
  AND EXPECTED_UNCHANGED = SOURCE_RECORDS;

IF (n <> 5) THEN
    RAISE replay_failed;
END IF;
"""

    fixture_metrics = """
SELECT COUNT(*) INTO :n
FROM M12_FIXTURE_METRICS
WHERE DATASET = 'fuel_observations'
  AND EXPECTED_INSERTS = 1
  AND EXPECTED_UPDATES = 1
  AND EXPECTED_UNCHANGED = SOURCE_RECORDS - 2;

IF (n <> 1) THEN
    RAISE replay_failed;
END IF;

SELECT COUNT(*) INTO :n
FROM M12_FIXTURE_METRICS
WHERE DATASET <> 'fuel_observations'
  AND EXPECTED_INSERTS = 0
  AND EXPECTED_UPDATES = 0
  AND EXPECTED_UNCHANGED = SOURCE_RECORDS;

IF (n <> 4) THEN
    RAISE replay_failed;
END IF;
"""

    # Security: Fixed audit schema and validated run identifier.
    audit_checks = f"""
SELECT COUNT(*) INTO :n
FROM {AUDIT_SCHEMA}.TRANSFER_RUNS
WHERE TRANSFER_RUN_ID = {run};

IF (n <> 1) THEN
    RAISE replay_failed;
END IF;

SELECT COUNT(*) INTO :n
FROM {AUDIT_SCHEMA}.TRANSFER_DATASET_RECONCILIATION
WHERE TRANSFER_RUN_ID = {run};

IF (n <> 5) THEN
    RAISE replay_failed;
END IF;

SELECT COUNT(DISTINCT DATASET) INTO :n
FROM {AUDIT_SCHEMA}.TRANSFER_DATASET_RECONCILIATION
WHERE TRANSFER_RUN_ID = {run}
  AND VALIDATION_STATUS = 'PASSED';

IF (n <> 5) THEN
    RAISE replay_failed;
END IF;
"""  # noqa: S608

    fuel_fixture = f"{CORE_SCHEMA}.M12_FIXTURE_FUEL_OBSERVATIONS"

    # Security: Mutation restricted to a fixed temporary fixture name.
    mutate_fixture = f"""
-- Simulate a missing current-state record.

DELETE FROM {fuel_fixture}
WHERE RECORD_KEY = (
    SELECT MIN(RECORD_KEY)
    FROM {fuel_fixture}
);

-- Simulate an older version of another record.

UPDATE {fuel_fixture}
SET
    GENERATION_MWH = IFF(
        GENERATION_MWH IS NULL,
        0,
        NULL
    ),

    PAYLOAD_SHA256 = IFF(
        PAYLOAD_SHA256 = REPEAT('0', 64),
        REPEAT('1', 64),
        REPEAT('0', 64)
    )

WHERE RECORD_KEY = (
    SELECT MAX(RECORD_KEY)
    FROM {fuel_fixture}
);
"""  # noqa: S608

    return f"""
USE ROLE ENERGYGRID_ENGINEER;
USE SECONDARY ROLES NONE;
USE WAREHOUSE ENERGYGRID_WH;
USE SCHEMA {CORE_SCHEMA};

ALTER SESSION SET TIMEZONE = 'UTC';

{chr(10).join(setup)}

{
        validation_block(
            chr(10).join(initial_checks) + audit_checks,
            "INITIAL CORE AND AUDIT VALIDATION PASSED",
        )
    }

-- Replay the same run against real current-state tables.

{production_merge}

{
        validation_block(
            chr(10).join(replay_checks) + replay_metrics,
            "FULL RECORD REPLAY VALIDATION PASSED",
        )
    }

-- Mutations are restricted to TEMPORARY fixture tables.

{mutate_fixture}

-- Execute the same MERGE logic against isolated fixtures.

{fixture_merge}

{
        validation_block(
            chr(10).join(fixture_checks)
            + fixture_metrics
            + chr(10).join(replay_checks),
            "INSERT UPDATE AND ISOLATION VALIDATION PASSED",
        )
    }

SELECT
    'ALL REPLAY VALIDATIONS PASSED'
        AS FINAL_STATUS;
"""


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument("--run-id", required=True)
    parser.add_argument("--manifest-sha256", required=True)
    parser.add_argument("--connection", required=True)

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

    sql = build_replay_sql(
        run_id,
        args.manifest_sha256,
        manifest,
        validated,
    )

    with tempfile.TemporaryDirectory(prefix="energygrid-replay-") as temporary:
        path = Path(temporary) / "replay_validation.sql"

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

    print("\nREPLAY VALIDATION CLI COMPLETED")


if __name__ == "__main__":
    main()
