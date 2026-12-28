"""Evaluate Snowflake monitoring snapshots against warehouse contracts."""

import re

from datetime import date, datetime, time, timezone

from src.monitoring.drift import detect_schema_drift

from src.monitoring.measurements import (
    freshness_lag_seconds,
    record_count_difference,
    validate_count,
)

from src.monitoring.snowflake import DATASETS


ERROR_COLUMNS = (
    "LINEAGE_ERRORS",
    "METADATA_ERRORS",
    "INVALID_HASHES",
    "VALUE_MISMATCHES",
)


def read_contract(sql):

    contracts = {}

    for table, body in re.findall(
        r"CREATE TABLE IF NOT EXISTS "
        r"ENERGYGRID\.M12_LANDING\.([A-Z_]+)"
        r"\s*\((.*?)\);",
        sql,
        flags=re.S,
    ):

        name = table.lower()

        if name in contracts:
            raise ValueError("Duplicate table definition.")

        columns = []

        for line in body.strip().splitlines():

            line = line.strip().rstrip(",")

            match = re.fullmatch(
                r"([A-Z_0-9]+)\s+"
                r"(VARCHAR(?:\(\d+\))?|"
                r"NUMBER\(\d+,\s*\d+\)|"
                r"FLOAT|DATE|BOOLEAN|"
                r"TIMESTAMP_LTZ(?:\(\d+\))?)"
                r"(?:\s+(NOT NULL))?",
                line,
            )

            if not match:
                raise ValueError(
                    f"Unsupported column declaration: {line}"
                )

            column, dtype, not_null = match.groups()

            dtype = dtype.replace(" ", "")

            if dtype == "VARCHAR":
                dtype = "TEXT(16777216)"

            elif dtype.startswith("VARCHAR("):
                dtype = dtype.replace("VARCHAR", "TEXT")

            elif dtype == "TIMESTAMP_LTZ":
                dtype = "TIMESTAMP_LTZ(9)"

            columns.append({
                "name": column,
                "data_type": dtype,
                "nullable": not_null is None,
            })

        contracts[name] = columns

    if set(contracts) != set(DATASETS):
        raise ValueError("Incomplete warehouse contract.")

    return contracts


def observed_contract(rows, dataset):

    columns = []

    matching = sorted(
        (
            row for row in rows
            if row["TABLE_NAME"] == dataset.upper()
        ),
        key=lambda row: row["ORDINAL_POSITION"],
    )

    if not matching:
        return None

    for row in matching:

        dtype = row["DATA_TYPE"]

        if dtype in {"TEXT", "VARCHAR"}:

            dtype = (
                f"TEXT({row['CHARACTER_MAXIMUM_LENGTH']})"
            )

        elif dtype == "NUMBER":

            dtype = (
                f"NUMBER({row['NUMERIC_PRECISION']},"
                f"{row['NUMERIC_SCALE']})"
            )

        elif dtype.startswith("TIMESTAMP_"):

            dtype += f"({row['DATETIME_PRECISION']})"

        if row["IS_NULLABLE"] not in {"YES", "NO"}:
            raise ValueError("Invalid column metadata.")

        columns.append({
            "name": row["COLUMN_NAME"],
            "data_type": dtype,
            "nullable": row["IS_NULLABLE"] == "YES",
        })

    return columns


def index_datasets(rows):

    indexed = {
        row["DATASET"]: row for row in rows
    }

    if (
        len(indexed) != len(rows)
        or set(indexed) != set(DATASETS)
    ):
        raise ValueError("Unexpected dataset inventory.")

    return indexed


def count_value(row, key):

    return validate_count(row[key], key)


def audit_issues(row, expected):

    issues = int(row["VALIDATION_STATUS"] != "PASSED")

    for key in ("EXPECTED_RECORDS", "LOADED_RECORDS", "STAGED_RECORDS"):

        issues += int(count_value(row, key) != expected)

    issues += sum(
        count_value(row, key)
        for key in ERROR_COLUMNS
    )

    return issues


def build_checks(snapshot, contracts):

    run_id = snapshot["RUN_ID"]

    start = date.fromisoformat(snapshot["WINDOW_START"])
    end = date.fromisoformat(snapshot["WINDOW_END"])

    if end <= start:
        raise ValueError("Invalid snapshot window.")

    reference = datetime.combine(
        end, time.min, tzinfo=timezone.utc
    )

    observed_at = datetime.fromisoformat(
        snapshot["COLLECTED_AT"]
    )

    if (
        observed_at.utcoffset() is None
        or observed_at < reference
    ):
        raise ValueError("Invalid snapshot collection time.")

    expected_batch = (
        f"energygrid_incremental_pipeline:{start}:{end}"
    )

    if snapshot["BATCH_KEY"] != expected_batch:
        raise ValueError("Snapshot batch identity mismatch.")

    core = index_datasets(snapshot["CORE"])
    audit = index_datasets(snapshot["DATASET_AUDIT"])

    if len(snapshot["RUN_AUDIT"]) != 1:
        raise ValueError("Run audit evidence is missing or ambiguous.")

    run = snapshot["RUN_AUDIT"][0]

    if (
        run["TRANSFER_RUN_ID"] != run_id
        or run["SOURCE_RUN_ID"] != run_id
        or run["BATCH_KEY"] != expected_batch
    ):
        raise ValueError("Run audit identity mismatch.")

    checks = []

    def add(target, metric, category, value,
            operator="eq", threshold=0, unit="count"):

        checks.append({
            "rule_key": f"{target}.{metric}",
            "target_key": target,
            "category": category,
            "value": value,
            "settings": {
                "metric_key": metric,
                "operator": operator,
                "threshold": threshold,
                "unit": unit,
            },
        })

    expected_total = 0

    for dataset in sorted(DATASETS):

        row = core[dataset]
        evidence = audit[dataset]

        if evidence["TRANSFER_RUN_ID"] != run_id:
            raise ValueError("Dataset audit identity mismatch.")

        target = f"snowflake.m12_core.{dataset}"

        expected = count_value(evidence, "EXPECTED_RECORDS")
        actual = count_value(row, "RECORD_COUNT")

        expected_total += expected

        add(
            target,
            "record_count_difference",
            "COMPLETENESS",
            record_count_difference(expected, actual),
            unit="records",
        )

        null_keys = count_value(row, "NULL_KEYS")
        duplicates = count_value(row, "DUPLICATE_KEYS")
        unique = count_value(row, "UNIQUE_RECORD_KEYS")

        if unique + null_keys + duplicates != actual:
            raise ValueError("Inconsistent record key metrics.")

        add(
            target, "record_key_issues",
            "COMPLETENESS", null_keys + duplicates,
        )

        add(
            target, "invalid_timestamps",
            "COMPLETENESS",
            count_value(row, "INVALID_TIMESTAMPS"),
        )

        add(
            target, "invalid_batch_rows",
            "RECONCILIATION",
            count_value(row, "INVALID_BATCH_ROWS"),
        )

        issues = audit_issues(evidence, expected)

        for key in ("UNIQUE_RECORD_KEYS", "UNIQUE_FILE_ROWS"):
            issues += int(count_value(evidence, key) != expected)

        add(
            target, "audit_issues",
            "RECONCILIATION", issues,
        )

        schema = detect_schema_drift(
            contracts[dataset],
            observed_contract(snapshot["SCHEMA"], dataset),
            order_sensitive=True,
        )

        add(
            target, "schema_differences",
            "SCHEMA_DRIFT",
            None if schema is None else schema["difference_count"],
        )

        latest = row["LATEST_OBSERVATION"]

        if latest is not None:

            try:

                lag = freshness_lag_seconds(
                    datetime.fromisoformat(latest),
                    reference,
                )

            except ValueError:
                lag = "invalid-freshness"

        else:
            lag = None

        add(
            target, "freshness_lag_seconds",
            "FRESHNESS", lag,
            operator="le",
            threshold=3600,
            unit="seconds",
        )

    issues = audit_issues(run, expected_total)

    for key in (
        "EXPECTED_DATASETS",
        "VALIDATED_DATASETS",
        "EXPECTED_FILES",
        "VALIDATED_FILES",
    ):
        issues += int(count_value(run, key) != len(DATASETS))

    add(
        "snowflake.m12_audit.transfer_runs",
        "audit_issues",
        "RECONCILIATION",
        issues,
    )

    return checks
