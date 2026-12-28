"""Generate and execute manifest-driven incremental Snowflake loads."""

import argparse
import re

from uuid import UUID

from upload_incremental_snowflake import (
    STAGE,
    require,
    snow_sql,
    validate_exports,
)


LANDING_SCHEMA = "ENERGYGRID.M12_LANDING"

FILE_FORMAT = (
    "ENERGYGRID.M12_LANDING.M12_PARQUET_FORMAT"
)

METADATA_COLUMNS = {
    "TRANSFER_FILE_NAME":
        "METADATA$FILENAME::VARCHAR",

    "TRANSFER_FILE_ROW_NUMBER":
        "METADATA$FILE_ROW_NUMBER::NUMBER(19,0)",

    "TRANSFER_FILE_CONTENT_KEY":
        "METADATA$FILE_CONTENT_KEY::VARCHAR",

    "TRANSFER_LOADED_AT":
        "METADATA$START_SCAN_TIME::TIMESTAMP_LTZ",
}


def snowflake_type(source_type):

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
            1 <= precision <= 38
            and 0 <= scale <= precision,
            f"Invalid decimal type: {source_type}",
        )

        return f"NUMBER({precision},{scale})"

    raise ValueError(
        f"Unsupported source type: {source_type}"
    )


def generate_copy_statement(run_id, entry, path):

    dataset = entry["dataset"]

    target_table = (
        f"{LANDING_SCHEMA}.{dataset.upper()}"
    )

    target_columns = []
    source_expressions = []

    for column in entry["columns"]:

        name = column["name"]

        require(
            re.fullmatch(
                r"[a-z][a-z0-9_]*",
                name,
            ),
            f"Invalid source column: {name}",
        )

        target_type = snowflake_type(
            column["type"]
        )

        target_columns.append(name.upper())

        source_expressions.append(
            f'$1:"{name}"::{target_type}'
        )

    require(
        len(target_columns)
        == len(set(target_columns)),
        f"Duplicate source columns: {dataset}",
    )

    require(
        not set(target_columns)
        .intersection(METADATA_COLUMNS),
        "Source and metadata column collision",
    )

    target_columns.extend(
        METADATA_COLUMNS.keys()
    )

    source_expressions.extend(
        METADATA_COLUMNS.values()
    )

    columns_sql = ",\n    ".join(
        target_columns
    )

    expressions_sql = ",\n        ".join(
        source_expressions
    )

    stage_directory = (
        f"@{STAGE}/{run_id}/{dataset}/"
    )

    return f"""
COPY INTO {target_table} (
    {columns_sql}
)
FROM (
    SELECT
        {expressions_sql}
    FROM {stage_directory}
)
FILES = ('{path.name}')
FILE_FORMAT = (
    FORMAT_NAME = '{FILE_FORMAT}'
)
ON_ERROR = ABORT_STATEMENT
FORCE = FALSE
PURGE = FALSE;
""".strip()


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
        "--load",
        action="store_true",
    )

    args = parser.parse_args()

    run_id = str(UUID(args.run_id))

    validated = validate_exports(
        run_id,
        args.manifest_sha256,
    )

    statements = []

    print("\n===== COPY INTO GENERATION =====")

    for entry, path in validated:

        statement = generate_copy_statement(
            run_id,
            entry,
            path,
        )

        statements.append(
            (entry, statement)
        )

        print(
            f"\nDataset: {entry['dataset']}"
        )

        print(
            "Expected records:",
            entry["record_count"],
        )

        print(
            "Target columns:",
            len(entry["columns"]) + 4,
        )

        print(statement)

    print("\n===== LOAD PLAN SUMMARY =====")

    print("Run ID:", run_id)
    print("COPY statements:", len(statements))

    print(
        "Expected records:",
        sum(
            entry["record_count"]
            for entry, _ in statements
        ),
    )

    print(
        "Mapped source columns:",
        sum(
            len(entry["columns"])
            for entry, _ in statements
        ),
    )

    print("SQL GENERATION: PASSED")

    if not args.load:
        print("MODE: DRY RUN")
        print("SNOWFLAKE TABLES MODIFIED: NO")
        return

    print("\n===== EXECUTING SNOWFLAKE LOAD =====")

    for entry, statement in statements:

        print(
            f"\nLoading: {entry['dataset']}",
            flush=True,
        )

        snow_sql(
            args.connection,
            "ALTER SESSION SET TIMEZONE = 'UTC';\n"
            + statement,
        )

    print("\nCOPY COMMANDS COMPLETED")
    print("LANDING RECONCILIATION: PENDING")


if __name__ == "__main__":
    main()
