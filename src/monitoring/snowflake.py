"""Read-only Snowflake monitoring evidence collection."""

import json
import re
import subprocess
from datetime import date
from uuid import UUID

DATASETS = {
    "fuel_observations": "PERIOD_END_UTC",
    "region_observations": "PERIOD_END_UTC",
    "weather_observations": "OBSERVED_AT_UTC",
    "hourly_electricity": "PERIOD_END_UTC",
    "hourly_weather": "OBSERVED_HOUR_END_UTC",
}


def monitoring_query(run_id, window_start, window_end):

    run_id = str(UUID(run_id))

    start = date.fromisoformat(window_start)
    end = date.fromisoformat(window_end)

    if end <= start:
        raise ValueError("Invalid monitoring window.")

    batch_key = f"energygrid_incremental_pipeline:{start}:{end}"

    queries = []

    for dataset, column in DATASETS.items():
        # Identifiers come from the internal DATASETS mapping.
        # UUID and date values are normalized before interpolation.
        queries.append(
            f"""
        SELECT
            '{dataset}' AS DATASET,
            COUNT(*) AS RECORD_COUNT,
            COUNT(DISTINCT RECORD_KEY) AS UNIQUE_RECORD_KEYS,
            COUNT(*) - COUNT(RECORD_KEY) AS NULL_KEYS,
            COUNT(RECORD_KEY) -
                COUNT(DISTINCT RECORD_KEY) AS DUPLICATE_KEYS,
            COALESCE(COUNT_IF(
                TRY_TO_TIMESTAMP_TZ({column}) IS NULL
            ), 0) AS INVALID_TIMESTAMPS,
            COALESCE(COUNT_IF(
                BATCH_KEY IS NULL
                OR BATCH_KEY <> '{batch_key}'
                OR OBSERVATION_DATE IS NULL
                OR OBSERVATION_DATE < '{start}'::DATE
                OR OBSERVATION_DATE >= '{end}'::DATE
            ), 0) AS INVALID_BATCH_ROWS,
            TO_CHAR(
                CONVERT_TIMEZONE(
                    'UTC',
                    MAX(TRY_TO_TIMESTAMP_TZ({column}))
                ),
                'YYYY-MM-DD"T"HH24:MI:SS.FF6TZH:TZM'
            ) AS LATEST_OBSERVATION
        FROM ENERGYGRID.M12_CORE.{dataset.upper()}
        WHERE SOURCE_RUN_ID = '{run_id}'
        """  # noqa: S608
        )

    core_query = "\nUNION ALL\n".join(queries)

    table_names = ", ".join(f"'{name.upper()}'" for name in DATASETS)

    # SQL fragments use controlled identifiers and normalized values.
    return f"""
USE SECONDARY ROLES NONE;

ALTER SESSION SET TIMEZONE = 'UTC';

WITH core_metrics AS (
    {core_query}
),
core_objects AS (
    SELECT OBJECT_CONSTRUCT_KEEP_NULL(*) AS ITEM
    FROM core_metrics
),
run_objects AS (
    SELECT OBJECT_CONSTRUCT_KEEP_NULL(*) AS ITEM
    FROM ENERGYGRID.M12_AUDIT.TRANSFER_RUNS
    WHERE TRANSFER_RUN_ID = '{run_id}'
),
audit_objects AS (
    SELECT OBJECT_CONSTRUCT_KEEP_NULL(*) AS ITEM
    FROM ENERGYGRID.M12_AUDIT.TRANSFER_DATASET_RECONCILIATION
    WHERE TRANSFER_RUN_ID = '{run_id}'
),
column_objects AS (
    SELECT OBJECT_CONSTRUCT_KEEP_NULL(
        'TABLE_NAME', TABLE_NAME,
        'COLUMN_NAME', COLUMN_NAME,
        'ORDINAL_POSITION', ORDINAL_POSITION,
        'DATA_TYPE', DATA_TYPE,
        'CHARACTER_MAXIMUM_LENGTH', CHARACTER_MAXIMUM_LENGTH,
        'NUMERIC_PRECISION', NUMERIC_PRECISION,
        'NUMERIC_SCALE', NUMERIC_SCALE,
        'DATETIME_PRECISION', DATETIME_PRECISION,
        'IS_NULLABLE', IS_NULLABLE
    ) AS ITEM
    FROM ENERGYGRID.INFORMATION_SCHEMA.COLUMNS
    WHERE TABLE_SCHEMA = 'M12_CORE'
      AND TABLE_NAME IN ({table_names})
)
SELECT TO_JSON(OBJECT_CONSTRUCT_KEEP_NULL(
    'RUN_ID', '{run_id}',
    'WINDOW_START', '{start}',
    'WINDOW_END', '{end}',
    'BATCH_KEY', '{batch_key}',
    'COLLECTED_AT', TO_CHAR(
        CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP()),
        'YYYY-MM-DD"T"HH24:MI:SS.FF6TZH:TZM'
    ),
    'CORE', (SELECT ARRAY_AGG(ITEM) FROM core_objects),
    'RUN_AUDIT', (SELECT ARRAY_AGG(ITEM) FROM run_objects),
    'DATASET_AUDIT', (SELECT ARRAY_AGG(ITEM) FROM audit_objects),
    'SCHEMA', (SELECT ARRAY_AGG(ITEM) FROM column_objects)
)) AS MONITORING_PAYLOAD;
"""  # noqa: S608


def extract_payload(output):

    decoder = json.JSONDecoder()

    found = []

    def inspect(value):

        if isinstance(value, list):
            for item in value:
                inspect(item)

        elif isinstance(value, dict):
            if "MONITORING_PAYLOAD" in value:
                payload = value["MONITORING_PAYLOAD"]

                if isinstance(payload, str):
                    payload = json.loads(payload)

                if not isinstance(payload, dict):
                    raise ValueError("Invalid monitoring payload.")

                found.append(payload)

            else:
                for item in value.values():
                    inspect(item)

    end = 0

    for match in re.finditer(
        r"(?m)^[ \t]*(?=[{\[])",
        output,
    ):
        position = match.end()

        if position < end:
            continue

        try:
            value, end = decoder.raw_decode(output, position)
        except json.JSONDecodeError:
            continue

        inspect(value)

    if len(found) != 1:
        raise RuntimeError("Expected exactly one Snowflake monitoring payload.")

    return found[0]


def collect_snapshot(
    connection,
    run_id,
    window_start,
    window_end,
):

    query = monitoring_query(run_id, window_start, window_end)

    process = subprocess.run(
        [
            "snow",
            "sql",
            "--connection",
            connection,
            "--role",
            "ENERGYGRID_ENGINEER",
            "--warehouse",
            "ENERGYGRID_WH",
            "--format",
            "JSON",
            "--query",
            query,
        ],
        capture_output=True,
        text=True,
        timeout=180,
        check=False,
    )

    if process.returncode != 0:
        raise RuntimeError(f"Snowflake CLI failed with exit code {process.returncode}.")

    return extract_payload(process.stdout)
