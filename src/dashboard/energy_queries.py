"""Read-only Snowflake queries for energy intelligence."""

from datetime import date

from snowflake.connector import DictCursor

from src.dashboard.snowflake_db import snowflake_connection


def get_energy_inventory():
    """Retrieve available analytical dataset versions."""

    with (
        snowflake_connection() as connection,
        connection.cursor(DictCursor) as cursor,
    ):
        cursor.execute("""
            SELECT
                SOURCE_TRANSFER_RUN_ID,
                ANALYTICAL_RULE_VERSION,
                DEMAND_MART_VERSION,
                COUNT(DISTINCT BALANCING_AUTHORITY_KEY)
                    AS AUTHORITIES,
                MIN(GRID_DATE_UTC) AS START_DATE,
                MAX(GRID_DATE_UTC) AS END_DATE,
                COUNT(*) AS RECORDS
            FROM ENERGYGRID.DBT_DEV_MART
                .MART_DAILY_DEMAND_INTELLIGENCE
            GROUP BY 1, 2, 3
            ORDER BY 1, 2, 3
            LIMIT 100
        """)

        return cursor.fetchall()


def get_energy_authorities(
    transfer_run_id,
    analytical_version,
    demand_version,
):
    """Retrieve authorities for a selected dataset."""

    with (
        snowflake_connection() as connection,
        connection.cursor(DictCursor) as cursor,
    ):
        cursor.execute(
            """
            SELECT DISTINCT
                BALANCING_AUTHORITY_KEY,
                BALANCING_AUTHORITY,
                SOURCE_REGION
            FROM ENERGYGRID.DBT_DEV_MART
                .MART_DAILY_DEMAND_INTELLIGENCE
            WHERE SOURCE_TRANSFER_RUN_ID = %s
                AND ANALYTICAL_RULE_VERSION = %s
                AND DEMAND_MART_VERSION = %s
            ORDER BY
                BALANCING_AUTHORITY,
                BALANCING_AUTHORITY_KEY,
                SOURCE_REGION
            LIMIT 200
            """,
            (
                transfer_run_id,
                analytical_version,
                demand_version,
            ),
        )

        return cursor.fetchall()


def validate_date_range(start_date, end_date):
    """Reject invalid or excessive analytical date ranges."""

    if type(start_date) is not date:
        raise ValueError("Invalid start date")

    if type(end_date) is not date:
        raise ValueError("Invalid end date")

    if start_date > end_date:
        raise ValueError("Start date exceeds end date")

    if (end_date - start_date).days > 1095:
        raise ValueError("Date range exceeds supported limit")


def get_daily_demand(
    transfer_run_id,
    analytical_version,
    demand_version,
    authority_key,
    start_date,
    end_date,
):
    """Retrieve bounded daily demand intelligence."""

    validate_date_range(start_date, end_date)

    with (
        snowflake_connection() as connection,
        connection.cursor(DictCursor) as cursor,
    ):
        cursor.execute(
            """
            SELECT
                BALANCING_AUTHORITY_KEY,
                BALANCING_AUTHORITY,
                GRID_DATE_UTC,
                OBSERVED_HOURS,
                VALID_DEMAND_HOURS,
                EXPECTED_HOURS,
                OBSERVED_POSITIVE_DEMAND_MWH,
                COMPLETE_DAILY_DEMAND_MWH,
                MEAN_DEMAND_MW,
                PEAK_DEMAND_MW,
                VALID_DEMAND_COVERAGE_PCT,
                IS_COMPLETE_DEMAND_DAY,
                DAILY_COVERAGE_STATUS
            FROM ENERGYGRID.DBT_DEV_MART
                .MART_DAILY_DEMAND_INTELLIGENCE
            WHERE SOURCE_TRANSFER_RUN_ID = %s
                AND ANALYTICAL_RULE_VERSION = %s
                AND DEMAND_MART_VERSION = %s
                AND BALANCING_AUTHORITY_KEY = %s
                AND GRID_DATE_UTC BETWEEN %s AND %s
            ORDER BY GRID_DATE_UTC
            LIMIT 2000
            """,
            (
                transfer_run_id,
                analytical_version,
                demand_version,
                authority_key,
                start_date,
                end_date,
            ),
        )

        return cursor.fetchall()
