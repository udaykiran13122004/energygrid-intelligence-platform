"""Version-aware analytical queries for advanced energy intelligence."""

from snowflake.connector import DictCursor

from src.dashboard.snowflake_db import snowflake_connection


def get_advanced_energy(
    transfer_run_id,
    authority_key,
    analytical_version="1.0.0",
    signal_version="1.0.0",
    fuel_version="1.0.0",
    generation_version="1.0.0",
    baseline_version="1.0.0",
    unified_version="1.0.0",
    event_version="1.0.0",
    weather_feature_version="1.0.0",
    association_version="1.0.0",
    weather_model_version="1.0.0",
):
    """Retrieve version-isolated analytical records for one authority."""

    queries = {
        "generation": (
            """
            SELECT
                GRID_MONTH_UTC,
                GENERATION_CATEGORY,
                NET_GENERATION_MWH,
                POSITIVE_GENERATION_MWH,
                NEGATIVE_GENERATION_MWH,
                GENERATION_MIX_PCT
            FROM ENERGYGRID.DBT_DEV_MART.MART_GENERATION_MIX
            WHERE ANALYTICAL_SCOPE = 'BALANCING_AUTHORITY'
                AND TIME_SCOPE = 'MONTHLY'
                AND SOURCE_TRANSFER_RUN_ID = %s
                AND BALANCING_AUTHORITY_KEY = %s
                AND FUEL_CLASSIFICATION_VERSION = %s
                AND GENERATION_MIX_RULE_VERSION = %s
            ORDER BY GRID_MONTH_UTC, GENERATION_CATEGORY
            LIMIT 5000
            """,
            (
                transfer_run_id,
                authority_key,
                fuel_version,
                generation_version,
            ),
        ),
        "forecast": (
            """
            SELECT
                GRID_MONTH_UTC,
                OBSERVED_HOURS,
                ABSOLUTE_ELIGIBLE_HOURS,
                PERCENTAGE_ELIGIBLE_HOURS,
                ABSOLUTE_ERROR_SUM_MW,
                SQUARED_ERROR_SUM_MW2,
                MAE_MW,
                RMSE_MW,
                MAPE_PCT,
                WAPE_PCT,
                MEAN_FORECAST_BIAS_MW,
                FLAGGED_FORECAST_RATE_PCT
            FROM ENERGYGRID.DBT_DEV_MART
                .MART_FORECAST_ERROR_INTELLIGENCE
            WHERE ANALYTICAL_SCOPE = 'BALANCING_AUTHORITY'
                AND PERIOD_SCOPE = 'MONTHLY'
                AND SOURCE_TRANSFER_RUN_ID = %s
                AND BALANCING_AUTHORITY_KEY = %s
                AND ANALYTICAL_RULE_VERSION = %s
                AND SIGNAL_RULE_VERSION = %s
            ORDER BY GRID_MONTH_UTC
            LIMIT 1000
            """,
            (
                transfer_run_id,
                authority_key,
                analytical_version,
                signal_version,
            ),
        ),
        "balance": (
            """
            SELECT
                GRID_MONTH_UTC,
                OBSERVED_HOURS,
                ELIGIBLE_BALANCE_HOURS,
                EXACT_BALANCE_HOURS,
                SUPPLY_ABOVE_DEMAND_HOURS,
                SUPPLY_BELOW_DEMAND_HOURS,
                MEAN_ABSOLUTE_RESIDUAL_MW,
                EXACT_BALANCE_RATE_PCT,
                FLAGGED_BALANCE_RATE_PCT
            FROM ENERGYGRID.DBT_DEV_MART
                .MART_GRID_BALANCE_INTELLIGENCE
            WHERE ANALYTICAL_SCOPE = 'BALANCING_AUTHORITY'
                AND PERIOD_SCOPE = 'MONTHLY'
                AND SOURCE_TRANSFER_RUN_ID = %s
                AND BALANCING_AUTHORITY_KEY = %s
                AND ANALYTICAL_RULE_VERSION = %s
                AND SIGNAL_RULE_VERSION = %s
            ORDER BY GRID_MONTH_UTC
            LIMIT 1000
            """,
            (
                transfer_run_id,
                authority_key,
                analytical_version,
                signal_version,
            ),
        ),
        "weather": (
            """
            SELECT
                WEATHER_STATION_KEY,
                STATION,
                PERIOD_START_UTC,
                PERIOD_END_UTC,
                ELIGIBLE_RECORDS,
                ELIGIBLE_COVERAGE_PCT,
                RAW_CORRELATION,
                WITHIN_HOUR_CORRELATION,
                ASSOCIATION_STATUS
            FROM ENERGYGRID.DBT_DEV_MART
                .MART_WEATHER_DEMAND_ASSOCIATION
            WHERE SOURCE_TRANSFER_RUN_ID = %s
                AND BALANCING_AUTHORITY_KEY = %s
                AND ANALYTICAL_RULE_VERSION = %s
                AND WEATHER_FEATURE_VERSION = %s
                AND ASSOCIATION_VERSION = %s
            ORDER BY STATION, WEATHER_STATION_KEY
            LIMIT 100
            """,
            (
                transfer_run_id,
                authority_key,
                analytical_version,
                weather_feature_version,
                association_version,
            ),
        ),
        "weather_model": (
            """
            SELECT
                WEATHER_STATION_KEY,
                STATION,
                EVALUATED_RECORDS,
                TESTING_PERIOD_START_UTC,
                TESTING_PERIOD_END_UTC,
                BASELINE_MAE_MW,
                WEATHER_MAE_MW,
                BASELINE_RMSE_MW,
                WEATHER_RMSE_MW,
                MAE_IMPROVEMENT_PCT,
                EVALUATION_TYPE
            FROM ENERGYGRID.DBT_DEV_MART
                .MART_WEATHER_MODEL_EVALUATION
            WHERE SOURCE_TRANSFER_RUN_ID = %s
                AND BALANCING_AUTHORITY_KEY = %s
                AND ANALYTICAL_RULE_VERSION = %s
                AND WEATHER_FEATURE_VERSION = %s
                AND WEATHER_MODEL_VERSION = %s
            ORDER BY STATION, WEATHER_STATION_KEY
            LIMIT 100
            """,
            (
                transfer_run_id,
                authority_key,
                analytical_version,
                weather_feature_version,
                weather_model_version,
            ),
        ),
        "anomalies": (
            """
            SELECT
                GRID_MONTH_UTC,
                OBSERVED_HOURS,
                EVALUATED_HOURS,
                ANOMALOUS_HOURS,
                MULTI_SIGNAL_HOURS,
                P1_EXTREME_HOURS,
                P2_SIGNIFICANT_HOURS,
                OBSERVED_ANOMALY_RATE_PCT,
                EVALUATED_ANOMALY_RATE_PCT
            FROM ENERGYGRID.DBT_DEV_MART
                .MART_ANOMALY_INTELLIGENCE
            WHERE ANALYTICAL_SCOPE = 'BALANCING_AUTHORITY'
                AND PERIOD_SCOPE = 'MONTHLY'
                AND SOURCE_TRANSFER_RUN_ID = %s
                AND BALANCING_AUTHORITY_KEY = %s
                AND ANALYTICAL_RULE_VERSION = %s
                AND SIGNAL_RULE_VERSION = %s
                AND BASELINE_RULE_VERSION = %s
                AND UNIFIED_RULE_VERSION = %s
            ORDER BY GRID_MONTH_UTC
            LIMIT 1000
            """,
            (
                transfer_run_id,
                authority_key,
                analytical_version,
                signal_version,
                baseline_version,
                unified_version,
            ),
        ),
        "events": (
            """
            SELECT
                GRID_MONTH_UTC,
                ANOMALY_EVENTS,
                EXTREME_EVENTS,
                SIGNIFICANT_EVENTS,
                MULTI_SIGNAL_EVENTS,
                AVG_EVENT_DURATION_HOURS,
                LONGEST_EVENT_HOURS,
                MONTHLY_ATTRIBUTION_RULE
            FROM ENERGYGRID.DBT_DEV_MART
                .MART_ANOMALY_EVENT_INTELLIGENCE
            WHERE ANALYTICAL_SCOPE = 'BALANCING_AUTHORITY'
                AND PERIOD_SCOPE = 'MONTHLY'
                AND SOURCE_TRANSFER_RUN_ID = %s
                AND BALANCING_AUTHORITY_KEY = %s
                AND ANALYTICAL_RULE_VERSION = %s
                AND SIGNAL_RULE_VERSION = %s
                AND BASELINE_RULE_VERSION = %s
                AND UNIFIED_RULE_VERSION = %s
                AND EVENT_RULE_VERSION = %s
                AND MONTHLY_ATTRIBUTION_RULE = 'EVENT_START_MONTH'
            ORDER BY GRID_MONTH_UTC
            LIMIT 1000
            """,
            (
                transfer_run_id,
                authority_key,
                analytical_version,
                signal_version,
                baseline_version,
                unified_version,
                event_version,
            ),
        ),
    }

    results = {}

    with (
        snowflake_connection() as connection,
        connection.cursor(DictCursor) as cursor,
    ):
        for name, (query, parameters) in queries.items():
            cursor.execute(query, parameters)
            results[name] = cursor.fetchall()

    return results
