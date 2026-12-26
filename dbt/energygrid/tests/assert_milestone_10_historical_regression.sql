{% set benchmark_transfer = '7f1f9758b5f2473ca577c0727bf23eb2' %}

WITH regression AS (

    SELECT
        'HOURLY_SOURCE_RECORDS' AS METRIC,
        1067976 AS EXPECTED_VALUE,
        COUNT(*) AS ACTUAL_VALUE,
        0 AS TOLERANCE

    FROM {{ ref('fct_hourly_anomaly') }}

    WHERE SOURCE_TRANSFER_RUN_ID = '{{ benchmark_transfer }}'

    UNION ALL

    SELECT
        'FUEL_SOURCE_RECORDS',
        5228322,
        COUNT(*),
        0

    FROM {{ ref('int_fuel_generation_classified') }}

    WHERE SOURCE_TRANSFER_RUN_ID = '{{ benchmark_transfer }}'

    UNION ALL

    SELECT
        'WEATHER_FEATURE_RECORDS',
        1488,
        COUNT(*),
        0

    FROM {{ ref('int_weather_demand_features') }}

    WHERE SOURCE_TRANSFER_RUN_ID = '{{ benchmark_transfer }}'

    UNION ALL

    SELECT
        'HOLDOUT_PREDICTIONS',
        480,
        COUNT(*),
        0

    FROM {{ ref('int_weather_demand_holdout_predictions') }}

    WHERE SOURCE_TRANSFER_RUN_ID = '{{ benchmark_transfer }}'

    UNION ALL

    SELECT
        'DAILY_RECORDS',
        44561,
        COUNT(*),
        0

    FROM {{ ref('mart_daily_demand_intelligence') }}

    WHERE SOURCE_TRANSFER_RUN_ID = '{{ benchmark_transfer }}'

    UNION ALL

    SELECT
        'COMPLETE_DAYS',
        38433,
        COUNT(*),
        0

    FROM {{ ref('mart_daily_demand_intelligence') }}

    WHERE SOURCE_TRANSFER_RUN_ID = '{{ benchmark_transfer }}'

        AND IS_COMPLETE_DEMAND_DAY

    UNION ALL

    SELECT
        'MONTHLY_RECORDS',
        1523,
        COUNT(*),
        0

    FROM {{ ref('mart_monthly_demand_intelligence') }}

    WHERE SOURCE_TRANSFER_RUN_ID = '{{ benchmark_transfer }}'

    UNION ALL

    SELECT
        'ELIGIBLE_MONTHS',
        1209,
        COUNT(*),
        0

    FROM {{ ref('mart_monthly_demand_intelligence') }}

    WHERE SOURCE_TRANSFER_RUN_ID = '{{ benchmark_transfer }}'

        AND IS_MONTHLY_ANALYSIS_ELIGIBLE

    UNION ALL

    SELECT
        'ANOMALOUS_HOURS',
        163011,
        COUNT(*),
        0

    FROM {{ ref('fct_hourly_anomaly') }}

    WHERE SOURCE_TRANSFER_RUN_ID = '{{ benchmark_transfer }}'

        AND IS_ANOMALOUS_HOUR

    UNION ALL

    SELECT
        'MULTI_SIGNAL_HOURS',
        9410,
        COUNT(*),
        0

    FROM {{ ref('fct_hourly_anomaly') }}

    WHERE SOURCE_TRANSFER_RUN_ID = '{{ benchmark_transfer }}'

        AND IS_MULTI_SIGNAL_ANOMALY

    UNION ALL

    SELECT
        'ANOMALY_EVENTS',
        25258,
        COUNT(*),
        0

    FROM {{ ref('fct_anomaly_event') }}

    WHERE SOURCE_TRANSFER_RUN_ID = '{{ benchmark_transfer }}'

    UNION ALL

    SELECT
        'EXTREME_EVENTS',
        5858,
        COUNT(*),
        0

    FROM {{ ref('fct_anomaly_event') }}

    WHERE SOURCE_TRANSFER_RUN_ID = '{{ benchmark_transfer }}'

        AND EVENT_PRIORITY = 'P1_EXTREME_EVENT'

    UNION ALL

    SELECT
        'FORECAST_MAE',
        389.126,
        MAX(MAE_MW),
        0.001

    FROM {{ ref('mart_forecast_error_intelligence') }}

    WHERE SOURCE_TRANSFER_RUN_ID = '{{ benchmark_transfer }}'

        AND ANALYTICAL_SCOPE = 'ALL_AUTHORITIES'

        AND PERIOD_SCOPE = 'ALL_TIME'

    UNION ALL

    SELECT
        'FORECAST_RMSE',
        10438.439,
        MAX(RMSE_MW),
        0.001

    FROM {{ ref('mart_forecast_error_intelligence') }}

    WHERE SOURCE_TRANSFER_RUN_ID = '{{ benchmark_transfer }}'

        AND ANALYTICAL_SCOPE = 'ALL_AUTHORITIES'

        AND PERIOD_SCOPE = 'ALL_TIME'

    UNION ALL

    SELECT
        'ERCO_WEATHER_MODEL_MAE',
        2496.899,
        MAX(WEATHER_MAE_MW),
        0.001

    FROM {{ ref('mart_weather_model_evaluation') }}

    WHERE SOURCE_TRANSFER_RUN_ID = '{{ benchmark_transfer }}'

        AND BALANCING_AUTHORITY = 'ERCO'

    UNION ALL

    SELECT
        'CISO_WEATHER_MODEL_MAE',
        3566.267,
        MAX(WEATHER_MAE_MW),
        0.001

    FROM {{ ref('mart_weather_model_evaluation') }}

    WHERE SOURCE_TRANSFER_RUN_ID = '{{ benchmark_transfer }}'

        AND BALANCING_AUTHORITY = 'CISO'

)

SELECT *

FROM regression

WHERE '{{ get_transfer_run_id() }}' = '{{ benchmark_transfer }}'

    AND (
        ACTUAL_VALUE IS NULL

        OR ABS(ACTUAL_VALUE - EXPECTED_VALUE) > TOLERANCE
    )
