{{ config(
    materialized='table',
    tags=['milestone_10', 'hourly_anomaly_fact']
) }}

WITH anomaly_signals AS (

    SELECT *

    FROM {{ ref('int_hourly_anomaly_signals') }}

),

signal_flags AS (

    SELECT

        *,

        IFF(STATISTICAL_SEVERITY >= 1, 1, 0)
            AS STATISTICAL_FLAG,

        IFF(RAMP_SEVERITY >= 1, 1, 0)
            AS RAMP_FLAG,

        IFF(FORECAST_SEVERITY >= 1, 1, 0)
            AS FORECAST_FLAG,

        IFF(GRID_BALANCE_SEVERITY >= 1, 1, 0)
            AS GRID_BALANCE_FLAG,

        IFF(STATISTICAL_SEVERITY IS NOT NULL, 1, 0) +
        IFF(RAMP_SEVERITY IS NOT NULL, 1, 0) +
        IFF(FORECAST_SEVERITY IS NOT NULL, 1, 0) +
        IFF(GRID_BALANCE_SEVERITY IS NOT NULL, 1, 0)

            AS ELIGIBLE_SIGNAL_COUNT,

        IFF(STATISTICAL_SEVERITY = 2, 1, 0) +
        IFF(RAMP_SEVERITY = 2, 1, 0) +
        IFF(FORECAST_SEVERITY = 2, 1, 0) +
        IFF(GRID_BALANCE_SEVERITY = 2, 1, 0)

            AS EXTREME_SIGNAL_COUNT,

        GREATEST_IGNORE_NULLS(

            STATISTICAL_SEVERITY,
            RAMP_SEVERITY,
            FORECAST_SEVERITY,
            GRID_BALANCE_SEVERITY

        ) AS MAXIMUM_SIGNAL_SEVERITY

    FROM anomaly_signals

),

unified_scoring AS (

    SELECT

        *,

        STATISTICAL_FLAG +
        RAMP_FLAG +
        FORECAST_FLAG +
        GRID_BALANCE_FLAG

            AS FLAGGED_SIGNAL_COUNT,

        STATISTICAL_FLAG +
        RAMP_FLAG * 2 +
        FORECAST_FLAG * 4 +
        GRID_BALANCE_FLAG * 8

            AS SIGNAL_BITMASK,

        ROUND(

            ELIGIBLE_SIGNAL_COUNT * 100.0 / 4,

            2

        ) AS SIGNAL_COVERAGE_PCT,

        ARRAY_TO_STRING(

            ARRAY_CONSTRUCT_COMPACT(

                IFF(
                    STATISTICAL_FLAG = 1,
                    'STATISTICAL',
                    NULL
                ),

                IFF(
                    RAMP_FLAG = 1,
                    'RAMP',
                    NULL
                ),

                IFF(
                    FORECAST_FLAG = 1,
                    'FORECAST',
                    NULL
                ),

                IFF(
                    GRID_BALANCE_FLAG = 1,
                    'GRID_BALANCE',
                    NULL
                )

            ),

            ' + '

        ) AS ACTIVE_SIGNAL_COMBINATION

    FROM signal_flags

),

priority_classification AS (

    SELECT

        *,

        CASE

            WHEN ELIGIBLE_SIGNAL_COUNT = 0

                THEN 'NOT_EVALUATED'

            WHEN MAXIMUM_SIGNAL_SEVERITY = 2

                THEN 'P1_EXTREME'

            WHEN MAXIMUM_SIGNAL_SEVERITY = 1

                THEN 'P2_SIGNIFICANT'

            WHEN ELIGIBLE_SIGNAL_COUNT = 4

                THEN 'P3_NORMAL'

            ELSE 'P4_PARTIAL_COVERAGE'

        END AS ANOMALY_PRIORITY,

        CASE

            WHEN ELIGIBLE_SIGNAL_COUNT = 0

                THEN 'NOT_EVALUATED'

            WHEN ELIGIBLE_SIGNAL_COUNT = 4

                THEN 'FULL_COVERAGE'

            ELSE 'PARTIAL_COVERAGE'

        END AS SIGNAL_COVERAGE_STATUS,

        CASE

            WHEN FLAGGED_SIGNAL_COUNT = 0

                THEN 'NO_FLAG_DETECTED'

            ELSE ACTIVE_SIGNAL_COMBINATION

        END AS SIGNAL_COMBINATION,

        FLAGGED_SIGNAL_COUNT > 0
            AS IS_ANOMALOUS_HOUR,

        EXTREME_SIGNAL_COUNT > 0
            AS IS_EXTREME_ANOMALY,

        FLAGGED_SIGNAL_COUNT >= 2
            AS IS_MULTI_SIGNAL_ANOMALY,

        FLAGGED_SIGNAL_COUNT = 4
            AS IS_ALL_SIGNAL_ANOMALY,

        '1.0.0' AS UNIFIED_RULE_VERSION

    FROM unified_scoring

)

SELECT

    SHA2(

        TO_JSON(

            ARRAY_CONSTRUCT(

                BALANCING_AUTHORITY_KEY,
                HOUR_KEY,
                ANALYTICAL_RULE_VERSION,
                BASELINE_RULE_VERSION,
                SIGNAL_RULE_VERSION,
                UNIFIED_RULE_VERSION

            )

        ),

        256

    ) AS HOURLY_ANOMALY_KEY,

    *

FROM priority_classification
