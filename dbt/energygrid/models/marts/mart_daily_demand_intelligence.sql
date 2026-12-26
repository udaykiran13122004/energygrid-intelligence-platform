{{ config(
    materialized='view',
    tags=['milestone_10', 'demand_analytics']
) }}

WITH source AS (

    SELECT *
    FROM {{ ref('int_hourly_analytical_context') }}

),

peak_context AS (

    SELECT
        *,

        MAX(
            IFF(IS_DEMAND_ELIGIBLE, DEMAND_MW, NULL)
        ) OVER (
            PARTITION BY
                BALANCING_AUTHORITY_KEY,
                GRID_DATE_UTC,
                SOURCE_TRANSFER_RUN_ID,
                ANALYTICAL_RULE_VERSION
        ) AS DAILY_PEAK_MW

    FROM source

),

daily AS (

    SELECT
        BALANCING_AUTHORITY_KEY,
        BALANCING_AUTHORITY,
        SOURCE_REGION,
        GRID_DATE_UTC,
        GRID_MONTH_UTC,
        SOURCE_TRANSFER_RUN_ID,
        ANALYTICAL_RULE_VERSION,

        COUNT(*) AS OBSERVED_HOURS,

        COUNT(DISTINCT HOUR_START_UTC)
            AS DISTINCT_OBSERVED_HOURS,

        SUM(IFF(IS_DEMAND_ELIGIBLE, 1, 0))
            AS VALID_DEMAND_HOURS,

        SUM(IFF(DEMAND_MW IS NULL, 1, 0))
            AS MISSING_DEMAND_HOURS,

        SUM(IFF(DEMAND_MW = 0, 1, 0))
            AS ZERO_DEMAND_HOURS,

        SUM(IFF(DEMAND_MW < 0, 1, 0))
            AS NEGATIVE_DEMAND_HOURS,

        SUM(IFF(IS_DEMAND_ELIGIBLE, DEMAND_MW, NULL))
            AS OBSERVED_POSITIVE_DEMAND_MWH,

        AVG(IFF(IS_DEMAND_ELIGIBLE, DEMAND_MW, NULL))
            AS MEAN_DEMAND_MW,

        MIN(IFF(IS_DEMAND_ELIGIBLE, DEMAND_MW, NULL))
            AS MIN_DEMAND_MW,

        MAX(DAILY_PEAK_MW) AS PEAK_DEMAND_MW,

        MIN(
            IFF(
                IS_DEMAND_ELIGIBLE
                AND DEMAND_MW = DAILY_PEAK_MW,
                HOUR_START_UTC,
                NULL
            )
        ) AS PEAK_HOUR_START_UTC

    FROM peak_context

    GROUP BY ALL

)

SELECT

    SHA2(
        CONCAT_WS(
            '|',
            BALANCING_AUTHORITY_KEY,
            TO_VARCHAR(GRID_DATE_UTC, 'YYYY-MM-DD'),
            SOURCE_TRANSFER_RUN_ID,
            ANALYTICAL_RULE_VERSION
        ),
        256
    ) AS DAILY_DEMAND_KEY,

    *,

    24 AS EXPECTED_HOURS,

    100.0 * VALID_DEMAND_HOURS / 24
        AS VALID_DEMAND_COVERAGE_PCT,

    COALESCE(
        OBSERVED_HOURS = 24
        AND DISTINCT_OBSERVED_HOURS = 24
        AND VALID_DEMAND_HOURS = 24,
        FALSE
    ) AS IS_COMPLETE_DEMAND_DAY,

    CASE

        WHEN OBSERVED_HOURS = 24
            AND DISTINCT_OBSERVED_HOURS = 24
            AND VALID_DEMAND_HOURS = 24

            THEN OBSERVED_POSITIVE_DEMAND_MWH

        ELSE NULL

    END AS COMPLETE_DAILY_DEMAND_MWH,

    CASE

        WHEN DISTINCT_OBSERVED_HOURS <> OBSERVED_HOURS
            THEN 'DUPLICATE_HOURLY_RECORDS'

        WHEN OBSERVED_HOURS <> 24
            THEN 'INCOMPLETE_TEMPORAL_COVERAGE'

        WHEN VALID_DEMAND_HOURS <> 24
            THEN 'INCOMPLETE_VALID_DEMAND'

        ELSE 'COMPLETE_DEMAND_DAY'

    END AS DAILY_COVERAGE_STATUS,

    '1.0.0' AS DEMAND_MART_VERSION

FROM daily
