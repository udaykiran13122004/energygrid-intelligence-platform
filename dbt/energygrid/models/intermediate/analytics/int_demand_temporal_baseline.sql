{{ config(
    materialized='table',
    tags=['milestone_10', 'temporal_baseline']
) }}

WITH current_hours AS (

    SELECT
        BALANCING_AUTHORITY_KEY,
        HOUR_KEY,
        HOUR_ENDING_UTC,
        DEMAND_MW,
        SOURCE_TRANSFER_RUN_ID

    FROM {{ ref('int_hourly_analytical_context') }}

),

historical_hours AS (

    SELECT
        BALANCING_AUTHORITY_KEY,
        HOUR_ENDING_UTC,
        DEMAND_MW

    FROM {{ ref('fct_hourly_analytics') }}

    WHERE DEMAND_MW > 0

),

week_offsets AS (

    SELECT
        ROW_NUMBER() OVER (
            ORDER BY SEQ4()
        ) AS WEEK_OFFSET

    FROM TABLE(GENERATOR(ROWCOUNT => 12))

),

historical_statistics AS (

    SELECT

        c.BALANCING_AUTHORITY_KEY,
        c.HOUR_KEY,
        c.HOUR_ENDING_UTC,
        c.DEMAND_MW,
        c.SOURCE_TRANSFER_RUN_ID,

        COUNT(h.DEMAND_MW)
            AS HISTORY_OBSERVATIONS,

        MIN(h.HOUR_ENDING_UTC)
            AS EARLIEST_HISTORY_HOUR_UTC,

        MAX(h.HOUR_ENDING_UTC)
            AS LATEST_HISTORY_HOUR_UTC,

        AVG(h.DEMAND_MW)
            AS BASELINE_MEAN_MW,

        STDDEV_SAMP(h.DEMAND_MW)
            AS BASELINE_STDDEV_MW,

        MIN(h.DEMAND_MW)
            AS BASELINE_MIN_MW,

        MAX(h.DEMAND_MW)
            AS BASELINE_MAX_MW,

        PERCENTILE_CONT(0.25)
            WITHIN GROUP (
                ORDER BY h.DEMAND_MW
            ) AS BASELINE_Q1_MW,

        PERCENTILE_CONT(0.50)
            WITHIN GROUP (
                ORDER BY h.DEMAND_MW
            ) AS BASELINE_MEDIAN_MW,

        PERCENTILE_CONT(0.75)
            WITHIN GROUP (
                ORDER BY h.DEMAND_MW
            ) AS BASELINE_Q3_MW

    FROM current_hours c

    CROSS JOIN week_offsets w

    LEFT JOIN historical_hours h

        ON c.BALANCING_AUTHORITY_KEY =
            h.BALANCING_AUTHORITY_KEY

        AND h.HOUR_ENDING_UTC =
            DATEADD(
                WEEK,
                -w.WEEK_OFFSET,
                c.HOUR_ENDING_UTC
            )

    GROUP BY

        c.BALANCING_AUTHORITY_KEY,
        c.HOUR_KEY,
        c.HOUR_ENDING_UTC,
        c.DEMAND_MW,
        c.SOURCE_TRANSFER_RUN_ID

),

baseline_features AS (

    SELECT
        *,

        BASELINE_Q3_MW -
            BASELINE_Q1_MW
                AS BASELINE_IQR_MW

    FROM historical_statistics

),

baseline_classification AS (

    SELECT
        *,

        CASE

            WHEN HISTORY_OBSERVATIONS < 8

                THEN 'INSUFFICIENT_HISTORY'

            WHEN BASELINE_IQR_MW IS NULL
                OR BASELINE_IQR_MW <= 0

                THEN 'ZERO_DISPERSION'

            ELSE 'BASELINE_AVAILABLE'

        END AS BASELINE_STATUS

    FROM baseline_features

)

SELECT

    BALANCING_AUTHORITY_KEY,
    HOUR_KEY,
    HOUR_ENDING_UTC,
    DEMAND_MW,

    12 AS BASELINE_LOOKBACK_WEEKS,

    8 AS MINIMUM_HISTORY_OBSERVATIONS,

    HISTORY_OBSERVATIONS,

    EARLIEST_HISTORY_HOUR_UTC,
    LATEST_HISTORY_HOUR_UTC,

    BASELINE_MEAN_MW,
    BASELINE_STDDEV_MW,
    BASELINE_MIN_MW,
    BASELINE_MAX_MW,

    BASELINE_Q1_MW,
    BASELINE_MEDIAN_MW,
    BASELINE_Q3_MW,

    BASELINE_IQR_MW,

    BASELINE_STATUS,

    BASELINE_STATUS = 'BASELINE_AVAILABLE'
        AS IS_BASELINE_AVAILABLE,

    COALESCE(

        DEMAND_MW > 0

        AND BASELINE_STATUS =
            'BASELINE_AVAILABLE',

        FALSE

    ) AS IS_STATISTICAL_ANOMALY_ELIGIBLE,

    SOURCE_TRANSFER_RUN_ID,

    '1.0.0' AS BASELINE_RULE_VERSION

FROM baseline_classification
