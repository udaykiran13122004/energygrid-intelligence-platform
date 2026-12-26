{{ config(
    tags=['milestone_10', 'hourly_anomaly_fact']
) }}

WITH source_signals AS (

    SELECT

        BALANCING_AUTHORITY_KEY,
        HOUR_KEY,

        SOURCE_TRANSFER_RUN_ID,

        STATISTICAL_SEVERITY,
        RAMP_SEVERITY,
        FORECAST_SEVERITY,
        GRID_BALANCE_SEVERITY

    FROM {{ ref('int_hourly_anomaly_signals') }}

),

vertical_signals AS (

    SELECT

        BALANCING_AUTHORITY_KEY,
        HOUR_KEY,
        SOURCE_TRANSFER_RUN_ID,

        SIGNAL_TYPE,
        SIGNAL_SEVERITY

    FROM source_signals

    UNPIVOT INCLUDE NULLS (

        SIGNAL_SEVERITY FOR SIGNAL_TYPE IN (

            STATISTICAL_SEVERITY,
            RAMP_SEVERITY,
            FORECAST_SEVERITY,
            GRID_BALANCE_SEVERITY

        )

    )

),

independent_aggregation AS (

    SELECT

        BALANCING_AUTHORITY_KEY,
        HOUR_KEY,

        COUNT(*) AS EXPECTED_SIGNAL_ROWS,

        MIN(SOURCE_TRANSFER_RUN_ID)
            AS EXPECTED_TRANSFER_ID,

        COUNT(SIGNAL_SEVERITY)
            AS EXPECTED_ELIGIBLE_SIGNALS,

        SUM(
            IFF(SIGNAL_SEVERITY >= 1, 1, 0)
        ) AS EXPECTED_FLAGGED_SIGNALS,

        SUM(
            IFF(SIGNAL_SEVERITY = 2, 1, 0)
        ) AS EXPECTED_EXTREME_SIGNALS,

        MAX(SIGNAL_SEVERITY)
            AS EXPECTED_MAXIMUM_SEVERITY,

        SUM(

            CASE

                WHEN SIGNAL_SEVERITY >= 1

                    THEN CASE SIGNAL_TYPE

                        WHEN 'STATISTICAL_SEVERITY'
                            THEN 1

                        WHEN 'RAMP_SEVERITY'
                            THEN 2

                        WHEN 'FORECAST_SEVERITY'
                            THEN 4

                        WHEN 'GRID_BALANCE_SEVERITY'
                            THEN 8

                    END

                ELSE 0

            END

        ) AS EXPECTED_SIGNAL_BITMASK

    FROM vertical_signals

    GROUP BY

        BALANCING_AUTHORITY_KEY,
        HOUR_KEY

),

actual_fact AS (

    SELECT

        *,

        COUNT(*) OVER (

            PARTITION BY
                BALANCING_AUTHORITY_KEY,
                HOUR_KEY

        ) AS FACT_KEY_RECORDS

    FROM {{ ref('fct_hourly_anomaly') }}

)

SELECT

    COALESCE(
        a.BALANCING_AUTHORITY_KEY,
        e.BALANCING_AUTHORITY_KEY
    ) AS BALANCING_AUTHORITY_KEY,

    COALESCE(
        a.HOUR_KEY,
        e.HOUR_KEY
    ) AS HOUR_KEY,

    a.FLAGGED_SIGNAL_COUNT,
    e.EXPECTED_FLAGGED_SIGNALS,

    a.EXTREME_SIGNAL_COUNT,
    e.EXPECTED_EXTREME_SIGNALS,

    a.SIGNAL_BITMASK,
    e.EXPECTED_SIGNAL_BITMASK,

    a.ANOMALY_PRIORITY

FROM independent_aggregation e

FULL OUTER JOIN actual_fact a

    ON e.BALANCING_AUTHORITY_KEY =
        a.BALANCING_AUTHORITY_KEY

    AND e.HOUR_KEY = a.HOUR_KEY

WHERE

    e.HOUR_KEY IS NULL

    OR a.HOUR_KEY IS NULL

    OR a.FACT_KEY_RECORDS <> 1

    OR e.EXPECTED_SIGNAL_ROWS <> 4

    OR a.SOURCE_TRANSFER_RUN_ID IS DISTINCT FROM
        e.EXPECTED_TRANSFER_ID

    OR a.ELIGIBLE_SIGNAL_COUNT IS DISTINCT FROM
        e.EXPECTED_ELIGIBLE_SIGNALS

    OR a.FLAGGED_SIGNAL_COUNT IS DISTINCT FROM
        e.EXPECTED_FLAGGED_SIGNALS

    OR a.EXTREME_SIGNAL_COUNT IS DISTINCT FROM
        e.EXPECTED_EXTREME_SIGNALS

    OR a.MAXIMUM_SIGNAL_SEVERITY IS DISTINCT FROM
        e.EXPECTED_MAXIMUM_SEVERITY

    OR a.SIGNAL_BITMASK IS DISTINCT FROM
        e.EXPECTED_SIGNAL_BITMASK

    OR a.SIGNAL_COVERAGE_PCT IS DISTINCT FROM

        ROUND(
            e.EXPECTED_ELIGIBLE_SIGNALS * 100.0 / 4,
            2
        )

    OR a.IS_ANOMALOUS_HOUR IS DISTINCT FROM
        (e.EXPECTED_FLAGGED_SIGNALS > 0)

    OR a.IS_EXTREME_ANOMALY IS DISTINCT FROM
        (e.EXPECTED_EXTREME_SIGNALS > 0)

    OR a.IS_MULTI_SIGNAL_ANOMALY IS DISTINCT FROM
        (e.EXPECTED_FLAGGED_SIGNALS >= 2)

    OR a.IS_ALL_SIGNAL_ANOMALY IS DISTINCT FROM
        (e.EXPECTED_FLAGGED_SIGNALS = 4)

    OR a.ANOMALY_PRIORITY IS DISTINCT FROM

        CASE

            WHEN e.EXPECTED_ELIGIBLE_SIGNALS = 0

                THEN 'NOT_EVALUATED'

            WHEN e.EXPECTED_EXTREME_SIGNALS > 0

                THEN 'P1_EXTREME'

            WHEN e.EXPECTED_FLAGGED_SIGNALS > 0

                THEN 'P2_SIGNIFICANT'

            WHEN e.EXPECTED_ELIGIBLE_SIGNALS = 4

                THEN 'P3_NORMAL'

            ELSE 'P4_PARTIAL_COVERAGE'

        END
