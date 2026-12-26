{{ config(
    tags=['milestone_10', 'temporal_baseline']
) }}

WITH independent_history AS (

    SELECT

        BALANCING_AUTHORITY_KEY,
        HOUR_KEY,
        HOUR_ENDING_UTC,
        DEMAND_MW,

        COUNT(

            CASE
                WHEN DEMAND_MW > 0
                    THEN DEMAND_MW
            END

        ) OVER (

            PARTITION BY

                BALANCING_AUTHORITY_KEY,

                DAYOFWEEKISO(HOUR_ENDING_UTC),

                DATE_PART(
                    HOUR,
                    HOUR_ENDING_UTC
                )

            ORDER BY

                DATEDIFF(
                    HOUR,
                    '1970-01-01'::TIMESTAMP_NTZ,
                    HOUR_ENDING_UTC
                )

            RANGE BETWEEN 2016 PRECEDING
                AND 168 PRECEDING

        ) AS EXPECTED_HISTORY_OBSERVATIONS

    FROM {{ ref('fct_hourly_analytics') }}

),

actual_baselines AS (

    SELECT

        *,

        COUNT(*) OVER (

            PARTITION BY
                BALANCING_AUTHORITY_KEY,
                HOUR_KEY

        ) AS BASELINE_KEY_RECORDS

    FROM {{ ref('int_demand_temporal_baseline') }}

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

    a.HISTORY_OBSERVATIONS,
    e.EXPECTED_HISTORY_OBSERVATIONS,

    a.EARLIEST_HISTORY_HOUR_UTC,
    a.LATEST_HISTORY_HOUR_UTC,

    a.BASELINE_STATUS,
    a.BASELINE_IQR_MW

FROM independent_history e

FULL OUTER JOIN actual_baselines a

    ON e.BALANCING_AUTHORITY_KEY =
        a.BALANCING_AUTHORITY_KEY

    AND e.HOUR_KEY = a.HOUR_KEY

WHERE

    a.HOUR_KEY IS NULL

    OR e.HOUR_KEY IS NULL

    OR a.BASELINE_KEY_RECORDS <> 1

    OR a.HISTORY_OBSERVATIONS IS DISTINCT FROM
        e.EXPECTED_HISTORY_OBSERVATIONS

    OR a.HISTORY_OBSERVATIONS NOT BETWEEN 0 AND 12

    OR a.HOUR_ENDING_UTC IS DISTINCT FROM
        e.HOUR_ENDING_UTC

    OR a.DEMAND_MW IS DISTINCT FROM
        e.DEMAND_MW

    OR (

        a.HISTORY_OBSERVATIONS = 0

        AND (

            a.EARLIEST_HISTORY_HOUR_UTC IS NOT NULL

            OR a.LATEST_HISTORY_HOUR_UTC IS NOT NULL

            OR a.BASELINE_Q1_MW IS NOT NULL

            OR a.BASELINE_MEDIAN_MW IS NOT NULL

            OR a.BASELINE_Q3_MW IS NOT NULL

        )

    )

    OR (

        a.HISTORY_OBSERVATIONS > 0

        AND (

            a.EARLIEST_HISTORY_HOUR_UTC IS NULL

            OR a.LATEST_HISTORY_HOUR_UTC IS NULL

            OR a.EARLIEST_HISTORY_HOUR_UTC >
                a.LATEST_HISTORY_HOUR_UTC

            OR a.LATEST_HISTORY_HOUR_UTC >
                DATEADD(WEEK, -1, a.HOUR_ENDING_UTC)

            OR a.EARLIEST_HISTORY_HOUR_UTC <
                DATEADD(WEEK, -12, a.HOUR_ENDING_UTC)

            OR MOD(

                DATEDIFF(
                    HOUR,
                    a.EARLIEST_HISTORY_HOUR_UTC,
                    a.HOUR_ENDING_UTC
                ),

                168

            ) <> 0

            OR MOD(

                DATEDIFF(
                    HOUR,
                    a.LATEST_HISTORY_HOUR_UTC,
                    a.HOUR_ENDING_UTC
                ),

                168

            ) <> 0

            OR a.BASELINE_Q1_MW IS NULL

            OR a.BASELINE_MEDIAN_MW IS NULL

            OR a.BASELINE_Q3_MW IS NULL

            OR a.BASELINE_Q1_MW >
                a.BASELINE_MEDIAN_MW

            OR a.BASELINE_MEDIAN_MW >
                a.BASELINE_Q3_MW

            OR a.BASELINE_IQR_MW IS DISTINCT FROM
                a.BASELINE_Q3_MW - a.BASELINE_Q1_MW

        )

    )

    OR a.IS_BASELINE_AVAILABLE IS DISTINCT FROM
        COALESCE(

            a.HISTORY_OBSERVATIONS >= 8

            AND a.BASELINE_IQR_MW > 0,

            FALSE

        )

    OR a.IS_STATISTICAL_ANOMALY_ELIGIBLE
        IS DISTINCT FROM

        COALESCE(

            e.DEMAND_MW > 0

            AND a.IS_BASELINE_AVAILABLE,

            FALSE

        )
