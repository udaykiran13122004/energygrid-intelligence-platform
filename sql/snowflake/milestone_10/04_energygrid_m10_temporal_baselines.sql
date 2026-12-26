-- ============================================================
-- EnergyGrid Intelligence Platform
-- Milestone 10: Temporal Baselines and Seasonality
-- ============================================================

USE ROLE ENERGYGRID_DBT;

USE SECONDARY ROLES NONE;

USE WAREHOUSE ENERGYGRID_WH;

USE DATABASE ENERGYGRID;

USE SCHEMA DBT_DEV_CORE;

ALTER SESSION SET TIMEZONE = 'UTC';


-- ============================================================
-- 10.5.1 Historical Seasonal Baseline Construction
-- Previous 12 matching weeks
-- ============================================================

WITH HOURLY_OBSERVATIONS AS (

    SELECT
        BALANCING_AUTHORITY_KEY,
        HOUR_KEY,
        HOUR_ENDING_UTC,
        DEMAND_MW

    FROM ENERGYGRID.DBT_DEV_CORE.FCT_HOURLY_ANALYTICS

),

WEEK_OFFSETS AS (

    SELECT COLUMN1 AS WEEKS_BACK

    FROM VALUES
        (1), (2), (3), (4),
        (5), (6), (7), (8),
        (9), (10), (11), (12)

),

HISTORICAL_BASELINE AS (

    SELECT
        C.BALANCING_AUTHORITY_KEY,
        C.HOUR_KEY,
        C.HOUR_ENDING_UTC,

        C.DEMAND_MW AS CURRENT_DEMAND_MW,

        COUNT(H.DEMAND_MW)
            AS HISTORICAL_SAMPLE_COUNT,

        MIN(H.HOUR_ENDING_UTC)
            AS EARLIEST_BASELINE_HOUR,

        MAX(H.HOUR_ENDING_UTC)
            AS LATEST_BASELINE_HOUR,

        AVG(H.DEMAND_MW)
            AS HISTORICAL_AVG_DEMAND_MW,

        PERCENTILE_CONT(0.25)
            WITHIN GROUP (
                ORDER BY H.DEMAND_MW
            ) AS HISTORICAL_Q1_MW,

        PERCENTILE_CONT(0.50)
            WITHIN GROUP (
                ORDER BY H.DEMAND_MW
            ) AS HISTORICAL_MEDIAN_MW,

        PERCENTILE_CONT(0.75)
            WITHIN GROUP (
                ORDER BY H.DEMAND_MW
            ) AS HISTORICAL_Q3_MW,

        STDDEV_SAMP(H.DEMAND_MW)
            AS HISTORICAL_STDDEV_MW

    FROM HOURLY_OBSERVATIONS C

    CROSS JOIN WEEK_OFFSETS O

    LEFT JOIN HOURLY_OBSERVATIONS H

        ON C.BALANCING_AUTHORITY_KEY =
           H.BALANCING_AUTHORITY_KEY

        AND H.HOUR_ENDING_UTC =
            DATEADD(
                WEEK,
                -O.WEEKS_BACK,
                C.HOUR_ENDING_UTC
            )

        AND H.DEMAND_MW > 0

    GROUP BY
        C.BALANCING_AUTHORITY_KEY,
        C.HOUR_KEY,
        C.HOUR_ENDING_UTC,
        C.DEMAND_MW

),

BASELINE_METRICS AS (

    SELECT
        *,

        HISTORICAL_Q3_MW - HISTORICAL_Q1_MW
            AS HISTORICAL_IQR_MW

    FROM HISTORICAL_BASELINE

)

SELECT

    CASE
        WHEN HISTORICAL_SAMPLE_COUNT < 8
            THEN 'INSUFFICIENT_HISTORY'

        WHEN HISTORICAL_IQR_MW IS NULL
            THEN 'BASELINE_UNAVAILABLE'

        WHEN HISTORICAL_IQR_MW = 0
            THEN 'ZERO_DISPERSION_BASELINE'

        ELSE 'BASELINE_AVAILABLE'

    END AS BASELINE_STATUS,

    BALANCING_AUTHORITY_KEY,
    HOUR_KEY,
    HOUR_ENDING_UTC,
    CURRENT_DEMAND_MW,

    HISTORICAL_SAMPLE_COUNT,

    EARLIEST_BASELINE_HOUR,
    LATEST_BASELINE_HOUR,

    HISTORICAL_AVG_DEMAND_MW,
    HISTORICAL_Q1_MW,
    HISTORICAL_MEDIAN_MW,
    HISTORICAL_Q3_MW,
    HISTORICAL_IQR_MW,
    HISTORICAL_STDDEV_MW,

    IFF(
        CURRENT_DEMAND_MW > 0
        AND HISTORICAL_SAMPLE_COUNT >= 8
        AND HISTORICAL_IQR_MW > 0,
        TRUE,
        FALSE
    ) AS IS_ANOMALY_SCORING_CANDIDATE

FROM BASELINE_METRICS

ORDER BY
    HOUR_ENDING_UTC DESC,
    BALANCING_AUTHORITY_KEY;





    -- ============================================================
-- 10.5.2 Seasonal Baseline Integrity Validation
-- Independent window-function reconciliation
-- ============================================================

WITH BASELINE_RESULTS AS (

    SELECT *
    FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))

),

INDEPENDENT_HISTORY AS (

    SELECT
        BALANCING_AUTHORITY_KEY,
        HOUR_KEY,
        HOUR_ENDING_UTC,
        DEMAND_MW,

        COUNT(IFF(
            DEMAND_MW > 0,
            DEMAND_MW,
            NULL
        )) OVER (

            PARTITION BY
                BALANCING_AUTHORITY_KEY,
                DAYOFWEEKISO(HOUR_ENDING_UTC),
                DATE_PART('HOUR', HOUR_ENDING_UTC)

            ORDER BY HOUR_ENDING_UTC

            ROWS BETWEEN 12 PRECEDING AND 1 PRECEDING

        ) AS EXPECTED_SAMPLE_COUNT,

        MIN(IFF(
            DEMAND_MW > 0,
            HOUR_ENDING_UTC,
            NULL
        )) OVER (

            PARTITION BY
                BALANCING_AUTHORITY_KEY,
                DAYOFWEEKISO(HOUR_ENDING_UTC),
                DATE_PART('HOUR', HOUR_ENDING_UTC)

            ORDER BY HOUR_ENDING_UTC

            ROWS BETWEEN 12 PRECEDING AND 1 PRECEDING

        ) AS EXPECTED_EARLIEST_HOUR,

        MAX(IFF(
            DEMAND_MW > 0,
            HOUR_ENDING_UTC,
            NULL
        )) OVER (

            PARTITION BY
                BALANCING_AUTHORITY_KEY,
                DAYOFWEEKISO(HOUR_ENDING_UTC),
                DATE_PART('HOUR', HOUR_ENDING_UTC)

            ORDER BY HOUR_ENDING_UTC

            ROWS BETWEEN 12 PRECEDING AND 1 PRECEDING

        ) AS EXPECTED_LATEST_HOUR

    FROM ENERGYGRID.DBT_DEV_CORE.FCT_HOURLY_ANALYTICS

),

VALIDATION AS (

    SELECT
        COUNT(*) AS RECONCILED_RECORDS,

        COALESCE(COUNT_IF(
            B.BASELINE_STATUS = 'BASELINE_AVAILABLE'
        ), 0) AS AVAILABLE_BASELINES,

        COALESCE(COUNT_IF(
            B.BASELINE_STATUS = 'INSUFFICIENT_HISTORY'
        ), 0) AS INSUFFICIENT_BASELINES,

        COALESCE(COUNT_IF(
            B.BASELINE_STATUS = 'ZERO_DISPERSION_BASELINE'
        ), 0) AS ZERO_DISPERSION_BASELINES,

        COALESCE(COUNT_IF(
            B.IS_ANOMALY_SCORING_CANDIDATE
        ), 0) AS SCORING_CANDIDATES,

        COALESCE(COUNT_IF(

            B.HOUR_KEY IS NULL

            OR S.HOUR_KEY IS NULL

            OR B.HOUR_ENDING_UTC
                IS DISTINCT FROM S.HOUR_ENDING_UTC

            OR B.CURRENT_DEMAND_MW
                IS DISTINCT FROM S.DEMAND_MW

        ), 0) AS SOURCE_RECORD_MISMATCHES,

        COALESCE(COUNT_IF(

            B.HISTORICAL_SAMPLE_COUNT
                IS DISTINCT FROM S.EXPECTED_SAMPLE_COUNT

            OR B.EARLIEST_BASELINE_HOUR
                IS DISTINCT FROM S.EXPECTED_EARLIEST_HOUR

            OR B.LATEST_BASELINE_HOUR
                IS DISTINCT FROM S.EXPECTED_LATEST_HOUR

            OR B.HISTORICAL_SAMPLE_COUNT
                NOT BETWEEN 0 AND 12

        ), 0) AS HISTORICAL_SAMPLE_MISMATCHES,

        COALESCE(COUNT_IF(

            B.LATEST_BASELINE_HOUR >= B.HOUR_ENDING_UTC

        ), 0) AS FUTURE_LEAKAGE_RECORDS,

        COALESCE(COUNT_IF(

            B.EARLIEST_BASELINE_HOUR <
                DATEADD(WEEK, -12, B.HOUR_ENDING_UTC)

            OR B.LATEST_BASELINE_HOUR >
                DATEADD(WEEK, -1, B.HOUR_ENDING_UTC)

        ), 0) AS INVALID_LOOKBACK_RECORDS,

        COALESCE(COUNT_IF(

            (
                B.HISTORICAL_SAMPLE_COUNT > 0

                AND (
                    B.HISTORICAL_Q1_MW IS NULL
                    OR B.HISTORICAL_MEDIAN_MW IS NULL
                    OR B.HISTORICAL_Q3_MW IS NULL
                    OR B.HISTORICAL_Q1_MW <= 0
                    OR B.HISTORICAL_Q1_MW >
                        B.HISTORICAL_MEDIAN_MW
                    OR B.HISTORICAL_MEDIAN_MW >
                        B.HISTORICAL_Q3_MW
                    OR B.HISTORICAL_IQR_MW < 0

                    OR B.HISTORICAL_IQR_MW
                        IS DISTINCT FROM
                        B.HISTORICAL_Q3_MW
                        - B.HISTORICAL_Q1_MW
                )
            )

            OR (
                B.HISTORICAL_SAMPLE_COUNT = 0

                AND (
                    B.HISTORICAL_Q1_MW IS NOT NULL
                    OR B.HISTORICAL_MEDIAN_MW IS NOT NULL
                    OR B.HISTORICAL_Q3_MW IS NOT NULL
                    OR B.HISTORICAL_IQR_MW IS NOT NULL
                )
            )

        ), 0) AS INVALID_STATISTICAL_RECORDS,

        COALESCE(COUNT_IF(

            B.IS_ANOMALY_SCORING_CANDIDATE
                IS DISTINCT FROM IFF(
                    B.CURRENT_DEMAND_MW > 0
                    AND B.HISTORICAL_SAMPLE_COUNT >= 8
                    AND B.HISTORICAL_IQR_MW > 0,
                    TRUE,
                    FALSE
                )

        ), 0) AS INVALID_SCORING_RECORDS

    FROM BASELINE_RESULTS B

    FULL OUTER JOIN INDEPENDENT_HISTORY S

        ON B.BALANCING_AUTHORITY_KEY =
           S.BALANCING_AUTHORITY_KEY

        AND B.HOUR_KEY = S.HOUR_KEY

)

SELECT
    IFF(
        RECONCILED_RECORDS = 1067976
        AND SOURCE_RECORD_MISMATCHES = 0
        AND HISTORICAL_SAMPLE_MISMATCHES = 0
        AND FUTURE_LEAKAGE_RECORDS = 0
        AND INVALID_LOOKBACK_RECORDS = 0
        AND INVALID_STATISTICAL_RECORDS = 0
        AND INVALID_SCORING_RECORDS = 0,
        'PASSED',
        'FAILED'
    ) AS FINAL_STATUS,

    *

FROM VALIDATION;






-- ============================================================
-- 10.5.3 Seasonal Baseline Coverage Analysis
-- ============================================================

WITH VALIDATED AS (

    SELECT *
    FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))

),

COVERAGE AS (

    SELECT
        *,

        RECONCILED_RECORDS
        - AVAILABLE_BASELINES
        - INSUFFICIENT_BASELINES
        - ZERO_DISPERSION_BASELINES
            AS OTHER_BASELINES

    FROM VALIDATED

)

SELECT
    IFF(
        FINAL_STATUS = 'PASSED'
        AND SOURCE_RECORD_MISMATCHES = 0
        AND RECONCILED_RECORDS = 1067976
        AND OTHER_BASELINES = 0
        AND SCORING_CANDIDATES <= AVAILABLE_BASELINES
        AND SCORING_CANDIDATES <= 928250,
        'PASSED',
        'FAILED'
    ) AS FINAL_STATUS,

    RECONCILED_RECORDS AS TOTAL_RECORDS,

    AVAILABLE_BASELINES AS AVAILABLE,

    INSUFFICIENT_BASELINES AS INSUFFICIENT,

    ZERO_DISPERSION_BASELINES AS ZERO_DISPERSION,

    OTHER_BASELINES AS OTHER,

    SCORING_CANDIDATES AS CANDIDATES,

    RECONCILED_RECORDS - SCORING_CANDIDATES
        AS INELIGIBLE,

    ROUND(
        100.0 * SCORING_CANDIDATES
        / NULLIF(RECONCILED_RECORDS, 0),
        4
    ) AS TOTAL_SCORING_COVERAGE_PCT,

    ROUND(
        100.0 * SCORING_CANDIDATES
        / 928250,
        4
    ) AS POSITIVE_DEMAND_COVERAGE_PCT

FROM COVERAGE;
