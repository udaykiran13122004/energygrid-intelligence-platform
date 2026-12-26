-- ============================================================
-- EnergyGrid Intelligence Platform
-- Milestone 10: Statistical Anomaly Detection
-- ============================================================

USE ROLE ENERGYGRID_DBT;

USE SECONDARY ROLES NONE;

USE WAREHOUSE ENERGYGRID_WH;

USE DATABASE ENERGYGRID;

USE SCHEMA DBT_DEV_CORE;

ALTER SESSION SET TIMEZONE = 'UTC';


-- ============================================================
-- 10.7.1 Seasonal IQR Anomaly Classification
-- ============================================================

WITH HOURLY_DEMAND AS (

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

        MAX(H.HOUR_ENDING_UTC)
            AS LATEST_BASELINE_HOUR,

        PERCENTILE_CONT(0.25)
            WITHIN GROUP (
                ORDER BY H.DEMAND_MW
            ) AS Q1_MW,

        PERCENTILE_CONT(0.50)
            WITHIN GROUP (
                ORDER BY H.DEMAND_MW
            ) AS MEDIAN_MW,

        PERCENTILE_CONT(0.75)
            WITHIN GROUP (
                ORDER BY H.DEMAND_MW
            ) AS Q3_MW

    FROM HOURLY_DEMAND C

    CROSS JOIN WEEK_OFFSETS O

    LEFT JOIN HOURLY_DEMAND H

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

DISPERSION AS (

    SELECT
        *,

        Q3_MW - Q1_MW AS IQR_MW

    FROM HISTORICAL_BASELINE

),

THRESHOLDS AS (

    SELECT
        *,

        Q1_MW - 1.5 * IQR_MW
            AS MODERATE_LOWER_BOUND_MW,

        Q3_MW + 1.5 * IQR_MW
            AS MODERATE_UPPER_BOUND_MW,

        Q1_MW - 3.0 * IQR_MW
            AS EXTREME_LOWER_BOUND_MW,

        Q3_MW + 3.0 * IQR_MW
            AS EXTREME_UPPER_BOUND_MW,

        IFF(
            CURRENT_DEMAND_MW > 0
            AND HISTORICAL_SAMPLE_COUNT >= 8
            AND IQR_MW > 0,
            TRUE,
            FALSE
        ) AS IS_SCORING_CANDIDATE

    FROM DISPERSION

),

CLASSIFIED AS (

    SELECT
        *,

        CASE
            WHEN CURRENT_DEMAND_MW IS NULL
              OR CURRENT_DEMAND_MW <= 0

                THEN 'DEMAND_QUALITY_EXCLUDED'

            WHEN NOT IS_SCORING_CANDIDATE

                THEN 'BASELINE_UNAVAILABLE'

            WHEN CURRENT_DEMAND_MW >
                EXTREME_UPPER_BOUND_MW

                THEN 'EXTREME_HIGH'

            WHEN CURRENT_DEMAND_MW <
                EXTREME_LOWER_BOUND_MW

                THEN 'EXTREME_LOW'

            WHEN CURRENT_DEMAND_MW >
                MODERATE_UPPER_BOUND_MW

                THEN 'MODERATE_HIGH'

            WHEN CURRENT_DEMAND_MW <
                MODERATE_LOWER_BOUND_MW

                THEN 'MODERATE_LOW'

            ELSE 'NORMAL'

        END AS ANOMALY_CLASSIFICATION

    FROM THRESHOLDS

),

RULE_MAPPING AS (

    SELECT
        *,

        CASE
            WHEN ANOMALY_CLASSIFICATION IN (
                'EXTREME_HIGH',
                'EXTREME_LOW'
            ) THEN 'SQ002'

            WHEN ANOMALY_CLASSIFICATION IN (
                'MODERATE_HIGH',
                'MODERATE_LOW'
            ) THEN 'SQ001'

            WHEN ANOMALY_CLASSIFICATION =
                'BASELINE_UNAVAILABLE'

                THEN 'SQ003'

            WHEN ANOMALY_CLASSIFICATION = 'NORMAL'

                THEN 'PASS'

            ELSE 'NOT_APPLICABLE'

        END AS STATISTICAL_RULE_ID

    FROM CLASSIFIED

),

ANOMALY_SUMMARY AS (

    SELECT
        STATISTICAL_RULE_ID,
        ANOMALY_CLASSIFICATION,

        COUNT(*) AS HOURLY_RECORDS,

        COALESCE(COUNT_IF(
            IS_SCORING_CANDIDATE
        ), 0) AS SCORED_RECORDS,

        COUNT(DISTINCT BALANCING_AUTHORITY_KEY)
            AS BALANCING_AUTHORITIES,

        COALESCE(COUNT_IF(
            LATEST_BASELINE_HOUR >= HOUR_ENDING_UTC
        ), 0) AS FUTURE_LEAKAGE_RECORDS

    FROM RULE_MAPPING

    GROUP BY
        STATISTICAL_RULE_ID,
        ANOMALY_CLASSIFICATION

)

SELECT
    IFF(
        SUM(HOURLY_RECORDS) OVER () = 1067976

        AND SUM(SCORED_RECORDS) OVER () = 857018

        AND SUM(FUTURE_LEAKAGE_RECORDS) OVER () = 0,

        'PASSED',
        'FAILED'
    ) AS RECONCILIATION_STATUS,

    STATISTICAL_RULE_ID,
    ANOMALY_CLASSIFICATION,
    HOURLY_RECORDS,
    SCORED_RECORDS,
    BALANCING_AUTHORITIES,
    FUTURE_LEAKAGE_RECORDS,

    ROUND(
        100.0 * HOURLY_RECORDS
        / NULLIF(SUM(HOURLY_RECORDS) OVER (), 0),
        4
    ) AS RECORD_PERCENTAGE

FROM ANOMALY_SUMMARY

ORDER BY HOURLY_RECORDS DESC;






-- ============================================================
-- 10.7.2 Anomaly Severity Validation and Event Extraction
-- Independent execution
-- ============================================================

WITH HOURLY_DEMAND AS (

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

BASELINE AS (

    SELECT
        C.BALANCING_AUTHORITY_KEY,
        C.HOUR_KEY,
        C.HOUR_ENDING_UTC,

        C.DEMAND_MW AS CURRENT_DEMAND_MW,

        COUNT(H.DEMAND_MW) AS SAMPLE_COUNT,

        MAX(H.HOUR_ENDING_UTC) AS LATEST_HISTORY_HOUR,

        PERCENTILE_CONT(0.25)
            WITHIN GROUP (
                ORDER BY H.DEMAND_MW
            ) AS Q1_MW,

        PERCENTILE_CONT(0.50)
            WITHIN GROUP (
                ORDER BY H.DEMAND_MW
            ) AS MEDIAN_MW,

        PERCENTILE_CONT(0.75)
            WITHIN GROUP (
                ORDER BY H.DEMAND_MW
            ) AS Q3_MW

    FROM HOURLY_DEMAND C

    CROSS JOIN WEEK_OFFSETS O

    LEFT JOIN HOURLY_DEMAND H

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

DISTANCE_METRICS AS (

    SELECT
        *,

        Q3_MW - Q1_MW AS IQR_MW,

        GREATEST(
            CURRENT_DEMAND_MW - Q3_MW,
            Q1_MW - CURRENT_DEMAND_MW,
            0
        ) AS OUTSIDE_IQR_DISTANCE_MW,

        CASE
            WHEN CURRENT_DEMAND_MW > Q3_MW
                THEN 'HIGH'
            WHEN CURRENT_DEMAND_MW < Q1_MW
                THEN 'LOW'
            ELSE 'WITHIN_IQR'
        END AS ANOMALY_DIRECTION

    FROM BASELINE

    WHERE CURRENT_DEMAND_MW > 0
      AND SAMPLE_COUNT >= 8
      AND Q3_MW > Q1_MW

),

SCORED AS (

    SELECT
        *,

        OUTSIDE_IQR_DISTANCE_MW
            / NULLIF(IQR_MW, 0)
            AS IQR_SEVERITY_SCORE,

        CURRENT_DEMAND_MW - MEDIAN_MW
            AS BASELINE_DEVIATION_MW,

        ROUND(
            100.0 * (
                CURRENT_DEMAND_MW - MEDIAN_MW
            ) / NULLIF(MEDIAN_MW, 0),
            4
        ) AS BASELINE_DEVIATION_PCT,

        CASE
            WHEN OUTSIDE_IQR_DISTANCE_MW > 3.0 * IQR_MW

                THEN 'EXTREME_' || ANOMALY_DIRECTION

            WHEN OUTSIDE_IQR_DISTANCE_MW > 1.5 * IQR_MW

                THEN 'MODERATE_' || ANOMALY_DIRECTION

            ELSE 'NORMAL'

        END AS ANOMALY_CLASSIFICATION

    FROM DISTANCE_METRICS

),

VALIDATION AS (

    SELECT
        COUNT(*) AS TOTAL_SCORED,

        COALESCE(COUNT_IF(
            ANOMALY_CLASSIFICATION = 'NORMAL'
        ), 0) AS NORMAL_RECORDS,

        COALESCE(COUNT_IF(
            ANOMALY_CLASSIFICATION = 'MODERATE_HIGH'
        ), 0) AS MODERATE_HIGH_RECORDS,

        COALESCE(COUNT_IF(
            ANOMALY_CLASSIFICATION = 'MODERATE_LOW'
        ), 0) AS MODERATE_LOW_RECORDS,

        COALESCE(COUNT_IF(
            ANOMALY_CLASSIFICATION = 'EXTREME_HIGH'
        ), 0) AS EXTREME_HIGH_RECORDS,

        COALESCE(COUNT_IF(
            ANOMALY_CLASSIFICATION = 'EXTREME_LOW'
        ), 0) AS EXTREME_LOW_RECORDS,

        COALESCE(COUNT_IF(
            LATEST_HISTORY_HOUR >= HOUR_ENDING_UTC
        ), 0) AS FUTURE_LEAKAGE_RECORDS

    FROM SCORED

)

SELECT
    IFF(
        V.TOTAL_SCORED = 857018
        AND V.NORMAL_RECORDS = 749129
        AND V.MODERATE_HIGH_RECORDS = 56086
        AND V.MODERATE_LOW_RECORDS = 23585
        AND V.EXTREME_HIGH_RECORDS = 23591
        AND V.EXTREME_LOW_RECORDS = 4627
        AND V.FUTURE_LEAKAGE_RECORDS = 0,
        'PASSED',
        'FAILED'
    ) AS VALIDATION_STATUS,

    S.ANOMALY_CLASSIFICATION,

    ROUND(S.IQR_SEVERITY_SCORE, 4)
        AS SEVERITY_SCORE,

    S.HOUR_ENDING_UTC,
    S.BALANCING_AUTHORITY_KEY,

    S.CURRENT_DEMAND_MW,

    ROUND(S.MEDIAN_MW, 3)
        AS HISTORICAL_MEDIAN_MW,

    ROUND(S.IQR_MW, 3)
        AS HISTORICAL_IQR_MW,

    S.BASELINE_DEVIATION_MW,
    S.BASELINE_DEVIATION_PCT,
    S.SAMPLE_COUNT

FROM SCORED S

CROSS JOIN VALIDATION V

WHERE S.ANOMALY_CLASSIFICATION <> 'NORMAL'

ORDER BY
    S.IQR_SEVERITY_SCORE DESC,
    S.HOUR_ENDING_UTC,
    S.BALANCING_AUTHORITY_KEY

LIMIT 20;
