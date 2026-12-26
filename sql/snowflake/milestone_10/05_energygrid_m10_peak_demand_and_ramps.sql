-- ============================================================
-- EnergyGrid Intelligence Platform
-- Milestone 10: Peak Demand and Ramp Detection
-- ============================================================

USE ROLE ENERGYGRID_DBT;

USE SECONDARY ROLES NONE;

USE WAREHOUSE ENERGYGRID_WH;

USE DATABASE ENERGYGRID;

USE SCHEMA DBT_DEV_CORE;

ALTER SESSION SET TIMEZONE = 'UTC';


-- ============================================================
-- 10.6.1 Hourly Ramp and Daily Peak Feature Extraction
-- ============================================================

WITH HOURLY_DEMAND AS (

    SELECT
        BALANCING_AUTHORITY_KEY,
        HOUR_KEY,
        HOUR_ENDING_UTC,

        TO_DATE(
            DATEADD(HOUR, -1, HOUR_ENDING_UTC)
        ) AS OPERATING_DATE_UTC,

        DEMAND_MW

    FROM ENERGYGRID.DBT_DEV_CORE.FCT_HOURLY_ANALYTICS

),

TEMPORAL_FEATURES AS (

    SELECT
        *,

        LAG(HOUR_ENDING_UTC) OVER (

            PARTITION BY BALANCING_AUTHORITY_KEY

            ORDER BY HOUR_ENDING_UTC

        ) AS PREVIOUS_HOUR_UTC,

        LAG(DEMAND_MW) OVER (

            PARTITION BY BALANCING_AUTHORITY_KEY

            ORDER BY HOUR_ENDING_UTC

        ) AS PREVIOUS_DEMAND_MW,

        COUNT(*) OVER (

            PARTITION BY
                BALANCING_AUTHORITY_KEY,
                OPERATING_DATE_UTC

        ) AS DAILY_OBSERVED_HOURS,

        COUNT(IFF(
            DEMAND_MW > 0,
            DEMAND_MW,
            NULL
        )) OVER (

            PARTITION BY
                BALANCING_AUTHORITY_KEY,
                OPERATING_DATE_UTC

        ) AS DAILY_POSITIVE_HOURS,

        MAX(IFF(
            DEMAND_MW > 0,
            DEMAND_MW,
            NULL
        )) OVER (

            PARTITION BY
                BALANCING_AUTHORITY_KEY,
                OPERATING_DATE_UTC

        ) AS DAILY_PEAK_POSITIVE_DEMAND_MW,

        ROW_NUMBER() OVER (

            PARTITION BY
                BALANCING_AUTHORITY_KEY,
                OPERATING_DATE_UTC

            ORDER BY
                DEMAND_MW DESC NULLS LAST,
                HOUR_ENDING_UTC

        ) AS DAILY_DEMAND_RANK

    FROM HOURLY_DEMAND

),

RAMP_ELIGIBILITY AS (

    SELECT
        *,

        IFF(
            HOUR_ENDING_UTC =
                DATEADD(HOUR, 1, PREVIOUS_HOUR_UTC)
            AND DEMAND_MW IS NOT NULL
            AND PREVIOUS_DEMAND_MW IS NOT NULL,
            TRUE,
            FALSE
        ) AS IS_NUMERIC_CHANGE_CANDIDATE,

        IFF(
            HOUR_ENDING_UTC =
                DATEADD(HOUR, 1, PREVIOUS_HOUR_UTC)
            AND DEMAND_MW > 0
            AND PREVIOUS_DEMAND_MW > 0,
            TRUE,
            FALSE
        ) AS IS_RAMP_CANDIDATE

    FROM TEMPORAL_FEATURES

),

RAMP_METRICS AS (

    SELECT
        *,

        CASE
            WHEN IS_NUMERIC_CHANGE_CANDIDATE
            THEN DEMAND_MW - PREVIOUS_DEMAND_MW
        END AS HOURLY_DEMAND_CHANGE_MW,

        CASE
            WHEN IS_RAMP_CANDIDATE

            THEN ROUND(
                100.0 * (
                    DEMAND_MW - PREVIOUS_DEMAND_MW
                )
                / NULLIF(PREVIOUS_DEMAND_MW, 0),
                4
            )
        END AS HOURLY_DEMAND_CHANGE_PCT

    FROM RAMP_ELIGIBILITY

)

SELECT

    BALANCING_AUTHORITY_KEY,
    HOUR_KEY,
    HOUR_ENDING_UTC,
    OPERATING_DATE_UTC,

    DEMAND_MW,
    PREVIOUS_DEMAND_MW,
    PREVIOUS_HOUR_UTC,

    HOURLY_DEMAND_CHANGE_MW,

    ABS(HOURLY_DEMAND_CHANGE_MW)
        AS ABSOLUTE_DEMAND_CHANGE_MW,

    HOURLY_DEMAND_CHANGE_PCT,

    CASE
        WHEN NOT IS_RAMP_CANDIDATE
            THEN 'NOT_ELIGIBLE'

        WHEN HOURLY_DEMAND_CHANGE_MW > 0
            THEN 'RAMP_UP'

        WHEN HOURLY_DEMAND_CHANGE_MW < 0
            THEN 'RAMP_DOWN'

        ELSE 'NO_CHANGE'

    END AS RAMP_DIRECTION,

    IS_NUMERIC_CHANGE_CANDIDATE,
    IS_RAMP_CANDIDATE,

    DAILY_OBSERVED_HOURS,
    DAILY_POSITIVE_HOURS,
    DAILY_PEAK_POSITIVE_DEMAND_MW,

    IFF(
        DEMAND_MW > 0
        AND DAILY_DEMAND_RANK = 1,
        TRUE,
        FALSE
    ) AS IS_OBSERVED_DAILY_PEAK,

    IFF(
        DAILY_OBSERVED_HOURS = 24
        AND DAILY_POSITIVE_HOURS = 24,
        TRUE,
        FALSE
    ) AS IS_COMPLETE_POSITIVE_DEMAND_DAY

FROM RAMP_METRICS

ORDER BY
    HOUR_ENDING_UTC DESC,
    BALANCING_AUTHORITY_KEY;







    -- ============================================================
-- 10.6.2 Peak and Ramp Feature Reconciliation
-- ============================================================

WITH FEATURES AS (

    SELECT *
    FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))

),

SOURCE_HOURLY AS (

    SELECT
        BALANCING_AUTHORITY_KEY,
        HOUR_KEY,
        HOUR_ENDING_UTC,

        TO_DATE(
            DATEADD(HOUR, -1, HOUR_ENDING_UTC)
        ) AS OPERATING_DATE_UTC,

        DEMAND_MW

    FROM ENERGYGRID.DBT_DEV_CORE.FCT_HOURLY_ANALYTICS

),

DAILY_STATS AS (

    SELECT
        BALANCING_AUTHORITY_KEY,
        OPERATING_DATE_UTC,

        COUNT(*) AS OBSERVED_HOURS,

        COALESCE(COUNT_IF(
            DEMAND_MW > 0
        ), 0) AS POSITIVE_HOURS,

        MAX(IFF(
            DEMAND_MW > 0, DEMAND_MW, NULL
        )) AS PEAK_MW

    FROM SOURCE_HOURLY

    GROUP BY
        BALANCING_AUTHORITY_KEY,
        OPERATING_DATE_UTC

),

DAILY_PEAK_TIMES AS (

    SELECT
        H.BALANCING_AUTHORITY_KEY,
        H.OPERATING_DATE_UTC,

        MIN(H.HOUR_ENDING_UTC) AS PEAK_HOUR_UTC

    FROM SOURCE_HOURLY H

    INNER JOIN DAILY_STATS D

        ON H.BALANCING_AUTHORITY_KEY =
           D.BALANCING_AUTHORITY_KEY

        AND H.OPERATING_DATE_UTC =
            D.OPERATING_DATE_UTC

        AND H.DEMAND_MW = D.PEAK_MW

    GROUP BY
        H.BALANCING_AUTHORITY_KEY,
        H.OPERATING_DATE_UTC

),

EXPECTED_FEATURES AS (

    SELECT
        C.*,

        P.HOUR_ENDING_UTC AS EXPECTED_PREVIOUS_HOUR,

        P.DEMAND_MW AS EXPECTED_PREVIOUS_DEMAND,

        IFF(
            C.DEMAND_MW IS NOT NULL
            AND P.DEMAND_MW IS NOT NULL,
            TRUE,
            FALSE
        ) AS EXPECTED_NUMERIC_CANDIDATE,

        IFF(
            C.DEMAND_MW > 0
            AND P.DEMAND_MW > 0,
            TRUE,
            FALSE
        ) AS EXPECTED_RAMP_CANDIDATE,

        C.DEMAND_MW - P.DEMAND_MW
            AS EXPECTED_CHANGE_MW,

        CASE
            WHEN C.DEMAND_MW > 0
             AND P.DEMAND_MW > 0

            THEN ROUND(
                100.0 * (
                    C.DEMAND_MW - P.DEMAND_MW
                )
                / NULLIF(P.DEMAND_MW, 0),
                4
            )
        END AS EXPECTED_CHANGE_PCT,

        D.OBSERVED_HOURS,
        D.POSITIVE_HOURS,
        D.PEAK_MW,

        IFF(
            C.HOUR_ENDING_UTC = T.PEAK_HOUR_UTC,
            TRUE,
            FALSE
        ) AS EXPECTED_DAILY_PEAK,

        IFF(
            D.OBSERVED_HOURS = 24
            AND D.POSITIVE_HOURS = 24,
            TRUE,
            FALSE
        ) AS EXPECTED_COMPLETE_DAY

    FROM SOURCE_HOURLY C

    LEFT JOIN SOURCE_HOURLY P

        ON C.BALANCING_AUTHORITY_KEY =
           P.BALANCING_AUTHORITY_KEY

        AND P.HOUR_ENDING_UTC =
            DATEADD(HOUR, -1, C.HOUR_ENDING_UTC)

    INNER JOIN DAILY_STATS D

        ON C.BALANCING_AUTHORITY_KEY =
           D.BALANCING_AUTHORITY_KEY

        AND C.OPERATING_DATE_UTC =
            D.OPERATING_DATE_UTC

    LEFT JOIN DAILY_PEAK_TIMES T

        ON C.BALANCING_AUTHORITY_KEY =
           T.BALANCING_AUTHORITY_KEY

        AND C.OPERATING_DATE_UTC =
            T.OPERATING_DATE_UTC

),

VALIDATION AS (

    SELECT
        COUNT(*) AS TOTAL_RECORDS,

        COALESCE(COUNT_IF(
            A.IS_NUMERIC_CHANGE_CANDIDATE
        ), 0) AS NUMERIC_CHANGE_CANDIDATES,

        COALESCE(COUNT_IF(
            A.IS_RAMP_CANDIDATE
        ), 0) AS RAMP_CANDIDATES,

        COALESCE(COUNT_IF(
            A.IS_OBSERVED_DAILY_PEAK
        ), 0) AS SELECTED_DAILY_PEAKS,

        COALESCE(COUNT_IF(

            A.HOUR_KEY IS NULL

            OR E.HOUR_KEY IS NULL

            OR A.HOUR_ENDING_UTC
                IS DISTINCT FROM E.HOUR_ENDING_UTC

            OR A.OPERATING_DATE_UTC
                IS DISTINCT FROM E.OPERATING_DATE_UTC

            OR A.DEMAND_MW
                IS DISTINCT FROM E.DEMAND_MW

        ), 0) AS SOURCE_MISMATCHES,

        COALESCE(COUNT_IF(

            A.PREVIOUS_HOUR_UTC
                IS DISTINCT FROM E.EXPECTED_PREVIOUS_HOUR

            OR A.PREVIOUS_DEMAND_MW
                IS DISTINCT FROM E.EXPECTED_PREVIOUS_DEMAND

            OR A.HOURLY_DEMAND_CHANGE_MW
                IS DISTINCT FROM E.EXPECTED_CHANGE_MW

            OR A.ABSOLUTE_DEMAND_CHANGE_MW
                IS DISTINCT FROM ABS(E.EXPECTED_CHANGE_MW)

            OR A.HOURLY_DEMAND_CHANGE_PCT
                IS DISTINCT FROM E.EXPECTED_CHANGE_PCT

            OR A.IS_NUMERIC_CHANGE_CANDIDATE
                IS DISTINCT FROM
                    E.EXPECTED_NUMERIC_CANDIDATE

            OR A.IS_RAMP_CANDIDATE
                IS DISTINCT FROM
                    E.EXPECTED_RAMP_CANDIDATE

            OR A.RAMP_DIRECTION IS DISTINCT FROM

                CASE
                    WHEN NOT E.EXPECTED_RAMP_CANDIDATE
                        THEN 'NOT_ELIGIBLE'
                    WHEN E.EXPECTED_CHANGE_MW > 0
                        THEN 'RAMP_UP'
                    WHEN E.EXPECTED_CHANGE_MW < 0
                        THEN 'RAMP_DOWN'
                    ELSE 'NO_CHANGE'
                END

        ), 0) AS RAMP_MISMATCHES,

        COALESCE(COUNT_IF(

            A.DAILY_OBSERVED_HOURS
                IS DISTINCT FROM E.OBSERVED_HOURS

            OR A.DAILY_POSITIVE_HOURS
                IS DISTINCT FROM E.POSITIVE_HOURS

            OR A.DAILY_PEAK_POSITIVE_DEMAND_MW
                IS DISTINCT FROM E.PEAK_MW

            OR A.IS_OBSERVED_DAILY_PEAK
                IS DISTINCT FROM E.EXPECTED_DAILY_PEAK

            OR A.IS_COMPLETE_POSITIVE_DEMAND_DAY
                IS DISTINCT FROM E.EXPECTED_COMPLETE_DAY

        ), 0) AS PEAK_MISMATCHES

    FROM FEATURES A

    FULL OUTER JOIN EXPECTED_FEATURES E

        ON A.BALANCING_AUTHORITY_KEY =
           E.BALANCING_AUTHORITY_KEY

        AND A.HOUR_KEY = E.HOUR_KEY

)

SELECT
    IFF(
        TOTAL_RECORDS = 1067976
        AND NUMERIC_CHANGE_CANDIDATES = 928586
        AND RAMP_CANDIDATES <= NUMERIC_CHANGE_CANDIDATES
        AND SELECTED_DAILY_PEAKS = (
            SELECT COUNT(*) FROM DAILY_PEAK_TIMES
        )
        AND SOURCE_MISMATCHES = 0
        AND RAMP_MISMATCHES = 0
        AND PEAK_MISMATCHES = 0,
        'PASSED',
        'FAILED'
    ) AS FINAL_STATUS,

    *

FROM VALIDATION;






-- ============================================================
-- 10.6.3 Significant Demand Ramp Classification
-- Independent execution
-- ============================================================

WITH HOURLY_DEMAND AS (

    SELECT
        BALANCING_AUTHORITY_KEY,
        HOUR_KEY,
        HOUR_ENDING_UTC,
        DEMAND_MW,

        LAG(HOUR_ENDING_UTC) OVER (
            PARTITION BY BALANCING_AUTHORITY_KEY
            ORDER BY HOUR_ENDING_UTC
        ) AS PREVIOUS_HOUR_UTC,

        LAG(DEMAND_MW) OVER (
            PARTITION BY BALANCING_AUTHORITY_KEY
            ORDER BY HOUR_ENDING_UTC
        ) AS PREVIOUS_DEMAND_MW

    FROM ENERGYGRID.DBT_DEV_CORE.FCT_HOURLY_ANALYTICS

),

FEATURES AS (

    SELECT
        *,

        IFF(
            HOUR_ENDING_UTC =
                DATEADD(HOUR, 1, PREVIOUS_HOUR_UTC)
            AND DEMAND_MW > 0
            AND PREVIOUS_DEMAND_MW > 0,
            TRUE,
            FALSE
        ) AS IS_RAMP_CANDIDATE,

        DEMAND_MW - PREVIOUS_DEMAND_MW
            AS DEMAND_CHANGE_MW,

        ABS(DEMAND_MW - PREVIOUS_DEMAND_MW)
            AS ABSOLUTE_CHANGE_MW

    FROM HOURLY_DEMAND

),

THRESHOLDS AS (

    SELECT
        100.0 AS SIGNIFICANT_MW,
        0.20 AS SIGNIFICANT_RATIO,

        500.0 AS EXTREME_MW,
        0.50 AS EXTREME_RATIO

),

CLASSIFIED AS (

    SELECT
        F.*,

        CASE
            WHEN NOT F.IS_RAMP_CANDIDATE
                THEN 'NOT_ELIGIBLE'

            WHEN F.DEMAND_CHANGE_MW > 0
                THEN 'RAMP_UP'

            WHEN F.DEMAND_CHANGE_MW < 0
                THEN 'RAMP_DOWN'

            ELSE 'NO_CHANGE'

        END AS RAMP_DIRECTION,

        CASE
            WHEN F.IS_RAMP_CANDIDATE

            THEN ROUND(
                100.0 * F.DEMAND_CHANGE_MW
                / NULLIF(F.PREVIOUS_DEMAND_MW, 0),
                4
            )

        END AS DEMAND_CHANGE_PCT,

        CASE
            WHEN NOT F.IS_RAMP_CANDIDATE
                THEN 'NOT_ELIGIBLE'

            WHEN F.DEMAND_CHANGE_MW = 0
                THEN 'NO_CHANGE'

            WHEN F.ABSOLUTE_CHANGE_MW >= T.EXTREME_MW

                AND F.ABSOLUTE_CHANGE_MW >=
                    T.EXTREME_RATIO
                    * F.PREVIOUS_DEMAND_MW

                THEN 'EXTREME_RAMP'

            WHEN F.ABSOLUTE_CHANGE_MW >= T.SIGNIFICANT_MW

                AND F.ABSOLUTE_CHANGE_MW >=
                    T.SIGNIFICANT_RATIO
                    * F.PREVIOUS_DEMAND_MW

                THEN 'SIGNIFICANT_RAMP'

            ELSE 'ROUTINE_RAMP'

        END AS RAMP_CLASSIFICATION

    FROM FEATURES F

    CROSS JOIN THRESHOLDS T

),

RAMP_SUMMARY AS (

    SELECT
        RAMP_CLASSIFICATION,
        RAMP_DIRECTION,

        COUNT(*) AS HOURLY_RECORDS,

        COALESCE(COUNT_IF(
            IS_RAMP_CANDIDATE
        ), 0) AS ELIGIBLE_RECORDS,

        COUNT(DISTINCT BALANCING_AUTHORITY_KEY)
            AS BALANCING_AUTHORITIES,

        ROUND(AVG(IFF(
            IS_RAMP_CANDIDATE,
            ABSOLUTE_CHANGE_MW,
            NULL
        )), 3) AS AVG_ABSOLUTE_CHANGE_MW,

        MAX(IFF(
            IS_RAMP_CANDIDATE,
            ABSOLUTE_CHANGE_MW,
            NULL
        )) AS MAX_ABSOLUTE_CHANGE_MW,

        MAX(ABS(DEMAND_CHANGE_PCT))
            AS MAX_ABSOLUTE_CHANGE_PCT

    FROM CLASSIFIED

    GROUP BY
        RAMP_CLASSIFICATION,
        RAMP_DIRECTION

)

SELECT
    IFF(
        SUM(HOURLY_RECORDS) OVER () = 1067976

        AND SUM(ELIGIBLE_RECORDS) OVER () = 927974

        AND SUM(IFF(
            RAMP_CLASSIFICATION = 'NOT_ELIGIBLE',
            HOURLY_RECORDS,
            0
        )) OVER () = 140002,

        'PASSED',
        'FAILED'
    ) AS RECONCILIATION_STATUS,

    RAMP_CLASSIFICATION,
    RAMP_DIRECTION,
    HOURLY_RECORDS,
    ELIGIBLE_RECORDS,
    BALANCING_AUTHORITIES,

    AVG_ABSOLUTE_CHANGE_MW,
    MAX_ABSOLUTE_CHANGE_MW,
    MAX_ABSOLUTE_CHANGE_PCT,

    ROUND(
        100.0 * HOURLY_RECORDS
        / NULLIF(SUM(HOURLY_RECORDS) OVER (), 0),
        4
    ) AS RECORD_PERCENTAGE

FROM RAMP_SUMMARY

ORDER BY

    CASE RAMP_CLASSIFICATION
        WHEN 'EXTREME_RAMP' THEN 1
        WHEN 'SIGNIFICANT_RAMP' THEN 2
        WHEN 'ROUTINE_RAMP' THEN 3
        WHEN 'NO_CHANGE' THEN 4
        ELSE 5
    END,

    RAMP_DIRECTION;
