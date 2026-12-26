-- ============================================================
-- EnergyGrid Intelligence Platform
-- Milestone 10: Forecast Error Analytics
-- ============================================================

USE ROLE ENERGYGRID_DBT;

USE SECONDARY ROLES NONE;

USE WAREHOUSE ENERGYGRID_WH;

USE DATABASE ENERGYGRID;

USE SCHEMA DBT_DEV_CORE;

ALTER SESSION SET TIMEZONE = 'UTC';


-- ============================================================
-- 10.8.1 Forecast Schema Preflight
-- ============================================================

SELECT
    COLUMN_NAME,
    DATA_TYPE

FROM ENERGYGRID.INFORMATION_SCHEMA.COLUMNS

WHERE TABLE_SCHEMA = 'DBT_DEV_CORE'

    AND TABLE_NAME = 'FCT_HOURLY_ANALYTICS'

    AND (
        COLUMN_NAME LIKE '%FORECAST%'
        OR COLUMN_NAME LIKE '%ERROR%'
        OR COLUMN_NAME = 'DEMAND_MW'
    )

ORDER BY ORDINAL_POSITION;






-- ============================================================
-- 10.8.2 Forecast Accuracy Metric Construction
-- Global and balancing authority grain
-- ============================================================

WITH FORECAST_INPUT AS (

    SELECT
        BALANCING_AUTHORITY_KEY,
        HOUR_KEY,
        HOUR_ENDING_UTC,

        DEMAND_MW,
        DEMAND_FORECAST_MW,

        IFF(
            DEMAND_MW >= 0
            AND DEMAND_FORECAST_MW >= 0,
            TRUE,
            FALSE
        ) AS IS_ABSOLUTE_ERROR_CANDIDATE,

        IFF(
            DEMAND_MW > 0
            AND DEMAND_FORECAST_MW >= 0,
            TRUE,
            FALSE
        ) AS IS_PERCENTAGE_ERROR_CANDIDATE

    FROM ENERGYGRID.DBT_DEV_CORE.FCT_HOURLY_ANALYTICS

),

ERROR_METRICS AS (

    SELECT
        *,

        CASE
            WHEN IS_ABSOLUTE_ERROR_CANDIDATE

            THEN DEMAND_FORECAST_MW - DEMAND_MW

        END AS SIGNED_ERROR_MW,

        CASE
            WHEN IS_ABSOLUTE_ERROR_CANDIDATE

            THEN ABS(
                DEMAND_FORECAST_MW - DEMAND_MW
            )

        END AS ABSOLUTE_ERROR_MW,

        CASE
            WHEN IS_ABSOLUTE_ERROR_CANDIDATE

            THEN POWER(
                DEMAND_FORECAST_MW - DEMAND_MW,
                2
            )

        END AS SQUARED_ERROR_MW,

        CASE
            WHEN IS_PERCENTAGE_ERROR_CANDIDATE

            THEN 100.0 * ABS(
                DEMAND_FORECAST_MW - DEMAND_MW
            ) / NULLIF(DEMAND_MW, 0)

        END AS PERCENTAGE_ERROR_PCT

    FROM FORECAST_INPUT

),

FORECAST_AGGREGATES AS (

    SELECT
        GROUPING(BALANCING_AUTHORITY_KEY)
            AS IS_GLOBAL,

        BALANCING_AUTHORITY_KEY,

        COUNT(*) AS OBSERVED_HOURS,

        COUNT(ABSOLUTE_ERROR_MW)
            AS ABSOLUTE_ERROR_CANDIDATES,

        COUNT(PERCENTAGE_ERROR_PCT)
            AS PERCENTAGE_ERROR_CANDIDATES,

        COALESCE(COUNT_IF(
            SIGNED_ERROR_MW > 0
        ), 0) AS OVERFORECAST_HOURS,

        COALESCE(COUNT_IF(
            SIGNED_ERROR_MW < 0
        ), 0) AS UNDERFORECAST_HOURS,

        COALESCE(COUNT_IF(
            SIGNED_ERROR_MW = 0
        ), 0) AS EXACT_FORECAST_HOURS,

        ROUND(AVG(SIGNED_ERROR_MW), 3)
            AS FORECAST_BIAS_MW,

        ROUND(AVG(ABSOLUTE_ERROR_MW), 3)
            AS MAE_MW,

        ROUND(
            SQRT(AVG(SQUARED_ERROR_MW)),
            3
        ) AS RMSE_MW,

        ROUND(
            AVG(PERCENTAGE_ERROR_PCT),
            4
        ) AS MAPE_PCT,

        ROUND(
            100.0 * SUM(ABSOLUTE_ERROR_MW)
            / NULLIF(
                SUM(IFF(
                    IS_ABSOLUTE_ERROR_CANDIDATE,
                    DEMAND_MW,
                    NULL
                )),
                0
            ),
            4
        ) AS WAPE_PCT,

        MAX(ABSOLUTE_ERROR_MW)
            AS MAX_ABSOLUTE_FORECAST_ERROR_MW

    FROM ERROR_METRICS

    GROUP BY GROUPING SETS (
        (BALANCING_AUTHORITY_KEY),
        ()
    )

)

SELECT

    IFF(
        MAX(IFF(
            IS_GLOBAL = 1
            AND OBSERVED_HOURS = 1067976
            AND ABSOLUTE_ERROR_CANDIDATES = 926399
            AND PERCENTAGE_ERROR_CANDIDATES = 926092
            AND OVERFORECAST_HOURS
                + UNDERFORECAST_HOURS
                + EXACT_FORECAST_HOURS
                = ABSOLUTE_ERROR_CANDIDATES,
            1,
            0
        )) OVER () = 1

        AND COUNT(*) OVER () = 63,

        'PASSED',
        'FAILED'

    ) AS RECONCILIATION_STATUS,

    IFF(
        IS_GLOBAL = 1,
        'ALL_AUTHORITIES',
        'BALANCING_AUTHORITY'
    ) AS ANALYTICAL_SCOPE,

    BALANCING_AUTHORITY_KEY,

    OBSERVED_HOURS,
    ABSOLUTE_ERROR_CANDIDATES,
    PERCENTAGE_ERROR_CANDIDATES,

    FORECAST_BIAS_MW,
    MAE_MW,
    RMSE_MW,
    MAPE_PCT,
    WAPE_PCT,

    OVERFORECAST_HOURS,
    UNDERFORECAST_HOURS,
    EXACT_FORECAST_HOURS,

    MAX_ABSOLUTE_FORECAST_ERROR_MW

FROM FORECAST_AGGREGATES

ORDER BY
    IS_GLOBAL DESC,
    ABSOLUTE_ERROR_CANDIDATES DESC,
    BALANCING_AUTHORITY_KEY;






    -- ============================================================
-- 10.8.3 Forecast Accuracy Metric Reconciliation
-- ============================================================

WITH SOURCE_DATA AS (

    SELECT
        DEMAND_MW,
        DEMAND_FORECAST_MW,

        FORECAST_ERROR_MW
            AS STORED_SIGNED_ERROR,

        ABSOLUTE_FORECAST_ERROR_MW
            AS STORED_ABSOLUTE_ERROR,

        ABSOLUTE_PERCENTAGE_ERROR_PCT
            AS STORED_PERCENTAGE_ERROR,

        IFF(
            DEMAND_MW >= 0
            AND DEMAND_FORECAST_MW >= 0,
            TRUE,
            FALSE
        ) AS ABSOLUTE_ELIGIBLE,

        IFF(
            DEMAND_MW > 0
            AND DEMAND_FORECAST_MW >= 0,
            TRUE,
            FALSE
        ) AS PERCENTAGE_ELIGIBLE

    FROM ENERGYGRID.DBT_DEV_CORE.FCT_HOURLY_ANALYTICS

),

RECALCULATED AS (

    SELECT
        *,

        CASE
            WHEN ABSOLUTE_ELIGIBLE

            THEN DEMAND_FORECAST_MW - DEMAND_MW

        END AS CALCULATED_SIGNED_ERROR,

        CASE
            WHEN ABSOLUTE_ELIGIBLE

            THEN ABS(
                DEMAND_FORECAST_MW - DEMAND_MW
            )

        END AS CALCULATED_ABSOLUTE_ERROR,

        CASE
            WHEN PERCENTAGE_ELIGIBLE

            THEN 100.0 * ABS(
                DEMAND_FORECAST_MW - DEMAND_MW
            ) / NULLIF(DEMAND_MW, 0)

        END AS CALCULATED_PERCENTAGE_ERROR

    FROM SOURCE_DATA

),

VALIDATION AS (

    SELECT
        COUNT(*) AS TOTAL_RECORDS,

        COUNT(CALCULATED_ABSOLUTE_ERROR)
            AS ABSOLUTE_CANDIDATES,

        COUNT(CALCULATED_PERCENTAGE_ERROR)
            AS PERCENTAGE_CANDIDATES,

        COALESCE(COUNT_IF(

            ABSOLUTE_ELIGIBLE

            AND STORED_ABSOLUTE_ERROR
                IS DISTINCT FROM CALCULATED_ABSOLUTE_ERROR

        ), 0) AS ABSOLUTE_ERROR_MISMATCHES,

        COALESCE(COUNT_IF(

            PERCENTAGE_ELIGIBLE

            AND (
                STORED_PERCENTAGE_ERROR IS NULL

                OR ABS(
                    STORED_PERCENTAGE_ERROR
                    - CALCULATED_PERCENTAGE_ERROR
                ) > 0.0001
            )

        ), 0) AS PERCENTAGE_ERROR_MISMATCHES,

        COALESCE(COUNT_IF(

            ABSOLUTE_ELIGIBLE

            AND STORED_SIGNED_ERROR
                IS DISTINCT FROM CALCULATED_SIGNED_ERROR

        ), 0) AS FORECAST_MINUS_ACTUAL_MISMATCHES,

        COALESCE(COUNT_IF(

            ABSOLUTE_ELIGIBLE

            AND STORED_SIGNED_ERROR
                IS DISTINCT FROM
                    -CALCULATED_SIGNED_ERROR

        ), 0) AS ACTUAL_MINUS_FORECAST_MISMATCHES,

        AVG(CALCULATED_SIGNED_ERROR)
            AS BIAS_MW,

        AVG(CALCULATED_ABSOLUTE_ERROR)
            AS MAE_MW,

        SQRT(AVG(
            CALCULATED_ABSOLUTE_ERROR
            * CALCULATED_ABSOLUTE_ERROR
        )) AS RMSE_MW,

        AVG(CALCULATED_PERCENTAGE_ERROR)
            AS MAPE_PCT,

        100.0 * SUM(CALCULATED_ABSOLUTE_ERROR)
            / NULLIF(
                SUM(IFF(
                    ABSOLUTE_ELIGIBLE,
                    DEMAND_MW,
                    NULL
                )),
                0
            ) AS WAPE_PCT

    FROM RECALCULATED

),

SIGN_VALIDATION AS (

    SELECT
        *,

        CASE

            WHEN FORECAST_MINUS_ACTUAL_MISMATCHES = 0
             AND ACTUAL_MINUS_FORECAST_MISMATCHES = 0

                THEN 'AMBIGUOUS_ALL_ZERO'

            WHEN FORECAST_MINUS_ACTUAL_MISMATCHES = 0

                THEN 'FORECAST_MINUS_ACTUAL'

            WHEN ACTUAL_MINUS_FORECAST_MISMATCHES = 0

                THEN 'ACTUAL_MINUS_FORECAST'

            ELSE 'INCONSISTENT'

        END AS STORED_ERROR_CONVENTION

    FROM VALIDATION

)

SELECT
    IFF(
        TOTAL_RECORDS = 1067976

        AND ABSOLUTE_CANDIDATES = 926399

        AND PERCENTAGE_CANDIDATES = 926092

        AND ABSOLUTE_ERROR_MISMATCHES = 0

        AND PERCENTAGE_ERROR_MISMATCHES = 0

        AND STORED_ERROR_CONVENTION IN (
            'FORECAST_MINUS_ACTUAL',
            'ACTUAL_MINUS_FORECAST'
        )

        AND RMSE_MW >= MAE_MW

        AND MAE_MW >= ABS(BIAS_MW)

        AND MAPE_PCT >= 0

        AND WAPE_PCT >= 0,

        'PASSED',
        'FAILED'

    ) AS FINAL_STATUS,

    ROUND(BIAS_MW, 3) AS FORECAST_BIAS_MW,

    ROUND(MAE_MW, 3) AS MAE_MW,

    ROUND(RMSE_MW, 3) AS RMSE_MW,

    ROUND(MAPE_PCT, 4) AS MAPE_PCT,

    ROUND(WAPE_PCT, 4) AS WAPE_PCT,

    STORED_ERROR_CONVENTION,

    TOTAL_RECORDS,
    ABSOLUTE_CANDIDATES,
    PERCENTAGE_CANDIDATES,

    ABSOLUTE_ERROR_MISMATCHES,
    PERCENTAGE_ERROR_MISMATCHES,

    FORECAST_MINUS_ACTUAL_MISMATCHES,
    ACTUAL_MINUS_FORECAST_MISMATCHES

FROM SIGN_VALIDATION;





-- ============================================================
-- 10.8.4 Forecast Error Anomaly Classification
-- ============================================================

WITH FORECAST_PAIRS AS (

    SELECT
        BALANCING_AUTHORITY_KEY,
        HOUR_KEY,
        HOUR_ENDING_UTC,

        DEMAND_MW,
        DEMAND_FORECAST_MW,

        IFF(
            DEMAND_MW >= 0
            AND DEMAND_FORECAST_MW >= 0,
            TRUE,
            FALSE
        ) AS ABSOLUTE_ELIGIBLE,

        IFF(
            DEMAND_MW > 0
            AND DEMAND_FORECAST_MW >= 0,
            TRUE,
            FALSE
        ) AS PERCENTAGE_ELIGIBLE

    FROM ENERGYGRID.DBT_DEV_CORE.FCT_HOURLY_ANALYTICS

),

ERROR_FEATURES AS (

    SELECT
        *,

        CASE
            WHEN ABSOLUTE_ELIGIBLE
            THEN DEMAND_FORECAST_MW - DEMAND_MW
        END AS SIGNED_ERROR_MW,

        CASE
            WHEN ABSOLUTE_ELIGIBLE
            THEN ABS(
                DEMAND_FORECAST_MW - DEMAND_MW
            )
        END AS ABSOLUTE_ERROR_MW,

        CASE
            WHEN PERCENTAGE_ELIGIBLE

            THEN 100.0 * ABS(
                DEMAND_FORECAST_MW - DEMAND_MW
            ) / NULLIF(DEMAND_MW, 0)

        END AS ABSOLUTE_ERROR_PCT

    FROM FORECAST_PAIRS

),

CLASSIFIED AS (

    SELECT
        *,

        CASE
            WHEN NOT ABSOLUTE_ELIGIBLE
                THEN 'NOT_ELIGIBLE'

            WHEN SIGNED_ERROR_MW > 0
                THEN 'OVERFORECAST'

            WHEN SIGNED_ERROR_MW < 0
                THEN 'UNDERFORECAST'

            ELSE 'EXACT_FORECAST'

        END AS FORECAST_DIRECTION,

        CASE
            WHEN NOT ABSOLUTE_ELIGIBLE
                THEN 'QUALITY_EXCLUDED'

            WHEN NOT PERCENTAGE_ELIGIBLE
                THEN 'ZERO_ACTUAL_ABSOLUTE_ONLY'

            WHEN ABSOLUTE_ERROR_MW = 0
                THEN 'EXACT_FORECAST'

            WHEN ABSOLUTE_ERROR_MW >= 500

                AND ABSOLUTE_ERROR_MW >=
                    0.50 * DEMAND_MW

                THEN 'EXTREME_FORECAST_ERROR'

            WHEN ABSOLUTE_ERROR_MW >= 100

                AND ABSOLUTE_ERROR_MW >=
                    0.20 * DEMAND_MW

                THEN 'SIGNIFICANT_FORECAST_ERROR'

            ELSE 'ROUTINE_FORECAST_ERROR'

        END AS FORECAST_ERROR_CLASSIFICATION

    FROM ERROR_FEATURES

),

FORECAST_SUMMARY AS (

    SELECT
        FORECAST_ERROR_CLASSIFICATION,
        FORECAST_DIRECTION,

        COUNT(*) AS HOURLY_RECORDS,

        COUNT(ABSOLUTE_ERROR_MW)
            AS ABSOLUTE_CANDIDATES,

        COUNT(ABSOLUTE_ERROR_PCT)
            AS PERCENTAGE_CANDIDATES,

        COUNT(DISTINCT BALANCING_AUTHORITY_KEY)
            AS BALANCING_AUTHORITIES,

        ROUND(AVG(ABSOLUTE_ERROR_MW), 3)
            AS AVG_ABSOLUTE_ERROR_MW,

        MAX(ABSOLUTE_ERROR_MW)
            AS MAX_ABSOLUTE_ERROR_MW,

        ROUND(MAX(ABSOLUTE_ERROR_PCT), 4)
            AS MAX_ABSOLUTE_ERROR_PCT

    FROM CLASSIFIED

    GROUP BY
        FORECAST_ERROR_CLASSIFICATION,
        FORECAST_DIRECTION

)

SELECT

    IFF(
        SUM(HOURLY_RECORDS) OVER () = 1067976

        AND SUM(ABSOLUTE_CANDIDATES) OVER () = 926399

        AND SUM(PERCENTAGE_CANDIDATES) OVER () = 926092

        AND SUM(IFF(
            FORECAST_ERROR_CLASSIFICATION =
                'ZERO_ACTUAL_ABSOLUTE_ONLY',
            HOURLY_RECORDS,
            0
        )) OVER () = 307

        AND SUM(IFF(
            FORECAST_ERROR_CLASSIFICATION =
                'QUALITY_EXCLUDED',
            HOURLY_RECORDS,
            0
        )) OVER () = 141577,

        'PASSED',
        'FAILED'

    ) AS RECONCILIATION_STATUS,

    FORECAST_ERROR_CLASSIFICATION,
    FORECAST_DIRECTION,
    HOURLY_RECORDS,
    ABSOLUTE_CANDIDATES,
    PERCENTAGE_CANDIDATES,
    BALANCING_AUTHORITIES,

    AVG_ABSOLUTE_ERROR_MW,
    MAX_ABSOLUTE_ERROR_MW,
    MAX_ABSOLUTE_ERROR_PCT,

    ROUND(
        100.0 * HOURLY_RECORDS
        / NULLIF(SUM(HOURLY_RECORDS) OVER (), 0),
        4
    ) AS RECORD_PERCENTAGE

FROM FORECAST_SUMMARY

ORDER BY

    CASE FORECAST_ERROR_CLASSIFICATION

        WHEN 'EXTREME_FORECAST_ERROR' THEN 1

        WHEN 'SIGNIFICANT_FORECAST_ERROR' THEN 2

        WHEN 'ROUTINE_FORECAST_ERROR' THEN 3

        WHEN 'EXACT_FORECAST' THEN 4

        WHEN 'ZERO_ACTUAL_ABSOLUTE_ONLY' THEN 5

        ELSE 6

    END,

    FORECAST_DIRECTION;
