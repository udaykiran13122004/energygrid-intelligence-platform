-- ============================================================
-- EnergyGrid Intelligence Platform
-- Milestone 10: Fuel Generation Analytics
-- ============================================================

USE ROLE ENERGYGRID_DBT;

USE SECONDARY ROLES NONE;

USE WAREHOUSE ENERGYGRID_WH;

USE DATABASE ENERGYGRID;

USE SCHEMA DBT_DEV_CORE;

ALTER SESSION SET TIMEZONE = 'UTC';


-- ============================================================
-- 10.10.1 Fuel Generation Schema Preflight
-- ============================================================

SELECT
    TABLE_NAME,
    COLUMN_NAME,
    DATA_TYPE

FROM ENERGYGRID.INFORMATION_SCHEMA.COLUMNS

WHERE TABLE_SCHEMA = 'DBT_DEV_CORE'

    AND (
        TABLE_NAME = 'FCT_FUEL_OBSERVATIONS'
        OR TABLE_NAME LIKE 'DIM%FUEL%'
    )

    AND (
        COLUMN_NAME LIKE '%FUEL%'
        OR COLUMN_NAME LIKE '%RENEWABLE%'
        OR COLUMN_NAME LIKE '%CATEGORY%'
        OR COLUMN_NAME LIKE '%GENERATION%'
        OR COLUMN_NAME = 'VALUE_MW'
        OR COLUMN_NAME = 'HOUR_KEY'
        OR COLUMN_NAME = 'HOUR_ENDING_UTC'
        OR COLUMN_NAME = 'BALANCING_AUTHORITY_KEY'
    )

ORDER BY
    TABLE_NAME,
    ORDINAL_POSITION;




-- ============================================================
-- 10.10.2 Complete Fuel Schema Discovery
-- ============================================================

SELECT
    TABLE_NAME,
    COLUMN_NAME,
    DATA_TYPE,
    ORDINAL_POSITION

FROM ENERGYGRID.INFORMATION_SCHEMA.COLUMNS

WHERE TABLE_SCHEMA = 'DBT_DEV_CORE'

    AND (
        TABLE_NAME = 'FCT_FUEL_OBSERVATIONS'
        OR TABLE_NAME LIKE 'DIM_%'
    )

ORDER BY
    TABLE_NAME,
    ORDINAL_POSITION;




-- ============================================================
-- 10.10.3 Fuel Classification Column Discovery
-- ============================================================

SELECT
    TABLE_NAME,
    COLUMN_NAME,
    DATA_TYPE

FROM ENERGYGRID.INFORMATION_SCHEMA.COLUMNS

WHERE TABLE_SCHEMA = 'DBT_DEV_CORE'

    AND (
        TABLE_NAME = 'FCT_FUEL_OBSERVATIONS'
        OR (
            TABLE_NAME LIKE 'DIM_%'
            AND TABLE_NAME NOT IN (
                'DIM_BALANCING_AUTHORITY',
                'DIM_UTC_HOUR'
            )
        )
    )

ORDER BY
    TABLE_NAME,
    ORDINAL_POSITION;







    -- ============================================================
-- 10.10.4 Fuel Generation Profiling by Measurement Code
-- ============================================================

WITH FUEL_PROFILE AS (

    SELECT
        M.MEASUREMENT_CODE,
        M.MEASUREMENT_TYPE,
        M.MEASUREMENT_VARIANT,

        COUNT(*) AS GENERATION_RECORDS,

        COUNT(DISTINCT F.BALANCING_AUTHORITY_KEY)
            AS BALANCING_AUTHORITIES,

        COALESCE(COUNT_IF(F.VALUE_MW > 0), 0)
            AS POSITIVE_RECORDS,

        COALESCE(COUNT_IF(F.VALUE_MW = 0), 0)
            AS ZERO_RECORDS,

        COALESCE(COUNT_IF(F.VALUE_MW < 0), 0)
            AS NEGATIVE_RECORDS,

        COALESCE(COUNT_IF(F.VALUE_MW IS NULL), 0)
            AS MISSING_RECORDS,

        COALESCE(COUNT_IF(M.MEASUREMENT_KEY IS NULL), 0)
            AS UNMATCHED_RECORDS,

        MIN(F.VALUE_MW) AS MIN_GENERATION_MW,

        MAX(F.VALUE_MW) AS MAX_GENERATION_MW,

        ROUND(AVG(F.VALUE_MW), 3)
            AS AVG_GENERATION_MW

    FROM ENERGYGRID.DBT_DEV_CORE.FCT_FUEL_OBSERVATIONS F

    LEFT JOIN ENERGYGRID.DBT_DEV_CORE.DIM_MEASUREMENT M

        ON F.MEASUREMENT_KEY = M.MEASUREMENT_KEY

    GROUP BY
        M.MEASUREMENT_CODE,
        M.MEASUREMENT_TYPE,
        M.MEASUREMENT_VARIANT

)

SELECT
    CASE
        WHEN SUM(GENERATION_RECORDS) OVER () = 5228322
         AND SUM(UNMATCHED_RECORDS) OVER () = 0
        THEN 'PASSED'
        ELSE 'FAILED'
    END AS RECONCILIATION_STATUS,

    *

FROM FUEL_PROFILE

ORDER BY
    GENERATION_RECORDS DESC,
    MEASUREMENT_CODE;




    -- ============================================================
-- 10.10.5 Complete Fuel Code Inventory
-- ============================================================

WITH FUEL_CODES AS (

    SELECT DISTINCT
        M.MEASUREMENT_CODE

    FROM ENERGYGRID.DBT_DEV_CORE.FCT_FUEL_OBSERVATIONS F

    INNER JOIN ENERGYGRID.DBT_DEV_CORE.DIM_MEASUREMENT M

        ON F.MEASUREMENT_KEY = M.MEASUREMENT_KEY

),

NUMBERED_CODES AS (

    SELECT
        MEASUREMENT_CODE,

        ROW_NUMBER() OVER (
            ORDER BY MEASUREMENT_CODE
        ) AS RN

    FROM FUEL_CODES

)

SELECT
    COUNT(*) AS TOTAL_FUEL_CODES,

    LISTAGG(
        CASE WHEN RN BETWEEN 1 AND 7
            THEN MEASUREMENT_CODE END,
        ', '
    ) WITHIN GROUP (ORDER BY RN) AS FUEL_CODES_01_07,

    LISTAGG(
        CASE WHEN RN BETWEEN 8 AND 14
            THEN MEASUREMENT_CODE END,
        ', '
    ) WITHIN GROUP (ORDER BY RN) AS FUEL_CODES_08_14,

    LISTAGG(
        CASE WHEN RN BETWEEN 15 AND 19
            THEN MEASUREMENT_CODE END,
        ', '
    ) WITHIN GROUP (ORDER BY RN) AS FUEL_CODES_15_19

FROM NUMBERED_CODES;



-- ============================================================
-- 10.10.6 Final Fuel Code Inventory
-- ============================================================

WITH FUEL_CODES AS (

    SELECT DISTINCT
        M.MEASUREMENT_CODE

    FROM ENERGYGRID.DBT_DEV_CORE.FCT_FUEL_OBSERVATIONS F

    INNER JOIN ENERGYGRID.DBT_DEV_CORE.DIM_MEASUREMENT M

        ON F.MEASUREMENT_KEY = M.MEASUREMENT_KEY

),

NUMBERED_CODES AS (

    SELECT
        MEASUREMENT_CODE,

        ROW_NUMBER() OVER (
            ORDER BY MEASUREMENT_CODE
        ) AS RN

    FROM FUEL_CODES

)

SELECT
    MAX(CASE WHEN RN BETWEEN 1 AND 5
        THEN MEASUREMENT_CODE END) AS FUEL_GROUP_1,

    MAX(CASE WHEN RN BETWEEN 6 AND 10
        THEN MEASUREMENT_CODE END) AS FUEL_GROUP_2,

    MAX(CASE WHEN RN BETWEEN 11 AND 15
        THEN MEASUREMENT_CODE END) AS FUEL_GROUP_3,

    MAX(CASE WHEN RN BETWEEN 16 AND 20
        THEN MEASUREMENT_CODE END) AS FUEL_GROUP_4

FROM NUMBERED_CODES

GROUP BY MOD(RN - 1, 5)

ORDER BY MOD(RN - 1, 5);







-- ============================================================
-- 10.10.7 Fuel Generation Classification
-- ============================================================

WITH FUEL_SOURCE AS (

    SELECT
        F.BALANCING_AUTHORITY_KEY,
        F.HOUR_KEY,
        F.HOUR_ENDING_UTC,
        F.VALUE_MW,
        M.MEASUREMENT_CODE

    FROM ENERGYGRID.DBT_DEV_CORE.FCT_FUEL_OBSERVATIONS F

    LEFT JOIN ENERGYGRID.DBT_DEV_CORE.DIM_MEASUREMENT M

        ON F.MEASUREMENT_KEY = M.MEASUREMENT_KEY

),

CLASSIFIED_GENERATION AS (

    SELECT
        *,

        CASE

            WHEN MEASUREMENT_CODE IN (
                'COL', 'NG', 'OIL'
            )
                THEN 'FOSSIL_FUEL'

            WHEN MEASUREMENT_CODE IN (
                'GEO',
                'SUN_WITHOUT_BAT',
                'WND_WITHOUT_BAT',
                'WAT_EXCL_PUMP'
            )
                THEN 'RENEWABLE'

            WHEN MEASUREMENT_CODE = 'NUC'
                THEN 'NUCLEAR'

            WHEN MEASUREMENT_CODE IN (
                'BAT',
                'OTHER_STORAGE',
                'PUMPED_STORAGE',
                'UNKNOWN_STORAGE'
            )
                THEN 'ENERGY_STORAGE'

            WHEN MEASUREMENT_CODE IN (
                'SUN_WITH_BAT',
                'WND_WITH_BAT'
            )
                THEN 'RENEWABLE_STORAGE_HYBRID'

            WHEN MEASUREMENT_CODE IN (
                'SUN', 'WND', 'WAT'
            )
                THEN 'UNSPECIFIED_GENERATION_BREAKDOWN'

            WHEN MEASUREMENT_CODE IN (
                'OTH', 'UNKNOWN'
            )
                THEN 'OTHER_OR_UNKNOWN'

            ELSE 'UNMAPPED'

        END AS GENERATION_CATEGORY,

        CASE
            WHEN VALUE_MW IS NULL
                THEN 'MISSING_GENERATION'

            WHEN VALUE_MW < 0
                THEN 'NEGATIVE_GENERATION'

            WHEN VALUE_MW = 0
                THEN 'ZERO_GENERATION'

            ELSE 'POSITIVE_GENERATION'

        END AS GENERATION_QUALITY_STATUS

    FROM FUEL_SOURCE

),

CATEGORY_SUMMARY AS (

    SELECT
        GENERATION_CATEGORY,

        COUNT(DISTINCT MEASUREMENT_CODE)
            AS FUEL_CODES,

        COUNT(*) AS GENERATION_RECORDS,

        COUNT(DISTINCT BALANCING_AUTHORITY_KEY)
            AS BALANCING_AUTHORITIES,

        COALESCE(COUNT_IF(
            GENERATION_QUALITY_STATUS = 'POSITIVE_GENERATION'
        ), 0) AS POSITIVE_RECORDS,

        COALESCE(COUNT_IF(
            GENERATION_QUALITY_STATUS = 'ZERO_GENERATION'
        ), 0) AS ZERO_RECORDS,

        COALESCE(COUNT_IF(
            GENERATION_QUALITY_STATUS = 'NEGATIVE_GENERATION'
        ), 0) AS NEGATIVE_RECORDS,

        COALESCE(COUNT_IF(
            GENERATION_QUALITY_STATUS = 'MISSING_GENERATION'
        ), 0) AS MISSING_RECORDS

    FROM CLASSIFIED_GENERATION

    GROUP BY GENERATION_CATEGORY

)

SELECT

    CASE

        WHEN SUM(GENERATION_RECORDS) OVER () = 5228322

         AND SUM(FUEL_CODES) OVER () = 19

         AND SUM(POSITIVE_RECORDS) OVER () = 3903191

         AND SUM(ZERO_RECORDS) OVER () = 1090245

         AND SUM(NEGATIVE_RECORDS) OVER () = 234886

         AND SUM(MISSING_RECORDS) OVER () = 0

         AND SUM(
             IFF(
                 GENERATION_CATEGORY = 'UNMAPPED',
                 GENERATION_RECORDS,
                 0
             )
         ) OVER () = 0

        THEN 'PASSED'

        ELSE 'FAILED'

    END AS RECONCILIATION_STATUS,

    *

FROM CATEGORY_SUMMARY

ORDER BY GENERATION_RECORDS DESC;





-- ============================================================
-- 10.10.8 Fuel Category Overlap Validation
-- ============================================================

WITH FUEL_SOURCE AS (

    SELECT
        F.BALANCING_AUTHORITY_KEY,
        F.HOUR_KEY,
        M.MEASUREMENT_CODE,
        F.VALUE_MW,

        CASE
            WHEN M.MEASUREMENT_CODE IN (
                'SUN',
                'SUN_WITH_BAT',
                'SUN_WITHOUT_BAT'
            ) THEN 'SOLAR'

            WHEN M.MEASUREMENT_CODE IN (
                'WND',
                'WND_WITH_BAT',
                'WND_WITHOUT_BAT'
            ) THEN 'WIND'

            WHEN M.MEASUREMENT_CODE IN (
                'WAT',
                'WAT_EXCL_PUMP',
                'PUMPED_STORAGE'
            ) THEN 'HYDRO'

        END AS FUEL_FAMILY,

        IFF(
            M.MEASUREMENT_CODE IN (
                'SUN', 'WND', 'WAT'
            ),
            TRUE,
            FALSE
        ) AS IS_GENERAL_CODE

    FROM ENERGYGRID.DBT_DEV_CORE.FCT_FUEL_OBSERVATIONS F

    INNER JOIN ENERGYGRID.DBT_DEV_CORE.DIM_MEASUREMENT M

        ON F.MEASUREMENT_KEY = M.MEASUREMENT_KEY

    WHERE M.MEASUREMENT_CODE IN (
        'SUN',
        'SUN_WITH_BAT',
        'SUN_WITHOUT_BAT',
        'WND',
        'WND_WITH_BAT',
        'WND_WITHOUT_BAT',
        'WAT',
        'WAT_EXCL_PUMP',
        'PUMPED_STORAGE'
    )

),

CODE_HOURLY AS (

    SELECT
        BALANCING_AUTHORITY_KEY,
        HOUR_KEY,
        FUEL_FAMILY,
        MEASUREMENT_CODE,
        IS_GENERAL_CODE,

        COUNT(*) AS CODE_RECORDS,

        SUM(VALUE_MW) AS CODE_GENERATION_MW

    FROM FUEL_SOURCE

    GROUP BY
        BALANCING_AUTHORITY_KEY,
        HOUR_KEY,
        FUEL_FAMILY,
        MEASUREMENT_CODE,
        IS_GENERAL_CODE

),

FAMILY_HOURLY AS (

    SELECT
        BALANCING_AUTHORITY_KEY,
        HOUR_KEY,
        FUEL_FAMILY,

        MAX(
            IFF(IS_GENERAL_CODE, 1, 0)
        ) AS HAS_GENERAL_CODE,

        SUM(
            IFF(NOT IS_GENERAL_CODE, 1, 0)
        ) AS DETAIL_CODE_COUNT,

        SUM(
            IFF(
                IS_GENERAL_CODE,
                CODE_GENERATION_MW,
                NULL
            )
        ) AS GENERAL_GENERATION_MW,

        SUM(
            IFF(
                NOT IS_GENERAL_CODE,
                CODE_GENERATION_MW,
                NULL
            )
        ) AS DETAILED_GENERATION_MW,

        SUM(
            IFF(CODE_RECORDS > 1, 1, 0)
        ) AS DUPLICATE_CODE_GROUPS

    FROM CODE_HOURLY

    GROUP BY
        BALANCING_AUTHORITY_KEY,
        HOUR_KEY,
        FUEL_FAMILY

)

SELECT
    FUEL_FAMILY,

    COUNT(*) AS FAMILY_HOURS,

    COALESCE(COUNT_IF(
        HAS_GENERAL_CODE = 1
        AND DETAIL_CODE_COUNT = 0
    ), 0) AS GENERAL_ONLY_HOURS,

    COALESCE(COUNT_IF(
        HAS_GENERAL_CODE = 0
        AND DETAIL_CODE_COUNT > 0
    ), 0) AS DETAIL_ONLY_HOURS,

    COALESCE(COUNT_IF(
        HAS_GENERAL_CODE = 1
        AND DETAIL_CODE_COUNT > 0
    ), 0) AS OVERLAPPING_HOURS,

    COALESCE(COUNT_IF(
        HAS_GENERAL_CODE = 1
        AND DETAIL_CODE_COUNT = 2
    ), 0) AS COMPLETE_OVERLAP_HOURS,

    COALESCE(COUNT_IF(
        HAS_GENERAL_CODE = 1
        AND DETAIL_CODE_COUNT = 2
        AND DUPLICATE_CODE_GROUPS = 0
        AND GENERAL_GENERATION_MW
            = DETAILED_GENERATION_MW
    ), 0) AS EXACT_RECONCILIATION_HOURS,

    SUM(DUPLICATE_CODE_GROUPS)
        AS DUPLICATE_CODE_GROUPS

FROM FAMILY_HOURLY

GROUP BY FUEL_FAMILY

ORDER BY FUEL_FAMILY;





-- ============================================================
-- 10.10.9 Hourly Fuel Generation Reconciliation
-- ============================================================

WITH FUEL_CODE_HOURLY AS (

    SELECT
        F.BALANCING_AUTHORITY_KEY,
        F.HOUR_KEY,
        M.MEASUREMENT_CODE,

        COUNT(*) AS OBSERVATION_RECORDS,

        COUNT(F.VALUE_MW) AS NUMERIC_RECORDS,

        SUM(F.VALUE_MW) AS GENERATION_MW

    FROM ENERGYGRID.DBT_DEV_CORE.FCT_FUEL_OBSERVATIONS F

    LEFT JOIN ENERGYGRID.DBT_DEV_CORE.DIM_MEASUREMENT M

        ON F.MEASUREMENT_KEY = M.MEASUREMENT_KEY

    GROUP BY
        F.BALANCING_AUTHORITY_KEY,
        F.HOUR_KEY,
        M.MEASUREMENT_CODE

),

HOURLY_FUEL AS (

    SELECT
        BALANCING_AUTHORITY_KEY,
        HOUR_KEY,

        SUM(OBSERVATION_RECORDS)
            AS FUEL_RECORDS,

        SUM(NUMERIC_RECORDS)
            AS NUMERIC_RECORDS,

        SUM(GENERATION_MW)
            AS TOTAL_FUEL_GENERATION_MW,

        SUM(
            IFF(OBSERVATION_RECORDS > 1, 1, 0)
        ) AS DUPLICATE_CODE_GROUPS,

        IFF(
            COUNT_IF(MEASUREMENT_CODE = 'SUN') > 0
            AND COUNT_IF(MEASUREMENT_CODE IN (
                'SUN_WITH_BAT',
                'SUN_WITHOUT_BAT'
            )) > 0,
            1, 0
        )

        +

        IFF(
            COUNT_IF(MEASUREMENT_CODE = 'WND') > 0
            AND COUNT_IF(MEASUREMENT_CODE IN (
                'WND_WITH_BAT',
                'WND_WITHOUT_BAT'
            )) > 0,
            1, 0
        )

        +

        IFF(
            COUNT_IF(MEASUREMENT_CODE = 'WAT') > 0
            AND COUNT_IF(MEASUREMENT_CODE IN (
                'WAT_EXCL_PUMP',
                'PUMPED_STORAGE'
            )) > 0,
            1, 0
        ) AS OVERLAPPING_FAMILIES

    FROM FUEL_CODE_HOURLY

    GROUP BY
        BALANCING_AUTHORITY_KEY,
        HOUR_KEY

),

JOINED_HOURS AS (

    SELECT
        H.HOUR_KEY AS GRID_HOUR_KEY,
        F.HOUR_KEY AS FUEL_HOUR_KEY,

        H.REPORTED_FUEL_GENERATION_MW,

        F.TOTAL_FUEL_GENERATION_MW,
        F.FUEL_RECORDS,
        F.NUMERIC_RECORDS,
        F.DUPLICATE_CODE_GROUPS,
        F.OVERLAPPING_FAMILIES

    FROM ENERGYGRID.DBT_DEV_CORE.FCT_HOURLY_ANALYTICS H

    FULL OUTER JOIN HOURLY_FUEL F

        ON H.BALANCING_AUTHORITY_KEY =
           F.BALANCING_AUTHORITY_KEY

        AND H.HOUR_KEY = F.HOUR_KEY

),

VALIDATION AS (

    SELECT

        COUNT(GRID_HOUR_KEY)
            AS TOTAL_GRID_HOURS,

        COUNT(FUEL_HOUR_KEY)
            AS FUEL_COVERED_HOURS,

        COALESCE(COUNT_IF(
            GRID_HOUR_KEY IS NOT NULL
            AND FUEL_HOUR_KEY IS NULL
        ), 0) AS MISSING_FUEL_HOURS,

        COALESCE(COUNT_IF(
            GRID_HOUR_KEY IS NULL
            AND FUEL_HOUR_KEY IS NOT NULL
        ), 0) AS ORPHAN_FUEL_HOURS,

        SUM(FUEL_RECORDS)
            AS TOTAL_FUEL_RECORDS,

        SUM(FUEL_RECORDS - NUMERIC_RECORDS)
            AS MISSING_NUMERIC_RECORDS,

        SUM(DUPLICATE_CODE_GROUPS)
            AS DUPLICATE_CODE_GROUPS,

        SUM(OVERLAPPING_FAMILIES)
            AS OVERLAPPING_FAMILIES,

        COALESCE(COUNT_IF(

            GRID_HOUR_KEY IS NOT NULL

            AND FUEL_HOUR_KEY IS NOT NULL

            AND (
                REPORTED_FUEL_GENERATION_MW IS NULL

                OR TOTAL_FUEL_GENERATION_MW IS NULL

                OR ABS(
                    TOTAL_FUEL_GENERATION_MW
                    - REPORTED_FUEL_GENERATION_MW
                ) > 0.000001
            )

        ), 0) AS GENERATION_VALUE_MISMATCHES

    FROM JOINED_HOURS

)

SELECT

    CASE

        WHEN TOTAL_GRID_HOURS = 1067976

         AND FUEL_COVERED_HOURS = 1066497

         AND MISSING_FUEL_HOURS = 1479

         AND TOTAL_FUEL_RECORDS = 5228322

         AND ORPHAN_FUEL_HOURS = 0

         AND MISSING_NUMERIC_RECORDS = 0

         AND DUPLICATE_CODE_GROUPS = 0

         AND OVERLAPPING_FAMILIES = 0

         AND GENERATION_VALUE_MISMATCHES = 0

        THEN 'PASSED'

        ELSE 'FAILED'

    END AS FINAL_STATUS,

    *

FROM VALIDATION;






-- ============================================================
-- 10.10.10 Generation Mix and Renewable Contribution
-- ============================================================

WITH CLASSIFIED_FUEL AS (

    SELECT
        F.BALANCING_AUTHORITY_KEY,
        F.HOUR_KEY,
        F.VALUE_MW,

        M.MEASUREMENT_CODE,

        CASE

            WHEN M.MEASUREMENT_CODE IN (
                'COL', 'NG', 'OIL'
            ) THEN 'FOSSIL_FUEL'

            WHEN M.MEASUREMENT_CODE IN (
                'GEO',
                'SUN_WITHOUT_BAT',
                'WND_WITHOUT_BAT',
                'WAT_EXCL_PUMP'
            ) THEN 'RENEWABLE'

            WHEN M.MEASUREMENT_CODE = 'NUC'
                THEN 'NUCLEAR'

            WHEN M.MEASUREMENT_CODE IN (
                'BAT',
                'OTHER_STORAGE',
                'PUMPED_STORAGE',
                'UNKNOWN_STORAGE'
            ) THEN 'ENERGY_STORAGE'

            WHEN M.MEASUREMENT_CODE IN (
                'SUN_WITH_BAT',
                'WND_WITH_BAT'
            ) THEN 'RENEWABLE_STORAGE_HYBRID'

            WHEN M.MEASUREMENT_CODE IN (
                'SUN', 'WND', 'WAT'
            ) THEN 'UNSPECIFIED_GENERATION_BREAKDOWN'

            WHEN M.MEASUREMENT_CODE IN (
                'OTH', 'UNKNOWN'
            ) THEN 'OTHER_OR_UNKNOWN'

            ELSE 'UNMAPPED'

        END AS GENERATION_CATEGORY

    FROM ENERGYGRID.DBT_DEV_CORE.FCT_FUEL_OBSERVATIONS F

    LEFT JOIN ENERGYGRID.DBT_DEV_CORE.DIM_MEASUREMENT M

        ON F.MEASUREMENT_KEY = M.MEASUREMENT_KEY

),

GENERATION_AGGREGATES AS (

    SELECT

        IFF(
            GROUPING(BALANCING_AUTHORITY_KEY) = 1,
            'ALL_AUTHORITIES',
            'BALANCING_AUTHORITY'
        ) AS ANALYTICAL_SCOPE,

        BALANCING_AUTHORITY_KEY,

        GENERATION_CATEGORY,

        COUNT(*) AS GENERATION_RECORDS,

        COUNT(DISTINCT MEASUREMENT_CODE)
            AS FUEL_CODES,

        SUM(VALUE_MW) AS NET_GENERATION_MWH,

        SUM(
            IFF(VALUE_MW > 0, VALUE_MW, 0)
        ) AS POSITIVE_GENERATION_MWH,

        SUM(
            IFF(VALUE_MW < 0, ABS(VALUE_MW), 0)
        ) AS NEGATIVE_GENERATION_MAGNITUDE_MWH

    FROM CLASSIFIED_FUEL

    GROUP BY GROUPING SETS (

        (GENERATION_CATEGORY),

        (
            BALANCING_AUTHORITY_KEY,
            GENERATION_CATEGORY
        )

    )

),

GENERATION_MIX AS (

    SELECT
        *,

        SUM(POSITIVE_GENERATION_MWH) OVER (

            PARTITION BY
                ANALYTICAL_SCOPE,
                BALANCING_AUTHORITY_KEY

        ) AS TOTAL_POSITIVE_GENERATION_MWH,

        SUM(NET_GENERATION_MWH) OVER (

            PARTITION BY
                ANALYTICAL_SCOPE,
                BALANCING_AUTHORITY_KEY

        ) AS TOTAL_NET_GENERATION_MWH

    FROM GENERATION_AGGREGATES

),

VALIDATION AS (

    SELECT

        SUM(IFF(
            ANALYTICAL_SCOPE = 'ALL_AUTHORITIES',
            GENERATION_RECORDS,
            0
        )) AS GLOBAL_RECORDS,

        SUM(IFF(
            ANALYTICAL_SCOPE = 'BALANCING_AUTHORITY',
            GENERATION_RECORDS,
            0
        )) AS AUTHORITY_RECORDS,

        COALESCE(COUNT_IF(
            GENERATION_CATEGORY = 'UNMAPPED'
        ), 0) AS UNMAPPED_GROUPS,

        COALESCE(COUNT_IF(

            ABS(

                NET_GENERATION_MWH

                - (
                    POSITIVE_GENERATION_MWH
                    - NEGATIVE_GENERATION_MAGNITUDE_MWH
                )

            ) > 0.000001

        ), 0) AS INVALID_GENERATION_GROUPS

    FROM GENERATION_MIX

)

SELECT

    CASE

        WHEN V.GLOBAL_RECORDS = 5228322

         AND V.AUTHORITY_RECORDS = 5228322

         AND V.UNMAPPED_GROUPS = 0

         AND V.INVALID_GENERATION_GROUPS = 0

        THEN 'PASSED'

        ELSE 'FAILED'

    END AS RECONCILIATION_STATUS,

    G.ANALYTICAL_SCOPE,

    G.GENERATION_CATEGORY,

    ROUND(

        100.0 * G.POSITIVE_GENERATION_MWH

        / NULLIF(
            G.TOTAL_POSITIVE_GENERATION_MWH,
            0
        ),

        4

    ) AS GENERATION_MIX_PCT,

    ROUND(G.NET_GENERATION_MWH, 3)
        AS NET_GENERATION_MWH,

    ROUND(G.POSITIVE_GENERATION_MWH, 3)
        AS POSITIVE_GENERATION_MWH,

    ROUND(G.NEGATIVE_GENERATION_MAGNITUDE_MWH, 3)
        AS NEGATIVE_GENERATION_MAGNITUDE_MWH,

    G.GENERATION_RECORDS,

    G.FUEL_CODES,

    G.BALANCING_AUTHORITY_KEY

FROM GENERATION_MIX G

CROSS JOIN VALIDATION V

ORDER BY

    CASE
        WHEN G.ANALYTICAL_SCOPE = 'ALL_AUTHORITIES'
            THEN 0
        ELSE 1
    END,

    G.BALANCING_AUTHORITY_KEY,

    GENERATION_MIX_PCT DESC NULLS LAST,

    G.GENERATION_CATEGORY;




    -- ============================================================
-- 10.10.11 Final Fuel Analytics Validation
-- ============================================================

WITH MIX_RESULTS AS (

    SELECT *

    FROM TABLE(
        RESULT_SCAN(LAST_QUERY_ID())
    )

),

SCOPE_VALIDATION AS (

    SELECT
        ANALYTICAL_SCOPE,
        BALANCING_AUTHORITY_KEY,

        COUNT(*) AS CATEGORY_GROUPS,

        COUNT(DISTINCT GENERATION_CATEGORY)
            AS DISTINCT_CATEGORY_GROUPS,

        SUM(GENERATION_MIX_PCT)
            AS TOTAL_MIX_PCT,

        COUNT(GENERATION_MIX_PCT)
            AS REPORTED_SHARE_GROUPS,

        SUM(POSITIVE_GENERATION_MWH)
            AS POSITIVE_GENERATION_MWH

    FROM MIX_RESULTS

    GROUP BY
        ANALYTICAL_SCOPE,
        BALANCING_AUTHORITY_KEY

),

SCOPE_CHECKS AS (

    SELECT

        COUNT(*) AS ANALYTICAL_SCOPES,

        COALESCE(COUNT_IF(

            (
                POSITIVE_GENERATION_MWH > 0

                AND (
                    TOTAL_MIX_PCT IS NULL

                    OR ABS(TOTAL_MIX_PCT - 100)
                        > 0.0004

                    OR REPORTED_SHARE_GROUPS
                        <> CATEGORY_GROUPS
                )
            )

            OR (
                POSITIVE_GENERATION_MWH = 0

                AND REPORTED_SHARE_GROUPS > 0
            )

        ), 0) AS INVALID_MIX_SCOPES,

        SUM(
            CATEGORY_GROUPS - DISTINCT_CATEGORY_GROUPS
        ) AS DUPLICATE_ANALYTICAL_GROUPS

    FROM SCOPE_VALIDATION

),

CATEGORY_PARITY AS (

    SELECT
        GENERATION_CATEGORY,

        SUM(IFF(
            ANALYTICAL_SCOPE = 'ALL_AUTHORITIES',
            GENERATION_RECORDS,
            -GENERATION_RECORDS
        )) AS RECORD_DIFFERENCE,

        SUM(IFF(
            ANALYTICAL_SCOPE = 'ALL_AUTHORITIES',
            NET_GENERATION_MWH,
            -NET_GENERATION_MWH
        )) AS NET_DIFFERENCE,

        SUM(IFF(
            ANALYTICAL_SCOPE = 'ALL_AUTHORITIES',
            POSITIVE_GENERATION_MWH,
            -POSITIVE_GENERATION_MWH
        )) AS POSITIVE_DIFFERENCE,

        SUM(IFF(
            ANALYTICAL_SCOPE = 'ALL_AUTHORITIES',
            NEGATIVE_GENERATION_MAGNITUDE_MWH,
            -NEGATIVE_GENERATION_MAGNITUDE_MWH
        )) AS NEGATIVE_DIFFERENCE,

        COUNT(*) * 0.001 AS ROUNDING_TOLERANCE

    FROM MIX_RESULTS

    GROUP BY GENERATION_CATEGORY

),

CATEGORY_CHECKS AS (

    SELECT

        COUNT(*) AS FUEL_CATEGORIES,

        COALESCE(COUNT_IF(

            RECORD_DIFFERENCE <> 0

            OR ABS(NET_DIFFERENCE)
                > ROUNDING_TOLERANCE

            OR ABS(POSITIVE_DIFFERENCE)
                > ROUNDING_TOLERANCE

            OR ABS(NEGATIVE_DIFFERENCE)
                > ROUNDING_TOLERANCE

        ), 0) AS INVALID_CATEGORY_GROUPS

    FROM CATEGORY_PARITY

),

SOURCE_TOTALS AS (

    SELECT

        COUNT(*) AS SOURCE_RECORDS,

        COUNT(DISTINCT BALANCING_AUTHORITY_KEY)
            AS SOURCE_AUTHORITIES,

        SUM(VALUE_MW) AS SOURCE_NET_MWH,

        SUM(IFF(VALUE_MW > 0, VALUE_MW, 0))
            AS SOURCE_POSITIVE_MWH,

        SUM(IFF(VALUE_MW < 0, ABS(VALUE_MW), 0))
            AS SOURCE_NEGATIVE_MWH

    FROM ENERGYGRID.DBT_DEV_CORE.FCT_FUEL_OBSERVATIONS

),

GLOBAL_TOTALS AS (

    SELECT

        COUNT(*) AS GLOBAL_CATEGORY_GROUPS,

        SUM(GENERATION_RECORDS)
            AS GLOBAL_RECORDS,

        SUM(NET_GENERATION_MWH)
            AS GLOBAL_NET_MWH,

        SUM(POSITIVE_GENERATION_MWH)
            AS GLOBAL_POSITIVE_MWH,

        SUM(NEGATIVE_GENERATION_MAGNITUDE_MWH)
            AS GLOBAL_NEGATIVE_MWH

    FROM MIX_RESULTS

    WHERE ANALYTICAL_SCOPE = 'ALL_AUTHORITIES'

),

VALIDATION AS (

    SELECT

        T.SOURCE_RECORDS,

        G.GLOBAL_RECORDS,

        T.SOURCE_AUTHORITIES,

        S.ANALYTICAL_SCOPES,

        C.FUEL_CATEGORIES,

        G.GLOBAL_CATEGORY_GROUPS,

        S.INVALID_MIX_SCOPES,

        S.DUPLICATE_ANALYTICAL_GROUPS,

        C.INVALID_CATEGORY_GROUPS,

        T.SOURCE_RECORDS - G.GLOBAL_RECORDS
            AS RECORD_DIFFERENCE,

        ABS(T.SOURCE_NET_MWH - G.GLOBAL_NET_MWH)
            AS SOURCE_NET_DIFFERENCE,

        ABS(
            T.SOURCE_POSITIVE_MWH
            - G.GLOBAL_POSITIVE_MWH
        ) AS SOURCE_POSITIVE_DIFFERENCE,

        ABS(
            T.SOURCE_NEGATIVE_MWH
            - G.GLOBAL_NEGATIVE_MWH
        ) AS SOURCE_NEGATIVE_DIFFERENCE

    FROM SOURCE_TOTALS T

    CROSS JOIN GLOBAL_TOTALS G

    CROSS JOIN SCOPE_CHECKS S

    CROSS JOIN CATEGORY_CHECKS C

)

SELECT

    CASE

        WHEN SOURCE_RECORDS = 5228322

         AND GLOBAL_RECORDS = SOURCE_RECORDS

         AND ANALYTICAL_SCOPES = SOURCE_AUTHORITIES + 1

         AND FUEL_CATEGORIES = 7

         AND GLOBAL_CATEGORY_GROUPS = 7

         AND INVALID_MIX_SCOPES = 0

         AND DUPLICATE_ANALYTICAL_GROUPS = 0

         AND INVALID_CATEGORY_GROUPS = 0

         AND RECORD_DIFFERENCE = 0

         AND SOURCE_NET_DIFFERENCE <= 0.004

         AND SOURCE_POSITIVE_DIFFERENCE <= 0.004

         AND SOURCE_NEGATIVE_DIFFERENCE <= 0.004

        THEN 'PASSED'

        ELSE 'FAILED'

    END AS FINAL_STATUS,

    *

FROM VALIDATION;
