-- ============================================================
-- EnergyGrid Intelligence Platform
-- Milestone 9: dbt Legacy Snowflake Parity Validation
-- Validated: 2026-12-25
--
-- Results:
-- Relations compared: 13
-- Legacy rows: 10,656,885
-- dbt rows: 10,656,885
-- Schema differences: 0
-- Mismatched row groups: 0
-- Final status: PASSED
-- ============================================================

USE ROLE ACCOUNTADMIN;
USE WAREHOUSE ENERGYGRID_WH;
USE DATABASE ENERGYGRID;

ALTER SESSION SET TIMEZONE = 'UTC';

-- ============================================================
-- 1. Legacy and dbt relation inventory
-- ============================================================

SELECT
    TABLE_SCHEMA,
    LISTAGG(TABLE_NAME, ', ')
        WITHIN GROUP (ORDER BY TABLE_NAME)
        AS RELATION_NAMES,
    COUNT(*) AS RELATION_COUNT
FROM ENERGYGRID.INFORMATION_SCHEMA.TABLES
WHERE TABLE_SCHEMA IN (
    'CORE',
    'MART',
    'DBT_DEV_CORE',
    'DBT_DEV_MART'
)
GROUP BY TABLE_SCHEMA
ORDER BY TABLE_SCHEMA;


-- ============================================================
-- 2. Exact schema parity with explicit fact-name mappings
-- Expected result: zero rows
-- ============================================================

WITH legacy_columns AS (
    SELECT
        TABLE_SCHEMA,
        CASE TABLE_NAME
            WHEN 'FACT_REGION_OBSERVATION'
                THEN 'FCT_REGION_OBSERVATIONS'
            WHEN 'FACT_FUEL_OBSERVATION'
                THEN 'FCT_FUEL_OBSERVATIONS'
            WHEN 'FACT_HOURLY_GRID_ANALYTICS'
                THEN 'FCT_HOURLY_ANALYTICS'
            WHEN 'FACT_WEATHER_HOURLY'
                THEN 'FCT_WEATHER_HOURLY'
            ELSE TABLE_NAME
        END AS TABLE_NAME,
        COLUMN_NAME,
        DATA_TYPE,
        NUMERIC_PRECISION,
        NUMERIC_SCALE,
        CHARACTER_MAXIMUM_LENGTH,
        DATETIME_PRECISION
    FROM ENERGYGRID.INFORMATION_SCHEMA.COLUMNS
    WHERE TABLE_SCHEMA IN ('CORE', 'MART')
),

dbt_columns AS (
    SELECT
        REPLACE(TABLE_SCHEMA, 'DBT_DEV_', '')
            AS TABLE_SCHEMA,
        TABLE_NAME,
        COLUMN_NAME,
        DATA_TYPE,
        NUMERIC_PRECISION,
        NUMERIC_SCALE,
        CHARACTER_MAXIMUM_LENGTH,
        DATETIME_PRECISION
    FROM ENERGYGRID.INFORMATION_SCHEMA.COLUMNS
    WHERE TABLE_SCHEMA IN (
        'DBT_DEV_CORE',
        'DBT_DEV_MART'
    )
)

SELECT
    COALESCE(l.TABLE_SCHEMA, d.TABLE_SCHEMA)
        AS SCHEMA_NAME,
    COALESCE(l.TABLE_NAME, d.TABLE_NAME)
        AS TABLE_NAME,
    COALESCE(l.COLUMN_NAME, d.COLUMN_NAME)
        AS COLUMN_NAME,
    l.DATA_TYPE AS LEGACY_TYPE,
    d.DATA_TYPE AS DBT_TYPE,
    l.NUMERIC_PRECISION AS LEGACY_PRECISION,
    d.NUMERIC_PRECISION AS DBT_PRECISION,
    l.NUMERIC_SCALE AS LEGACY_SCALE,
    d.NUMERIC_SCALE AS DBT_SCALE,
    CASE
        WHEN l.COLUMN_NAME IS NULL
            THEN 'MISSING_IN_LEGACY'
        WHEN d.COLUMN_NAME IS NULL
            THEN 'MISSING_IN_DBT'
        ELSE 'TYPE_DIFFERENCE'
    END AS DIFFERENCE_TYPE
FROM legacy_columns l
FULL OUTER JOIN dbt_columns d
    ON l.TABLE_SCHEMA = d.TABLE_SCHEMA
    AND l.TABLE_NAME = d.TABLE_NAME
    AND l.COLUMN_NAME = d.COLUMN_NAME
WHERE l.COLUMN_NAME IS NULL
   OR d.COLUMN_NAME IS NULL
   OR l.DATA_TYPE IS DISTINCT FROM d.DATA_TYPE
   OR l.NUMERIC_PRECISION
        IS DISTINCT FROM d.NUMERIC_PRECISION
   OR l.NUMERIC_SCALE
        IS DISTINCT FROM d.NUMERIC_SCALE
   OR l.CHARACTER_MAXIMUM_LENGTH
        IS DISTINCT FROM d.CHARACTER_MAXIMUM_LENGTH
   OR l.DATETIME_PRECISION
        IS DISTINCT FROM d.DATETIME_PRECISION
ORDER BY 1, 2, 3;


-- ============================================================
-- 3. Exact full-row data parity
--
-- Compares all columns and duplicate row multiplicity.
-- No rounding, hashing or numerical tolerances.
-- Only a session-scoped temporary results table is created.
-- Run after confirming zero schema differences.
-- ============================================================

EXECUTE IMMEDIATE $$
DECLARE
    relation_pairs CURSOR FOR
        SELECT
            TABLE_SCHEMA AS LEGACY_SCHEMA,
            TABLE_NAME AS LEGACY_NAME,
            'DBT_DEV_' || TABLE_SCHEMA AS DBT_SCHEMA,
            CASE TABLE_NAME
                WHEN 'FACT_REGION_OBSERVATION'
                    THEN 'FCT_REGION_OBSERVATIONS'
                WHEN 'FACT_FUEL_OBSERVATION'
                    THEN 'FCT_FUEL_OBSERVATIONS'
                WHEN 'FACT_HOURLY_GRID_ANALYTICS'
                    THEN 'FCT_HOURLY_ANALYTICS'
                WHEN 'FACT_WEATHER_HOURLY'
                    THEN 'FCT_WEATHER_HOURLY'
                ELSE TABLE_NAME
            END AS DBT_NAME
        FROM ENERGYGRID.INFORMATION_SCHEMA.TABLES
        WHERE TABLE_SCHEMA IN ('CORE', 'MART')
        ORDER BY TABLE_SCHEMA, TABLE_NAME;

    column_list VARCHAR;
    legacy_relation VARCHAR;
    dbt_relation VARCHAR;
    legacy_schema_name VARCHAR;
    legacy_table_name VARCHAR;
    sql_text VARCHAR;
    final_result RESULTSET;

BEGIN

    CREATE OR REPLACE TEMPORARY TABLE
        ENERGYGRID.PUBLIC.TMP_M9_PARITY_RESULTS (
            LEGACY_RELATION VARCHAR,
            DBT_RELATION VARCHAR,
            LEGACY_ROWS NUMBER,
            DBT_ROWS NUMBER,
            MISMATCHED_ROW_GROUPS NUMBER,
            STATUS VARCHAR
        );

    FOR rec IN relation_pairs DO

        legacy_schema_name := rec.LEGACY_SCHEMA;
        legacy_table_name := rec.LEGACY_NAME;

        legacy_relation :=
            'ENERGYGRID.' ||
            rec.LEGACY_SCHEMA || '.' ||
            rec.LEGACY_NAME;

        dbt_relation :=
            'ENERGYGRID.' ||
            rec.DBT_SCHEMA || '.' ||
            rec.DBT_NAME;

        SELECT LISTAGG(
            '"' || COLUMN_NAME || '"',
            ', '
        ) WITHIN GROUP (ORDER BY ORDINAL_POSITION)
        INTO :column_list
        FROM ENERGYGRID.INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = :legacy_schema_name
          AND TABLE_NAME = :legacy_table_name;

        sql_text :=
            'INSERT INTO ENERGYGRID.PUBLIC.TMP_M9_PARITY_RESULTS
            WITH legacy_data AS (
                SELECT ' || column_list || '
                FROM ' || legacy_relation || '
            ),
            dbt_data AS (
                SELECT ' || column_list || '
                FROM ' || dbt_relation || '
            ),
            combined AS (
                SELECT *, 1 AS PARITY_LEGACY_COUNT,
                          0 AS PARITY_DBT_COUNT
                FROM legacy_data

                UNION ALL

                SELECT *, 0 AS PARITY_LEGACY_COUNT,
                          1 AS PARITY_DBT_COUNT
                FROM dbt_data
            ),
            grouped_rows AS (
                SELECT ' || column_list || ',
                    SUM(PARITY_LEGACY_COUNT) AS L_COUNT,
                    SUM(PARITY_DBT_COUNT) AS D_COUNT
                FROM combined
                GROUP BY ' || column_list || '
            ),
            metrics AS (
                SELECT
                    COALESCE(SUM(L_COUNT), 0) AS L_ROWS,
                    COALESCE(SUM(D_COUNT), 0) AS D_ROWS,
                    COALESCE(
                        COUNT_IF(L_COUNT <> D_COUNT), 0
                    ) AS MISMATCHES
                FROM grouped_rows
            )
            SELECT
                ''' || legacy_relation || ''',
                ''' || dbt_relation || ''',
                L_ROWS,
                D_ROWS,
                MISMATCHES,
                IFF(
                    L_ROWS = D_ROWS
                    AND MISMATCHES = 0,
                    ''PASSED'',
                    ''FAILED''
                )
            FROM metrics';

        EXECUTE IMMEDIATE :sql_text;

    END FOR;

    final_result := (
        SELECT *
        FROM ENERGYGRID.PUBLIC.TMP_M9_PARITY_RESULTS
        ORDER BY LEGACY_RELATION
    );

    RETURN TABLE(final_result);

END;
$$;


-- ============================================================
-- 4. Final parity summary
-- Execute in the same Snowflake session as section 3.
-- ============================================================

SELECT
    COUNT(*) AS RELATIONS_CHECKED,
    COUNT_IF(STATUS = 'PASSED') AS PASSED,
    COUNT_IF(STATUS = 'FAILED') AS FAILED,
    SUM(LEGACY_ROWS) AS TOTAL_LEGACY_ROWS,
    SUM(DBT_ROWS) AS TOTAL_DBT_ROWS,
    SUM(MISMATCHED_ROW_GROUPS) AS TOTAL_MISMATCHES,
    IFF(
        COUNT(*) = 13
        AND COUNT_IF(STATUS = 'PASSED') = 13
        AND SUM(MISMATCHED_ROW_GROUPS) = 0,
        'PASSED',
        'FAILED'
    ) AS FINAL_STATUS
FROM ENERGYGRID.PUBLIC.TMP_M9_PARITY_RESULTS;


-- ============================================================
-- Expected results for the validated transfer:
--
-- RELATIONS_CHECKED : 13
-- PASSED            : 13
-- FAILED            : 0
-- TOTAL_LEGACY_ROWS : 10656885
-- TOTAL_DBT_ROWS    : 10656885
-- TOTAL_MISMATCHES  : 0
-- FINAL_STATUS      : PASSED
--
-- End of Milestone 9 legacy parity validation.
-- ============================================================
