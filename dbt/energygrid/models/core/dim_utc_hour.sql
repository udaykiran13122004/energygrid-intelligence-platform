WITH observed_hours AS (

    SELECT HOUR_START_UTC, HOUR_ENDING_UTC
    FROM {{ ref('int_region_observations') }}

    UNION ALL

    SELECT HOUR_START_UTC, HOUR_ENDING_UTC
    FROM {{ ref('int_fuel_observations') }}

    UNION ALL

    SELECT HOUR_START_UTC, HOUR_ENDING_UTC
    FROM {{ ref('int_hourly_analytics') }}

    UNION ALL

    SELECT HOUR_START_UTC, HOUR_ENDING_UTC
    FROM {{ ref('int_weather_hourly') }}

),

bounds AS (

    SELECT
        MIN(HOUR_START_UTC) AS FIRST_HOUR,
        MAX(HOUR_ENDING_UTC) AS LAST_HOUR
    FROM observed_hours

),

hour_series AS (

    SELECT
        DATEADD(
            'HOUR',
            f.VALUE::INTEGER,
            b.FIRST_HOUR
        )::TIMESTAMP_NTZ(6) AS HOUR_START_UTC

    FROM bounds b,

    LATERAL FLATTEN(
        INPUT => ARRAY_GENERATE_RANGE(
            0,
            DATEDIFF(
                'HOUR',
                b.FIRST_HOUR,
                b.LAST_HOUR
            )
        )
    ) f

)

SELECT
    TO_CHAR(HOUR_START_UTC, 'YYYYMMDDHH24')
        ::NUMBER(10,0) AS HOUR_KEY,

    HOUR_START_UTC,

    DATEADD('HOUR', 1, HOUR_START_UTC)
        AS HOUR_ENDING_UTC,

    HOUR_START_UTC::DATE AS CALENDAR_DATE,

    YEAR(HOUR_START_UTC) AS CALENDAR_YEAR,
    QUARTER(HOUR_START_UTC) AS CALENDAR_QUARTER,
    MONTH(HOUR_START_UTC) AS CALENDAR_MONTH,
    DAY(HOUR_START_UTC) AS DAY_OF_MONTH,
    HOUR(HOUR_START_UTC) AS HOUR_OF_DAY,

    DAYOFWEEKISO(HOUR_START_UTC) AS ISO_DAY_OF_WEEK,
    WEEKISO(HOUR_START_UTC) AS ISO_WEEK,
    YEAROFWEEKISO(HOUR_START_UTC) AS ISO_WEEK_YEAR,

    DAYNAME(HOUR_START_UTC) AS DAY_NAME,
    MONTHNAME(HOUR_START_UTC) AS MONTH_NAME,

    DAYOFWEEKISO(HOUR_START_UTC) IN (6, 7)
        AS IS_WEEKEND,

    '{{ get_transfer_run_id() }}'
        AS SOURCE_TRANSFER_RUN_ID

FROM hour_series
