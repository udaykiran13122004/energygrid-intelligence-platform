{% set transfer_run_id = get_transfer_run_id() %}

WITH hour_bounds AS (

    SELECT
        COUNT(*) AS actual_hours,
        DATEDIFF(
            'HOUR',
            MIN(HOUR_START_UTC),
            MAX(HOUR_ENDING_UTC)
        ) AS expected_hours

    FROM {{ ref('dim_utc_hour') }}

),

hour_sequence AS (

    SELECT
        HOUR_START_UTC,
        HOUR_ENDING_UTC,

        LAG(HOUR_ENDING_UTC) OVER (
            ORDER BY HOUR_START_UTC
        ) AS previous_hour_ending

    FROM {{ ref('dim_utc_hour') }}

),

violations AS (

    SELECT
        'utc_hour_count_mismatch' AS check_name,
        COUNT(*) AS failure_count

    FROM hour_bounds

    WHERE actual_hours = 0
       OR actual_hours <> expected_hours

    UNION ALL

    SELECT
        'utc_hour_sequence_violation',
        COUNT(*)

    FROM hour_sequence

    WHERE HOUR_ENDING_UTC <>
          DATEADD('HOUR', 1, HOUR_START_UTC)

       OR (
           previous_hour_ending IS NOT NULL
           AND previous_hour_ending <> HOUR_START_UTC
       )

    UNION ALL

    SELECT
        'orphan_weather_station',
        COUNT(*)

    FROM {{ ref('dim_weather_station') }} w

    LEFT JOIN {{ ref('dim_balancing_authority') }} b
        ON w.BALANCING_AUTHORITY_KEY =
           b.BALANCING_AUTHORITY_KEY

    WHERE b.BALANCING_AUTHORITY_KEY IS NULL

    {% for model in [
        'dim_balancing_authority',
        'dim_utc_hour',
        'dim_measurement',
        'dim_weather_station'
    ] %}

    UNION ALL

    SELECT
        '{{ model }}_invalid_transfer',
        COUNT(*)

    FROM {{ ref(model) }}

    WHERE SOURCE_TRANSFER_RUN_ID IS NULL
       OR SOURCE_TRANSFER_RUN_ID <>
          '{{ transfer_run_id }}'

    {% endfor %}

)

SELECT *
FROM violations
WHERE failure_count > 0
