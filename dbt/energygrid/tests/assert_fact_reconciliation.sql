{% set transfer_run_id = get_transfer_run_id() %}

{% set datasets = [
    ['region', 'fct_region_observations', 'MEASUREMENT_KEY'],
    ['fuel', 'fct_fuel_observations', 'MEASUREMENT_KEY'],
    ['hourly_analytics', 'fct_hourly_analytics', none],
    ['weather', 'fct_weather_hourly', 'WEATHER_STATION_KEY']
] %}

WITH fact_counts AS (

    {% for dataset in datasets %}

    SELECT
        '{{ dataset[0] }}' AS dataset,

        COUNT(*) AS actual_records,

        COALESCE(COUNT_IF(
            TRANSFER_RUN_ID IS NULL
            OR TRANSFER_RUN_ID <> '{{ transfer_run_id }}'
        ), 0) AS invalid_transfer_records,

        COALESCE(COUNT_IF(
            BALANCING_AUTHORITY_KEY IS NULL
            OR HOUR_KEY IS NULL

            {% if dataset[2] is not none %}
            OR {{ dataset[2] }} IS NULL
            {% endif %}

        ), 0) AS missing_dimension_keys

    FROM {{ ref(dataset[1]) }}

    {% if not loop.last %}
    UNION ALL
    {% endif %}

    {% endfor %}

),

audit_counts AS (

    SELECT
        DATASET,
        EXPECTED_RECORDS,
        LOADED_RECORDS,
        STATUS

    FROM {{ source('audit', 'ingestion_reconciliation') }}

    WHERE TRANSFER_RUN_ID = '{{ transfer_run_id }}'

)

SELECT
    f.dataset,
    f.actual_records,
    a.expected_records,
    a.loaded_records,
    a.status,
    f.invalid_transfer_records,
    f.missing_dimension_keys

FROM fact_counts f

LEFT JOIN audit_counts a
    ON f.dataset = a.dataset

WHERE a.expected_records IS NULL
   OR a.loaded_records IS NULL
   OR a.status IS NULL
   OR a.status <> 'PASSED'
   OR f.actual_records <> a.expected_records
   OR f.actual_records <> a.loaded_records
   OR f.invalid_transfer_records <> 0
   OR f.missing_dimension_keys <> 0
