{% set datasets = [
    ['region_observations', 'stg_eia_bulk_region_observations'],
    ['fuel_observations', 'stg_eia_bulk_fuel_observations'],
    ['hourly_analytics', 'stg_eia_bulk_hourly_analytics'],
    ['weather_hourly', 'stg_weather_hourly']
] %}

WITH reconciliation AS (

    {% for dataset in datasets %}

    SELECT
        '{{ dataset[0] }}' AS dataset,

        (
            SELECT COUNT(*)
            FROM {{ source('landing', dataset[0]) }}
        ) AS source_records,

        (
            SELECT COUNT(*)
            FROM {{ ref(dataset[1]) }}
        ) AS staging_records

    {% if not loop.last %}
    UNION ALL
    {% endif %}

    {% endfor %}

)

SELECT *
FROM reconciliation
WHERE source_records <> staging_records
