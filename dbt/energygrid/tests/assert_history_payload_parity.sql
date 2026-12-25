{% set transfer_run_id = get_transfer_run_id() %}

{% set datasets = [
    ['region', 'int_region_observations', 'hist_region_observations'],
    ['fuel', 'int_fuel_observations', 'hist_fuel_observations'],
    ['hourly_analytics', 'int_hourly_analytics', 'hist_hourly_analytics'],
    ['weather', 'int_weather_hourly', 'hist_weather_hourly']
] %}

WITH

{% for dataset in datasets %}

{{ dataset[0] }}_missing AS (

    SELECT *
    FROM {{ ref(dataset[1]) }}
    WHERE TRANSFER_RUN_ID = '{{ transfer_run_id }}'

    MINUS

    SELECT *
    FROM {{ ref(dataset[2]) }}
    WHERE TRANSFER_RUN_ID = '{{ transfer_run_id }}'

),

{{ dataset[0] }}_unexpected AS (

    SELECT *
    FROM {{ ref(dataset[2]) }}
    WHERE TRANSFER_RUN_ID = '{{ transfer_run_id }}'

    MINUS

    SELECT *
    FROM {{ ref(dataset[1]) }}
    WHERE TRANSFER_RUN_ID = '{{ transfer_run_id }}'

),

{% endfor %}

violations AS (

    {% for dataset in datasets %}

    SELECT
        '{{ dataset[0] }}' AS dataset,
        'missing_or_changed_records' AS check_name,
        COUNT(*) AS failure_count

    FROM {{ dataset[0] }}_missing

    UNION ALL

    SELECT
        '{{ dataset[0] }}',
        'unexpected_or_changed_records',
        COUNT(*)

    FROM {{ dataset[0] }}_unexpected

    {% if not loop.last %}
    UNION ALL
    {% endif %}

    {% endfor %}

)

SELECT *
FROM violations
WHERE failure_count > 0
