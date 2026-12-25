{% set transfer_run_id = get_transfer_run_id() %}

{% set datasets = [
    ['region', 'int_region_observations'],
    ['fuel', 'int_fuel_observations'],
    ['hourly_analytics', 'int_hourly_analytics'],
    ['weather', 'int_weather_hourly']
] %}

WITH actual_counts AS (

    {% for dataset in datasets %}

    SELECT
        '{{ dataset[0] }}' AS dataset,
        COUNT(*) AS actual_records,

        COALESCE(COUNT_IF(
            TRANSFER_RUN_ID IS NULL
            OR TRANSFER_RUN_ID <> '{{ transfer_run_id }}'
        ), 0) AS invalid_transfer_records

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

),

reconciliation AS (

    SELECT
        a.dataset,
        a.actual_records,
        b.expected_records,
        b.loaded_records,
        b.status,
        a.invalid_transfer_records

    FROM actual_counts a

    LEFT JOIN audit_counts b
        ON a.dataset = b.dataset

)

SELECT *
FROM reconciliation
WHERE expected_records IS NULL
   OR loaded_records IS NULL
   OR status IS NULL
   OR status <> 'PASSED'
   OR actual_records <> expected_records
   OR actual_records <> loaded_records
   OR invalid_transfer_records <> 0
