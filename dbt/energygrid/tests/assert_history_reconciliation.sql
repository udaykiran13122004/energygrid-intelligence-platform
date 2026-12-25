{% set transfer_run_id = get_transfer_run_id() %}

{% set datasets = [
    ['region', 'hist_region_observations'],
    ['fuel', 'hist_fuel_observations'],
    ['hourly_analytics', 'hist_hourly_analytics'],
    ['weather', 'hist_weather_hourly']
] %}

WITH history_counts AS (

    {% for dataset in datasets %}

    SELECT
        '{{ dataset[0] }}' AS dataset,
        COUNT(*) AS actual_records

    FROM {{ ref(dataset[1]) }}

    WHERE TRANSFER_RUN_ID = '{{ transfer_run_id }}'

    {% if not loop.last %}
    UNION ALL
    {% endif %}

    {% endfor %}

),

audit_counts AS (

    SELECT
        DATASET,
        COUNT(*) AS audit_rows,
        MAX(EXPECTED_RECORDS) AS expected_records,
        MAX(LOADED_RECORDS) AS loaded_records,
        MAX(STATUS) AS audit_status

    FROM {{ source('audit', 'ingestion_reconciliation') }}

    WHERE TRANSFER_RUN_ID = '{{ transfer_run_id }}'

    GROUP BY DATASET

)

SELECT
    h.dataset,
    h.actual_records,
    a.audit_rows,
    a.expected_records,
    a.loaded_records,
    a.audit_status

FROM history_counts h

LEFT JOIN audit_counts a
    ON h.dataset = a.dataset

WHERE a.audit_rows IS DISTINCT FROM 1
   OR a.audit_status IS DISTINCT FROM 'PASSED'
   OR h.actual_records IS DISTINCT FROM a.expected_records
   OR h.actual_records IS DISTINCT FROM a.loaded_records
