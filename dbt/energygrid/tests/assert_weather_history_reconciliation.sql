{% set transfer_run_id = get_transfer_run_id() %}

WITH history_counts AS (

    SELECT
        COUNT(*) AS actual_records

    FROM {{ ref('hist_weather_hourly') }}

    WHERE TRANSFER_RUN_ID = '{{ transfer_run_id }}'

),

audit_counts AS (

    SELECT
        COUNT(*) AS audit_rows,
        MAX(EXPECTED_RECORDS) AS expected_records,
        MAX(LOADED_RECORDS) AS loaded_records,
        MAX(STATUS) AS audit_status

    FROM {{ source('audit', 'ingestion_reconciliation') }}

    WHERE TRANSFER_RUN_ID = '{{ transfer_run_id }}'
      AND DATASET = 'weather'

)

SELECT
    h.actual_records,
    a.audit_rows,
    a.expected_records,
    a.loaded_records,
    a.audit_status

FROM history_counts h

CROSS JOIN audit_counts a

WHERE a.audit_rows <> 1
   OR a.audit_status IS DISTINCT FROM 'PASSED'
   OR h.actual_records IS DISTINCT FROM a.expected_records
   OR h.actual_records IS DISTINCT FROM a.loaded_records
