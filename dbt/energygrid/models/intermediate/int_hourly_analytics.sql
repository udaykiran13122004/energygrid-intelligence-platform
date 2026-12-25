SELECT *
FROM {{ ref('stg_eia_bulk_hourly_analytics') }}
WHERE TRANSFER_RUN_ID = '{{ get_transfer_run_id() }}'
