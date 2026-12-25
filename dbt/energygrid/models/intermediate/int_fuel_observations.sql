SELECT *
FROM {{ ref('stg_eia_bulk_fuel_observations') }}
WHERE TRANSFER_RUN_ID = '{{ get_transfer_run_id() }}'
