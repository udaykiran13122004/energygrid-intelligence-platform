{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key=[
            'transfer_run_id',
            'observation_id'
        ],
        on_schema_change='fail',
        full_refresh=false,
        schema='history'
    )
}}

SELECT *
FROM {{ ref('int_region_observations') }}
WHERE TRANSFER_RUN_ID = '{{ get_transfer_run_id() }}'
