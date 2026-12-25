{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key=[
            'transfer_run_id',
            'balancing_authority',
            'hour_ending_utc'
        ],
        on_schema_change='fail',
        full_refresh=false,
        schema='history'
    )
}}

SELECT *
FROM {{ ref('int_hourly_analytics') }}
WHERE TRANSFER_RUN_ID = '{{ get_transfer_run_id() }}'
