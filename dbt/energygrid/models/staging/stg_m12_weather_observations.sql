{{ config(
    materialized='view',
    tags=['m12_incremental']
) }}

select c.*

from {{ source('m12_core', 'weather_observations') }} c

where exists (

    select 1

    from {{ source('m12_audit', 'transfer_runs') }} r

    join {{ source(
        'm12_audit',
        'transfer_dataset_reconciliation'
    ) }} d

      on d.transfer_run_id = r.transfer_run_id

    where r.transfer_run_id = c.source_run_id
      and r.source_run_id = c.source_run_id
      and r.batch_key = c.batch_key

      and r.source_manifest_sha256 =
          c.source_manifest_sha256

      and r.validation_status = 'PASSED'
      and d.validation_status = 'PASSED'

      and d.dataset = 'weather_observations'

      and d.expected_records = d.loaded_records
      and d.loaded_records = d.staged_records

      and endswith(
          c.transfer_file_name,
          r.transfer_run_id || '/' ||
          d.relative_file_path
      )
)
