{{ config(
    materialized='view',
    tags=['m12_incremental']
) }}

select

    observation_date,
    balancing_authority,
    fuel_type,
    value_unit,

    count(*) as fuel_observation_count,

    count(generation_mwh)
        as valid_generation_observations,

    coalesce(count_if(generation_mwh < 0), 0)
        as negative_generation_observations,

    sum(generation_mwh)
        as reported_fuel_generation_mwh,

    min(generation_mwh)
        as minimum_hourly_generation_mwh,

    max(generation_mwh)
        as maximum_hourly_generation_mwh

from {{ ref('stg_m12_fuel_observations') }}

group by
    observation_date,
    balancing_authority,
    fuel_type,
    value_unit
