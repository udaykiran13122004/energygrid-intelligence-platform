{{ config(
    materialized='view',
    tags=['m12_incremental']
) }}

select

    observation_date,
    balancing_authority,

    count(*) as observed_hours,

    count(demand_mwh) as valid_demand_hours,

    count(forecast_mwh) as valid_forecast_hours,

    count_if(
        demand_mwh is not null
        and forecast_mwh is not null
    ) as paired_forecast_hours,

    sum(demand_mwh) as reported_demand_mwh,

    sum(forecast_mwh) as reported_forecast_mwh,

    sum(net_generation_mwh) as reported_generation_mwh,

    sum(total_interchange_mwh) as reported_interchange_mwh,

    avg(absolute_forecast_error_mwh)
        as mean_absolute_forecast_error_mwh,

    max(demand_mwh) as peak_hourly_demand_mwh

from {{ ref('stg_m12_hourly_electricity') }}

group by
    observation_date,
    balancing_authority
