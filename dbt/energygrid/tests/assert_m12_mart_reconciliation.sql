{{ config(tags=['m12_incremental']) }}

with reconciliation as (

    select
        'daily_electricity' as dataset,

        (
            select count(*)
            from {{ ref('stg_m12_hourly_electricity') }}
        ) as source_records,

        (
            select coalesce(sum(observed_hours), 0)
            from {{ ref('mart_m12_daily_electricity') }}
        ) as mart_records

    union all

    select

        'daily_fuel_generation',

        (
            select count(*)
            from {{ ref('stg_m12_fuel_observations') }}
        ),

        (
            select coalesce(sum(fuel_observation_count), 0)
            from {{ ref('mart_m12_daily_fuel_generation') }}
        )

    union all

    select

        'daily_weather',

        (
            select count(*)
            from {{ ref('stg_m12_weather_observations') }}
        ),

        (
            select coalesce(sum(weather_observation_count), 0)
            from {{ ref('mart_m12_daily_weather') }}
        )
)

select *
from reconciliation
where source_records <> mart_records
