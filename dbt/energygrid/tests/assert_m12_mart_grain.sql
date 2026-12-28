{{ config(tags=['m12_incremental']) }}

select
    'daily_electricity' as dataset,
    observation_date,
    count(*) as duplicates

from {{ ref('mart_m12_daily_electricity') }}

group by observation_date, balancing_authority

having count(*) > 1

union all

select
    'daily_fuel_generation',
    observation_date,
    count(*)

from {{ ref('mart_m12_daily_fuel_generation') }}

group by
    observation_date,
    balancing_authority,
    fuel_type,
    value_unit

having count(*) > 1

union all

select
    'daily_weather',
    observation_date,
    count(*)

from {{ ref('mart_m12_daily_weather') }}

group by observation_date, station

having count(*) > 1
