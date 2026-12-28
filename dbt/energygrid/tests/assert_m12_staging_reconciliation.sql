{{ config(tags=['m12_incremental']) }}


select
    'fuel_observations' as dataset,
    'MISSING_OR_CHANGED_RECORD' as issue

from (
    select * from {{ source('m12_core', 'fuel_observations') }}
    minus
    select * from {{ ref('stg_m12_fuel_observations') }}
) difference

union all

select
    'fuel_observations' as dataset,
    'UNEXPECTED_RECORD' as issue

from (
    select * from {{ ref('stg_m12_fuel_observations') }}
    minus
    select * from {{ source('m12_core', 'fuel_observations') }}
) difference

union all

select
    'fuel_observations' as dataset,
    'RECORD_COUNT_MISMATCH' as issue

from (
    select count(*) as n from {{ source('m12_core', 'fuel_observations') }}
) s

cross join (
    select count(*) as n from {{ ref('stg_m12_fuel_observations') }}
) m

where s.n <> m.n

union all

select
    'region_observations' as dataset,
    'MISSING_OR_CHANGED_RECORD' as issue

from (
    select * from {{ source('m12_core', 'region_observations') }}
    minus
    select * from {{ ref('stg_m12_region_observations') }}
) difference

union all

select
    'region_observations' as dataset,
    'UNEXPECTED_RECORD' as issue

from (
    select * from {{ ref('stg_m12_region_observations') }}
    minus
    select * from {{ source('m12_core', 'region_observations') }}
) difference

union all

select
    'region_observations' as dataset,
    'RECORD_COUNT_MISMATCH' as issue

from (
    select count(*) as n from {{ source('m12_core', 'region_observations') }}
) s

cross join (
    select count(*) as n from {{ ref('stg_m12_region_observations') }}
) m

where s.n <> m.n

union all

select
    'weather_observations' as dataset,
    'MISSING_OR_CHANGED_RECORD' as issue

from (
    select * from {{ source('m12_core', 'weather_observations') }}
    minus
    select * from {{ ref('stg_m12_weather_observations') }}
) difference

union all

select
    'weather_observations' as dataset,
    'UNEXPECTED_RECORD' as issue

from (
    select * from {{ ref('stg_m12_weather_observations') }}
    minus
    select * from {{ source('m12_core', 'weather_observations') }}
) difference

union all

select
    'weather_observations' as dataset,
    'RECORD_COUNT_MISMATCH' as issue

from (
    select count(*) as n from {{ source('m12_core', 'weather_observations') }}
) s

cross join (
    select count(*) as n from {{ ref('stg_m12_weather_observations') }}
) m

where s.n <> m.n

union all

select
    'hourly_electricity' as dataset,
    'MISSING_OR_CHANGED_RECORD' as issue

from (
    select * from {{ source('m12_core', 'hourly_electricity') }}
    minus
    select * from {{ ref('stg_m12_hourly_electricity') }}
) difference

union all

select
    'hourly_electricity' as dataset,
    'UNEXPECTED_RECORD' as issue

from (
    select * from {{ ref('stg_m12_hourly_electricity') }}
    minus
    select * from {{ source('m12_core', 'hourly_electricity') }}
) difference

union all

select
    'hourly_electricity' as dataset,
    'RECORD_COUNT_MISMATCH' as issue

from (
    select count(*) as n from {{ source('m12_core', 'hourly_electricity') }}
) s

cross join (
    select count(*) as n from {{ ref('stg_m12_hourly_electricity') }}
) m

where s.n <> m.n

union all

select
    'hourly_weather' as dataset,
    'MISSING_OR_CHANGED_RECORD' as issue

from (
    select * from {{ source('m12_core', 'hourly_weather') }}
    minus
    select * from {{ ref('stg_m12_hourly_weather') }}
) difference

union all

select
    'hourly_weather' as dataset,
    'UNEXPECTED_RECORD' as issue

from (
    select * from {{ ref('stg_m12_hourly_weather') }}
    minus
    select * from {{ source('m12_core', 'hourly_weather') }}
) difference

union all

select
    'hourly_weather' as dataset,
    'RECORD_COUNT_MISMATCH' as issue

from (
    select count(*) as n from {{ source('m12_core', 'hourly_weather') }}
) s

cross join (
    select count(*) as n from {{ ref('stg_m12_hourly_weather') }}
) m

where s.n <> m.n
