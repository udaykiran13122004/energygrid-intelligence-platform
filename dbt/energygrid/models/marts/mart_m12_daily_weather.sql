{{ config(
    materialized='view',
    tags=['m12_incremental']
) }}

select

    observation_date,
    station,

    count(*) as weather_observation_count,

    count(temperature_f)
        as valid_temperature_observations,

    count(wind_speed_knots)
        as valid_wind_observations,

    avg(temperature_f)
        as average_temperature_f,

    min(temperature_f)
        as minimum_temperature_f,

    max(temperature_f)
        as maximum_temperature_f,

    avg(relative_humidity_pct)
        as average_relative_humidity_pct,

    avg(wind_speed_knots)
        as average_wind_speed_knots

from {{ ref('stg_m12_weather_observations') }}

group by
    observation_date,
    station
