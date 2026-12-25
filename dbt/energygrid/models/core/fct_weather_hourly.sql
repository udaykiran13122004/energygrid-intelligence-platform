SELECT
    s.*,
    b.BALANCING_AUTHORITY_KEY,
    h.HOUR_KEY,
    w.WEATHER_STATION_KEY

FROM {{ ref('int_weather_hourly') }} s

LEFT JOIN {{ ref('dim_balancing_authority') }} b
    ON s.BALANCING_AUTHORITY = b.BALANCING_AUTHORITY

LEFT JOIN {{ ref('dim_utc_hour') }} h
    ON s.HOUR_START_UTC = h.HOUR_START_UTC

LEFT JOIN {{ ref('dim_weather_station') }} w
    ON s.STATION = w.STATION
    AND s.BALANCING_AUTHORITY = w.BALANCING_AUTHORITY
    AND s.MAPPING_TYPE = w.MAPPING_TYPE
