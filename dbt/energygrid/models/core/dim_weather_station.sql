SELECT DISTINCT

    SHA2(
        TO_JSON(ARRAY_CONSTRUCT(
            STATION,
            BALANCING_AUTHORITY
        )),
        256
    ) AS WEATHER_STATION_KEY,

    STATION,

    SHA2(BALANCING_AUTHORITY, 256)
        AS BALANCING_AUTHORITY_KEY,

    BALANCING_AUTHORITY,

    MAPPING_TYPE,

    '{{ get_transfer_run_id() }}'
        AS SOURCE_TRANSFER_RUN_ID

FROM {{ ref('int_weather_hourly') }}
