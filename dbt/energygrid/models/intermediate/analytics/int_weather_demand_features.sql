{{ config(
    materialized='view',
    tags=['milestone_10', 'weather_demand']
) }}

WITH weather_context AS (

    SELECT

        BALANCING_AUTHORITY_KEY,
        BALANCING_AUTHORITY,

        SOURCE_REGION,

        HOUR_KEY,
        HOUR_START_UTC,
        HOUR_ENDING_UTC,

        GRID_DATE_UTC,
        GRID_MONTH_UTC,

        HOUR_OF_DAY_UTC,
        DAY_OF_WEEK_ISO,

        WEATHER_STATION_KEY,

        MATCHED_WEATHER_STATION
            AS STATION,

        WEATHER_MAPPING_TYPE,

        AVG_TEMPERATURE_C,
        AVG_RELATIVE_HUMIDITY_PCT,
        AVG_WIND_SPEED_MPS,

        WEATHER_OBSERVATION_COUNT,

        DEMAND_MW,

        WEATHER_CONTEXT_STATUS,

        IS_WEATHER_DEMAND_ELIGIBLE,

        SOURCE_TRANSFER_RUN_ID,

        ANALYTICAL_RULE_VERSION

    FROM {{ ref('int_hourly_analytical_context') }}

    WHERE WEATHER_CONTEXT_STATUS <>
        'WEATHER_UNAVAILABLE'

),

temperature_features AS (

    SELECT

        *,

        18.0 AS BASE_TEMPERATURE_C,

        5.0 AS TEMPERATURE_BAND_WIDTH_C,

        CASE

            WHEN AVG_TEMPERATURE_C IS NOT NULL

                THEN FLOOR(

                    AVG_TEMPERATURE_C / 5.0

                ) * 5.0

        END AS BAND_LOWER_C,

        CASE

            WHEN AVG_TEMPERATURE_C IS NOT NULL

                THEN GREATEST(

                    18.0 - AVG_TEMPERATURE_C,

                    0

                )

        END AS HEATING_DEGREE_HOURS,

        CASE

            WHEN AVG_TEMPERATURE_C IS NOT NULL

                THEN GREATEST(

                    AVG_TEMPERATURE_C - 18.0,

                    0

                )

        END AS COOLING_DEGREE_HOURS

    FROM weather_context

)

SELECT

    SHA2(

        TO_JSON(

            ARRAY_CONSTRUCT(

                BALANCING_AUTHORITY_KEY,

                HOUR_KEY,

                WEATHER_STATION_KEY

            )

        ),

        256

    ) AS WEATHER_FEATURE_KEY,

    *,

    BAND_LOWER_C +
        TEMPERATURE_BAND_WIDTH_C
            AS BAND_UPPER_C,

    CASE

        WHEN AVG_TEMPERATURE_C IS NULL

            THEN 'TEMPERATURE_UNAVAILABLE'

        WHEN AVG_TEMPERATURE_C < BASE_TEMPERATURE_C

            THEN 'HEATING'

        WHEN AVG_TEMPERATURE_C > BASE_TEMPERATURE_C

            THEN 'COOLING'

        ELSE 'NEUTRAL'

    END AS TEMPERATURE_REGIME,

    DAY_OF_WEEK_ISO IN (6, 7)
        AS IS_WEEKEND_UTC,

    '1.0.0' AS WEATHER_FEATURE_VERSION

FROM temperature_features
