{{ config(
    tags=['milestone_10', 'weather_demand']
) }}

WITH expected_weather_pairs AS (

    SELECT

        h.BALANCING_AUTHORITY_KEY,

        h.HOUR_KEY,

        h.HOUR_START_UTC,
        h.HOUR_ENDING_UTC,

        w.WEATHER_STATION_KEY,

        w.STATION,

        h.DEMAND_MW,

        w.AVG_TEMPERATURE_C,

        h.TRANSFER_RUN_ID
            AS SOURCE_TRANSFER_RUN_ID

    FROM {{ ref('fct_hourly_analytics') }} h

    INNER JOIN {{ ref('fct_weather_hourly') }} w

        ON h.BALANCING_AUTHORITY_KEY =
            w.BALANCING_AUTHORITY_KEY

        AND h.HOUR_KEY = w.HOUR_KEY

        AND h.WEATHER_STATION_KEY =
            w.WEATHER_STATION_KEY

),

actual_features AS (

    SELECT *

    FROM {{ ref('int_weather_demand_features') }}

)

SELECT

    COALESCE(
        a.BALANCING_AUTHORITY_KEY,
        e.BALANCING_AUTHORITY_KEY
    ) AS BALANCING_AUTHORITY_KEY,

    COALESCE(
        a.HOUR_KEY,
        e.HOUR_KEY
    ) AS HOUR_KEY,

    a.STATION,

    a.AVG_TEMPERATURE_C,

    a.HEATING_DEGREE_HOURS,

    a.COOLING_DEGREE_HOURS

FROM expected_weather_pairs e

FULL OUTER JOIN actual_features a

    ON e.BALANCING_AUTHORITY_KEY =
        a.BALANCING_AUTHORITY_KEY

    AND e.HOUR_KEY =
        a.HOUR_KEY

    AND e.WEATHER_STATION_KEY =
        a.WEATHER_STATION_KEY

WHERE

    e.HOUR_KEY IS NULL

    OR a.HOUR_KEY IS NULL

    OR e.STATION IS DISTINCT FROM a.STATION

    OR e.DEMAND_MW IS DISTINCT FROM a.DEMAND_MW

    OR e.AVG_TEMPERATURE_C IS DISTINCT FROM
        a.AVG_TEMPERATURE_C

    OR e.SOURCE_TRANSFER_RUN_ID IS DISTINCT FROM
        a.SOURCE_TRANSFER_RUN_ID

    OR DATEDIFF(

        SECOND,

        e.HOUR_START_UTC,

        e.HOUR_ENDING_UTC

    ) IS DISTINCT FROM 3600

    OR a.BASE_TEMPERATURE_C IS DISTINCT FROM 18

    OR a.TEMPERATURE_BAND_WIDTH_C IS DISTINCT FROM 5

    OR a.IS_WEATHER_DEMAND_ELIGIBLE
        IS DISTINCT FROM

        COALESCE(

            e.DEMAND_MW > 0

            AND e.AVG_TEMPERATURE_C IS NOT NULL,

            FALSE

        )

    OR a.HEATING_DEGREE_HOURS IS DISTINCT FROM

        CASE

            WHEN e.AVG_TEMPERATURE_C IS NOT NULL

                THEN GREATEST(

                    18.0 - e.AVG_TEMPERATURE_C,

                    0

                )

        END

    OR a.COOLING_DEGREE_HOURS IS DISTINCT FROM

        CASE

            WHEN e.AVG_TEMPERATURE_C IS NOT NULL

                THEN GREATEST(

                    e.AVG_TEMPERATURE_C - 18.0,

                    0

                )

        END

    OR a.BAND_LOWER_C IS DISTINCT FROM

        FLOOR(e.AVG_TEMPERATURE_C / 5.0) * 5.0

    OR a.BAND_UPPER_C IS DISTINCT FROM

        a.BAND_LOWER_C + 5.0

    OR a.TEMPERATURE_REGIME IS DISTINCT FROM

        CASE

            WHEN e.AVG_TEMPERATURE_C IS NULL

                THEN 'TEMPERATURE_UNAVAILABLE'

            WHEN e.AVG_TEMPERATURE_C < 18.0

                THEN 'HEATING'

            WHEN e.AVG_TEMPERATURE_C > 18.0

                THEN 'COOLING'

            ELSE 'NEUTRAL'

        END
