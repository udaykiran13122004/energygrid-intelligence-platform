{{ config(
    materialized='view',
    tags=['milestone_10', 'weather_analytics']
) }}

WITH eligible AS (

    SELECT *
    FROM {{ ref('int_weather_demand_features') }}
    WHERE IS_WEATHER_DEMAND_ELIGIBLE

),

band_metrics AS (

    SELECT
        BALANCING_AUTHORITY_KEY,
        BALANCING_AUTHORITY,
        WEATHER_STATION_KEY,
        STATION,
        SOURCE_TRANSFER_RUN_ID,
        ANALYTICAL_RULE_VERSION,
        WEATHER_FEATURE_VERSION,

        BAND_LOWER_C,
        BAND_UPPER_C,

        COUNT(*) AS OBSERVATION_PAIRS,

        COUNT(DISTINCT GRID_DATE_UTC)
            AS OBSERVATION_DAYS,

        AVG(AVG_TEMPERATURE_C)
            AS MEAN_TEMPERATURE_C,

        AVG(DEMAND_MW) AS MEAN_DEMAND_MW,

        MEDIAN(DEMAND_MW) AS MEDIAN_DEMAND_MW,

        MIN(DEMAND_MW) AS MIN_DEMAND_MW,

        MAX(DEMAND_MW) AS MAX_DEMAND_MW,

        STDDEV_SAMP(DEMAND_MW)
            AS DEMAND_STDDEV_MW

    FROM eligible

    GROUP BY ALL

)

SELECT

    SHA2(
        CONCAT_WS(
            '|',
            BALANCING_AUTHORITY_KEY,
            WEATHER_STATION_KEY,
            SOURCE_TRANSFER_RUN_ID,
            ANALYTICAL_RULE_VERSION,
            WEATHER_FEATURE_VERSION,
            BAND_LOWER_C::VARCHAR
        ),
        256
    ) AS WEATHER_BAND_KEY,

    *,

    CASE

        WHEN OBSERVATION_PAIRS >= 24
            AND OBSERVATION_DAYS >= 5

            THEN 'SUFFICIENT_SAMPLE'

        ELSE 'LIMITED_SAMPLE'

    END AS SAMPLE_STATUS,

    '1.0.0' AS TEMPERATURE_BAND_VERSION

FROM band_metrics
