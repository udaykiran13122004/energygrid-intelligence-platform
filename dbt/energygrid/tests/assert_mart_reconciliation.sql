WITH hourly_fact AS (

    SELECT
        COUNT(*) AS observed_hours,
        COUNT(DEMAND_MW) AS valid_demand_hours,
        COUNT(ABSOLUTE_FORECAST_ERROR_MW)
            AS paired_forecast_hours,
        COUNT(ABSOLUTE_PERCENTAGE_ERROR_PCT)
            AS mape_eligible_hours

    FROM {{ ref('fct_hourly_analytics') }}

),

fuel_fact AS (

    SELECT
        COUNT(*) AS reported_observations,
        COUNT(VALUE_MW) AS numeric_observations,
        COALESCE(COUNT_IF(VALUE_MW < 0), 0)
            AS negative_observations

    FROM {{ ref('fct_fuel_observations') }}

),

weather_fact AS (

    SELECT COUNT(*) AS valid_pairs

    FROM {{ ref('fct_hourly_analytics') }} g

    JOIN {{ ref('fct_weather_hourly') }} w
        ON g.WEATHER_STATION_KEY = w.WEATHER_STATION_KEY
        AND g.HOUR_KEY = w.HOUR_KEY
        AND g.BALANCING_AUTHORITY_KEY =
            w.BALANCING_AUTHORITY_KEY

    WHERE g.DEMAND_MW IS NOT NULL
      AND w.AVG_TEMPERATURE_C IS NOT NULL

),

reconciliation AS (

    SELECT
        'grid_observed_hours' AS check_name,
        SUM(OBSERVED_HOURS) AS actual_count,
        (SELECT observed_hours FROM hourly_fact)
            AS expected_count

    FROM {{ ref('mart_grid_reliability') }}

    UNION ALL

    SELECT
        'daily_valid_demand_hours',
        SUM(VALID_DEMAND_HOURS),
        (SELECT valid_demand_hours FROM hourly_fact)

    FROM {{ ref('mart_daily_demand') }}

    UNION ALL

    SELECT
        'forecast_observed_hours',
        SUM(OBSERVED_HOURS),
        (SELECT observed_hours FROM hourly_fact)

    FROM {{ ref('mart_forecast_accuracy') }}

    UNION ALL

    SELECT
        'forecast_paired_hours',
        SUM(PAIRED_FORECAST_HOURS),
        (SELECT paired_forecast_hours FROM hourly_fact)

    FROM {{ ref('mart_forecast_accuracy') }}

    UNION ALL

    SELECT
        'forecast_mape_eligible_hours',
        SUM(MAPE_ELIGIBLE_HOURS),
        (SELECT mape_eligible_hours FROM hourly_fact)

    FROM {{ ref('mart_forecast_accuracy') }}

    UNION ALL

    SELECT
        'fuel_reported_observations',
        SUM(REPORTED_OBSERVATIONS),
        (SELECT reported_observations FROM fuel_fact)

    FROM {{ ref('mart_fuel_generation') }}

    UNION ALL

    SELECT
        'fuel_numeric_observations',
        SUM(NUMERIC_OBSERVATIONS),
        (SELECT numeric_observations FROM fuel_fact)

    FROM {{ ref('mart_fuel_generation') }}

    UNION ALL

    SELECT
        'fuel_negative_observations',
        SUM(NEGATIVE_OBSERVATIONS),
        (SELECT negative_observations FROM fuel_fact)

    FROM {{ ref('mart_fuel_generation') }}

    UNION ALL

    SELECT
        'weather_demand_pairs',
        COUNT(*),
        (SELECT valid_pairs FROM weather_fact)

    FROM {{ ref('mart_weather_demand') }}

)

SELECT *
FROM reconciliation
WHERE actual_count IS DISTINCT FROM expected_count
