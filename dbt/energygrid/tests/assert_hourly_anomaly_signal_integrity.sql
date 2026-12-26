{{ config(
    tags=['milestone_10', 'anomaly_signals']
) }}

WITH signal_records AS (

    SELECT

        *,

        COUNT(*) OVER (

            PARTITION BY
                BALANCING_AUTHORITY_KEY,
                HOUR_KEY

        ) AS SIGNAL_KEY_RECORDS

    FROM {{ ref('int_hourly_anomaly_signals') }}

),

source_keys AS (

    SELECT

        BALANCING_AUTHORITY_KEY,
        HOUR_KEY

    FROM {{ ref('int_hourly_analytical_context') }}

)

SELECT

    COALESCE(
        s.BALANCING_AUTHORITY_KEY,
        h.BALANCING_AUTHORITY_KEY
    ) AS BALANCING_AUTHORITY_KEY,

    COALESCE(
        s.HOUR_KEY,
        h.HOUR_KEY
    ) AS HOUR_KEY,

    s.STATISTICAL_SEVERITY,
    s.RAMP_SEVERITY,
    s.FORECAST_SEVERITY,
    s.GRID_BALANCE_SEVERITY

FROM source_keys h

FULL OUTER JOIN signal_records s

    ON h.BALANCING_AUTHORITY_KEY =
        s.BALANCING_AUTHORITY_KEY

    AND h.HOUR_KEY = s.HOUR_KEY

WHERE

    h.HOUR_KEY IS NULL

    OR s.HOUR_KEY IS NULL

    OR s.SIGNAL_KEY_RECORDS <> 1

    OR s.BASELINE_STATUS IS NULL

    OR (

        (s.STATISTICAL_SEVERITY IS NOT NULL)

        IS DISTINCT FROM

        s.IS_STATISTICAL_ANOMALY_ELIGIBLE

    )

    OR (

        (s.RAMP_SEVERITY IS NOT NULL)

        IS DISTINCT FROM

        s.IS_RAMP_ELIGIBLE

    )

    OR (

        (s.FORECAST_SEVERITY IS NOT NULL)

        IS DISTINCT FROM

        s.IS_PERCENTAGE_FORECAST_ERROR_ELIGIBLE

    )

    OR (

        (s.GRID_BALANCE_SEVERITY IS NOT NULL)

        IS DISTINCT FROM

        s.IS_GRID_BALANCE_ELIGIBLE

    )

    OR s.FORECAST_ERROR_MW IS DISTINCT FROM

        CASE

            WHEN s.IS_ABSOLUTE_FORECAST_ERROR_ELIGIBLE

                THEN s.DEMAND_MW -
                    s.DEMAND_FORECAST_MW

        END

    OR s.FORECAST_BIAS_MW IS DISTINCT FROM
        -s.FORECAST_ERROR_MW

    OR s.ABSOLUTE_FORECAST_ERROR_MW
        IS DISTINCT FROM
        ABS(s.FORECAST_ERROR_MW)

    OR s.RAMP_MW IS DISTINCT FROM

        CASE

            WHEN s.IS_RAMP_ELIGIBLE

                THEN s.DEMAND_MW -
                    s.PREVIOUS_DEMAND_MW

        END

    OR s.GRID_RESIDUAL_MW IS DISTINCT FROM

        CASE

            WHEN s.IS_GRID_BALANCE_ELIGIBLE

                THEN s.REGIONAL_NET_GENERATION_MW -
                    s.TOTAL_INTERCHANGE_MW -
                    s.DEMAND_MW

        END
