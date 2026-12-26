{{ config(
    materialized='view',
    tags=['milestone_10', 'anomaly_signals']
) }}

WITH hourly_context AS (

    SELECT *

    FROM {{ ref('int_hourly_analytical_context') }}

),

historical_baseline AS (

    SELECT *

    FROM {{ ref('int_demand_temporal_baseline') }}

),

analytical_features AS (

    SELECT

        h.*,

        b.HISTORY_OBSERVATIONS,

        b.BASELINE_Q1_MW,
        b.BASELINE_MEDIAN_MW,
        b.BASELINE_Q3_MW,
        b.BASELINE_IQR_MW,

        b.BASELINE_STATUS,

        b.IS_BASELINE_AVAILABLE,

        b.IS_STATISTICAL_ANOMALY_ELIGIBLE,

        b.BASELINE_RULE_VERSION,

        CASE

            WHEN h.IS_RAMP_ELIGIBLE

                THEN h.DEMAND_MW -
                    h.PREVIOUS_DEMAND_MW

        END AS RAMP_MW,

        CASE

            WHEN h.IS_ABSOLUTE_FORECAST_ERROR_ELIGIBLE

                THEN h.DEMAND_MW -
                    h.DEMAND_FORECAST_MW

        END AS FORECAST_ERROR_MW,

        CASE

            WHEN h.IS_ABSOLUTE_FORECAST_ERROR_ELIGIBLE

                THEN h.DEMAND_FORECAST_MW -
                    h.DEMAND_MW

        END AS FORECAST_BIAS_MW,

        CASE

            WHEN h.IS_PERCENTAGE_FORECAST_ERROR_ELIGIBLE

                THEN ABS(

                    h.DEMAND_MW -
                    h.DEMAND_FORECAST_MW

                ) * 100.0 /
                    NULLIF(h.DEMAND_MW, 0)

        END AS ABSOLUTE_PERCENTAGE_ERROR_PCT,

        CASE

            WHEN h.IS_GRID_BALANCE_ELIGIBLE

                THEN h.REGIONAL_NET_GENERATION_MW -
                    h.TOTAL_INTERCHANGE_MW -
                    h.DEMAND_MW

        END AS GRID_RESIDUAL_MW

    FROM hourly_context h

    LEFT JOIN historical_baseline b

        ON h.BALANCING_AUTHORITY_KEY =
            b.BALANCING_AUTHORITY_KEY

        AND h.HOUR_KEY = b.HOUR_KEY

        AND h.SOURCE_TRANSFER_RUN_ID =
            b.SOURCE_TRANSFER_RUN_ID

),

statistical_classification AS (

    SELECT
        *,

        CASE

            WHEN NOT IS_DEMAND_ELIGIBLE
                THEN 'DEMAND_QUALITY_EXCLUDED'

            WHEN NOT COALESCE(
                IS_STATISTICAL_ANOMALY_ELIGIBLE,
                FALSE
            )
                THEN 'BASELINE_UNAVAILABLE'

            WHEN DEMAND_MW >
                BASELINE_Q3_MW + 3 * BASELINE_IQR_MW

                THEN 'EXTREME_HIGH'

            WHEN DEMAND_MW <
                BASELINE_Q1_MW - 3 * BASELINE_IQR_MW

                THEN 'EXTREME_LOW'

            WHEN DEMAND_MW >
                BASELINE_Q3_MW + 1.5 * BASELINE_IQR_MW

                THEN 'MODERATE_HIGH'

            WHEN DEMAND_MW <
                BASELINE_Q1_MW - 1.5 * BASELINE_IQR_MW

                THEN 'MODERATE_LOW'

            ELSE 'NORMAL'

        END AS STATISTICAL_CLASSIFICATION

    FROM analytical_features

),

signal_scoring AS (

    SELECT

        *,

        CASE

            WHEN STATISTICAL_CLASSIFICATION IN (
                'EXTREME_HIGH',
                'EXTREME_LOW'
            )

                THEN 2

            WHEN STATISTICAL_CLASSIFICATION IN (
                'MODERATE_HIGH',
                'MODERATE_LOW'
            )

                THEN 1

            WHEN STATISTICAL_CLASSIFICATION = 'NORMAL'

                THEN 0

            ELSE NULL

        END AS STATISTICAL_SEVERITY,

        {{ energygrid_magnitude_severity(
            'IS_RAMP_ELIGIBLE',
            'RAMP_MW',
            'PREVIOUS_DEMAND_MW',
            100,
            20,
            500,
            50
        ) }} AS RAMP_SEVERITY,

        {{ energygrid_magnitude_severity(
            'IS_PERCENTAGE_FORECAST_ERROR_ELIGIBLE',
            'FORECAST_ERROR_MW',
            'DEMAND_MW',
            100,
            20,
            500,
            50
        ) }} AS FORECAST_SEVERITY,

        {{ energygrid_magnitude_severity(
            'IS_GRID_BALANCE_ELIGIBLE',
            'GRID_RESIDUAL_MW',
            'DEMAND_MW',
            100,
            5,
            500,
            20
        ) }} AS GRID_BALANCE_SEVERITY

    FROM statistical_classification

)

SELECT

    *,

    ABS(FORECAST_ERROR_MW)
        AS ABSOLUTE_FORECAST_ERROR_MW,

    CASE

        WHEN RAMP_MW IS NULL
            THEN 'NOT_EVALUATED'

        WHEN RAMP_MW > 0
            THEN 'RAMP_UP'

        WHEN RAMP_MW < 0
            THEN 'RAMP_DOWN'

        ELSE 'NO_CHANGE'

    END AS RAMP_DIRECTION,

    CASE

        WHEN FORECAST_ERROR_MW IS NULL
            THEN 'NOT_EVALUATED'

        WHEN FORECAST_ERROR_MW > 0
            THEN 'UNDERFORECAST'

        WHEN FORECAST_ERROR_MW < 0
            THEN 'OVERFORECAST'

        ELSE 'EXACT_FORECAST'

    END AS FORECAST_DIRECTION,

    CASE

        WHEN GRID_RESIDUAL_MW IS NULL
            THEN 'NOT_EVALUATED'

        WHEN GRID_RESIDUAL_MW > 0
            THEN 'SUPPLY_ABOVE_REPORTED_DEMAND'

        WHEN GRID_RESIDUAL_MW < 0
            THEN 'SUPPLY_BELOW_REPORTED_DEMAND'

        ELSE 'EXACT_BALANCE'

    END AS GRID_BALANCE_DIRECTION,

    '1.0.0' AS SIGNAL_RULE_VERSION

FROM signal_scoring
