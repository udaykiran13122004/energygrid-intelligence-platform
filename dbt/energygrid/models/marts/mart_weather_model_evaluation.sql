{{ config(
    materialized='view',
    tags=['milestone_10', 'weather_model_evaluation']
) }}

WITH metrics AS (

    SELECT
        BALANCING_AUTHORITY_KEY,
        BALANCING_AUTHORITY,
        WEATHER_STATION_KEY,
        STATION,
        SOURCE_TRANSFER_RUN_ID,
        ANALYTICAL_RULE_VERSION,
        WEATHER_FEATURE_VERSION,
        WEATHER_MODEL_VERSION,
        HOLDOUT_CUTOFF_UTC,

        MAX(TRAINING_RECORDS) AS TRAINING_RECORDS,

        COUNT(*) AS TESTING_RECORDS,

        SUM(IFF(IS_MODEL_COMPARISON_ELIGIBLE, 1, 0))
            AS EVALUATED_RECORDS,

        MAX(TRAINING_PERIOD_END_UTC)
            AS TRAINING_PERIOD_END_UTC,

        MIN(HOUR_START_UTC) AS TESTING_PERIOD_START_UTC,

        MAX(HOUR_ENDING_UTC) AS TESTING_PERIOD_END_UTC,

        MAX(COOLING_SENSITIVITY_MW_PER_C)
            AS COOLING_SENSITIVITY_MW_PER_C,

        AVG(
            IFF(
                IS_MODEL_COMPARISON_ELIGIBLE,
                ABS(BASELINE_ERROR_MW),
                NULL
            )
        ) AS BASELINE_MAE_MW,

        AVG(
            IFF(
                IS_MODEL_COMPARISON_ELIGIBLE,
                ABS(WEATHER_ERROR_MW),
                NULL
            )
        ) AS WEATHER_MAE_MW,

        SQRT(
            AVG(
                IFF(
                    IS_MODEL_COMPARISON_ELIGIBLE,
                    POWER(BASELINE_ERROR_MW, 2),
                    NULL
                )
            )
        ) AS BASELINE_RMSE_MW,

        SQRT(
            AVG(
                IFF(
                    IS_MODEL_COMPARISON_ELIGIBLE,
                    POWER(WEATHER_ERROR_MW, 2),
                    NULL
                )
            )
        ) AS WEATHER_RMSE_MW

    FROM {{ ref('int_weather_demand_holdout_predictions') }}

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
            WEATHER_MODEL_VERSION,
            '2024-07-22'
        ),
        256
    ) AS WEATHER_EVALUATION_KEY,

    *,

    TESTING_RECORDS - EVALUATED_RECORDS
        AS EXCLUDED_TESTING_RECORDS,

    100.0 * (
        BASELINE_MAE_MW - WEATHER_MAE_MW
    ) / NULLIF(BASELINE_MAE_MW, 0)
        AS MAE_IMPROVEMENT_PCT,

    100.0 * (
        BASELINE_RMSE_MW - WEATHER_RMSE_MW
    ) / NULLIF(BASELINE_RMSE_MW, 0)
        AS RMSE_IMPROVEMENT_PCT,

    CASE

        WHEN EVALUATED_RECORDS = 0
            THEN 'INSUFFICIENT_EVALUATION_DATA'

        WHEN WEATHER_MAE_MW < BASELINE_MAE_MW
            THEN 'WEATHER_MODEL_BETTER'

        WHEN WEATHER_MAE_MW > BASELINE_MAE_MW
            THEN 'BASELINE_MODEL_BETTER'

        ELSE 'EQUAL_PERFORMANCE'

    END AS HOLDOUT_MODEL_COMPARISON,

    'OBSERVED_WEATHER_RETROSPECTIVE_EVALUATION'
        AS EVALUATION_TYPE

FROM metrics
