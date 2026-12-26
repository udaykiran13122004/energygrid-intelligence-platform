{{ config(
    materialized='view',
    tags=['milestone_10', 'operational_analytics']
) }}

WITH metrics AS (

    SELECT

        {{ energygrid_operational_scope_columns() }},

        COUNT(*) AS OBSERVED_HOURS,

        SUM(IFF(IS_GRID_BALANCE_ELIGIBLE, 1, 0))
            AS ELIGIBLE_BALANCE_HOURS,

        SUM(IFF(GRID_RESIDUAL_MW = 0, 1, 0))
            AS EXACT_BALANCE_HOURS,

        SUM(IFF(GRID_RESIDUAL_MW > 0, 1, 0))
            AS SUPPLY_ABOVE_DEMAND_HOURS,

        SUM(IFF(GRID_RESIDUAL_MW < 0, 1, 0))
            AS SUPPLY_BELOW_DEMAND_HOURS,

        SUM(IFF(GRID_BALANCE_SEVERITY = 0, 1, 0))
            AS ROUTINE_HOURS,

        SUM(IFF(GRID_BALANCE_SEVERITY = 1, 1, 0))
            AS SIGNIFICANT_HOURS,

        SUM(IFF(GRID_BALANCE_SEVERITY = 2, 1, 0))
            AS EXTREME_HOURS,

        SUM(
            IFF(
                IS_GRID_BALANCE_ELIGIBLE
                AND REGIONAL_NET_GENERATION_MW
                    + TOTAL_INTERCHANGE_MW
                    - DEMAND_MW = 0,
                1,
                0
            )
        ) AS ALTERNATIVE_EXACT_HOURS,

        SUM(
            IFF(
                IS_GRID_BALANCE_ELIGIBLE
                AND GRID_RESIDUAL_MW <> 0
                AND REGIONAL_NET_GENERATION_MW
                    + TOTAL_INTERCHANGE_MW
                    - DEMAND_MW = 0,
                1,
                0
            )
        ) AS ALTERNATIVE_ONLY_EXACT_HOURS,

        SUM(GRID_RESIDUAL_MW)
            AS SIGNED_RESIDUAL_SUM_MW,

        SUM(ABS(GRID_RESIDUAL_MW))
            AS ABSOLUTE_RESIDUAL_SUM_MW,

        MAX(ABS(GRID_RESIDUAL_MW))
            AS MAX_ABSOLUTE_RESIDUAL_MW

    FROM {{ ref('fct_hourly_anomaly') }}

    {{ energygrid_operational_grouping_sets() }}

)

SELECT

    {{ energygrid_operational_scope_key() }}
        AS OPERATIONAL_SCOPE_KEY,

    *,

    OBSERVED_HOURS - ELIGIBLE_BALANCE_HOURS
        AS EXCLUDED_BALANCE_HOURS,

    SIGNED_RESIDUAL_SUM_MW
        / NULLIF(ELIGIBLE_BALANCE_HOURS, 0)
        AS MEAN_SIGNED_RESIDUAL_MW,

    ABSOLUTE_RESIDUAL_SUM_MW
        / NULLIF(ELIGIBLE_BALANCE_HOURS, 0)
        AS MEAN_ABSOLUTE_RESIDUAL_MW,

    100.0 * EXACT_BALANCE_HOURS
        / NULLIF(ELIGIBLE_BALANCE_HOURS, 0)
        AS EXACT_BALANCE_RATE_PCT,

    100.0 * (SIGNIFICANT_HOURS + EXTREME_HOURS)
        / NULLIF(ELIGIBLE_BALANCE_HOURS, 0)
        AS FLAGGED_BALANCE_RATE_PCT

FROM metrics
