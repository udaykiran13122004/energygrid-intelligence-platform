{{ config(
    materialized='view',
    tags=['milestone_10', 'operational_analytics']
) }}

WITH metrics AS (

    SELECT

        {{ energygrid_operational_scope_columns() }},

        COUNT(*) AS OBSERVED_HOURS,

        SUM(IFF(IS_RAMP_ELIGIBLE, 1, 0))
            AS ELIGIBLE_RAMP_HOURS,

        SUM(IFF(RAMP_DIRECTION = 'RAMP_UP', 1, 0))
            AS RAMP_UP_HOURS,

        SUM(IFF(RAMP_DIRECTION = 'RAMP_DOWN', 1, 0))
            AS RAMP_DOWN_HOURS,

        SUM(IFF(RAMP_DIRECTION = 'NO_CHANGE', 1, 0))
            AS NO_CHANGE_HOURS,

        SUM(IFF(RAMP_SEVERITY = 0, 1, 0))
            AS ROUTINE_HOURS,

        SUM(IFF(RAMP_SEVERITY = 1, 1, 0))
            AS SIGNIFICANT_HOURS,

        SUM(IFF(RAMP_SEVERITY = 2, 1, 0))
            AS EXTREME_HOURS,

        SUM(IFF(RAMP_SEVERITY = 2 AND RAMP_MW > 0, 1, 0))
            AS EXTREME_UP_HOURS,

        SUM(IFF(RAMP_SEVERITY = 2 AND RAMP_MW < 0, 1, 0))
            AS EXTREME_DOWN_HOURS,

        SUM(ABS(RAMP_MW)) AS ABSOLUTE_RAMP_SUM_MW,

        AVG(RAMP_MW) AS MEAN_SIGNED_RAMP_MW,

        MAX(IFF(RAMP_MW > 0, RAMP_MW, NULL))
            AS MAX_UPWARD_RAMP_MW,

        MIN(IFF(RAMP_MW < 0, RAMP_MW, NULL))
            AS MAX_DOWNWARD_RAMP_MW,

        MAX(ABS(RAMP_MW))
            AS MAX_ABSOLUTE_RAMP_MW,

        APPROX_PERCENTILE(ABS(RAMP_MW), 0.95)
            AS P95_ABSOLUTE_RAMP_MW

    FROM {{ ref('fct_hourly_anomaly') }}

    {{ energygrid_operational_grouping_sets() }}

)

SELECT

    {{ energygrid_operational_scope_key() }}
        AS OPERATIONAL_SCOPE_KEY,

    *,

    OBSERVED_HOURS - ELIGIBLE_RAMP_HOURS
        AS EXCLUDED_RAMP_HOURS,

    ABSOLUTE_RAMP_SUM_MW
        / NULLIF(ELIGIBLE_RAMP_HOURS, 0)
        AS MEAN_ABSOLUTE_RAMP_MW,

    100.0 * (SIGNIFICANT_HOURS + EXTREME_HOURS)
        / NULLIF(ELIGIBLE_RAMP_HOURS, 0)
        AS FLAGGED_RAMP_RATE_PCT

FROM metrics
