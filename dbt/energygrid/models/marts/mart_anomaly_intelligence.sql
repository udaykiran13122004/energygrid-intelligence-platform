{{ config(
    materialized='view',
    tags=['milestone_10', 'anomaly_reporting']
) }}

{% set common_columns = [
    'SOURCE_TRANSFER_RUN_ID',
    'ANALYTICAL_RULE_VERSION',
    'SIGNAL_RULE_VERSION',
    'BASELINE_RULE_VERSION',
    'UNIFIED_RULE_VERSION'
] %}

{% set scopes = [
    [],
    ['BALANCING_AUTHORITY_KEY', 'BALANCING_AUTHORITY'],
    ['GRID_MONTH_UTC'],
    ['BALANCING_AUTHORITY_KEY', 'BALANCING_AUTHORITY', 'GRID_MONTH_UTC']
] %}

WITH metrics AS (

    SELECT

        {{ energygrid_operational_scope_columns() }},

        BASELINE_RULE_VERSION,
        UNIFIED_RULE_VERSION,

        COUNT(*) AS OBSERVED_HOURS,

        SUM(IFF(ANOMALY_PRIORITY = 'P1_EXTREME', 1, 0))
            AS P1_EXTREME_HOURS,

        SUM(IFF(ANOMALY_PRIORITY = 'P2_SIGNIFICANT', 1, 0))
            AS P2_SIGNIFICANT_HOURS,

        SUM(IFF(ANOMALY_PRIORITY = 'P3_NORMAL', 1, 0))
            AS P3_NORMAL_HOURS,

        SUM(IFF(ANOMALY_PRIORITY = 'P4_PARTIAL_COVERAGE', 1, 0))
            AS P4_PARTIAL_COVERAGE_HOURS,

        SUM(IFF(ANOMALY_PRIORITY = 'NOT_EVALUATED', 1, 0))
            AS NOT_EVALUATED_HOURS,

        SUM(IFF(IS_ANOMALOUS_HOUR, 1, 0))
            AS ANOMALOUS_HOURS,

        SUM(IFF(IS_MULTI_SIGNAL_ANOMALY, 1, 0))
            AS MULTI_SIGNAL_HOURS,

        SUM(IFF(IS_ALL_SIGNAL_ANOMALY, 1, 0))
            AS ALL_SIGNAL_HOURS,

        SUM(STATISTICAL_FLAG) AS STATISTICAL_FLAG_HOURS,

        SUM(RAMP_FLAG) AS RAMP_FLAG_HOURS,

        SUM(FORECAST_FLAG) AS FORECAST_FLAG_HOURS,

        SUM(GRID_BALANCE_FLAG) AS GRID_BALANCE_FLAG_HOURS,

        SUM(ELIGIBLE_SIGNAL_COUNT) AS ELIGIBLE_SIGNAL_OCCURRENCES,

        SUM(FLAGGED_SIGNAL_COUNT) AS FLAGGED_SIGNAL_OCCURRENCES,

        SUM(EXTREME_SIGNAL_COUNT) AS EXTREME_SIGNAL_OCCURRENCES

    FROM {{ ref('fct_hourly_anomaly') }}

    GROUP BY GROUPING SETS (

        {% for scope in scopes %}
            ({{ (common_columns + scope) | join(', ') }})
            {% if not loop.last %},{% endif %}
        {% endfor %}

    )

)

SELECT

    SHA2(
        CONCAT_WS(
            '|',
            {{ energygrid_operational_scope_key() }},
            BASELINE_RULE_VERSION,
            UNIFIED_RULE_VERSION
        ),
        256
    ) AS ANOMALY_REPORTING_KEY,

    *,

    OBSERVED_HOURS - NOT_EVALUATED_HOURS
        AS EVALUATED_HOURS,

    100.0 * ANOMALOUS_HOURS
        / NULLIF(OBSERVED_HOURS, 0)
        AS OBSERVED_ANOMALY_RATE_PCT,

    100.0 * ANOMALOUS_HOURS
        / NULLIF(OBSERVED_HOURS - NOT_EVALUATED_HOURS, 0)
        AS EVALUATED_ANOMALY_RATE_PCT,

    100.0 * MULTI_SIGNAL_HOURS
        / NULLIF(ANOMALOUS_HOURS, 0)
        AS MULTI_SIGNAL_RATE_PCT,

    100.0 * ELIGIBLE_SIGNAL_OCCURRENCES
        / NULLIF(OBSERVED_HOURS * 4, 0)
        AS SIGNAL_COVERAGE_PCT

FROM metrics
