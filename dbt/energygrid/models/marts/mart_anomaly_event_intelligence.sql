{{ config(
    materialized='view',
    tags=['milestone_10', 'anomaly_reporting']
) }}

{% set common_columns = [
    'SOURCE_TRANSFER_RUN_ID',
    'ANALYTICAL_RULE_VERSION',
    'SIGNAL_RULE_VERSION',
    'BASELINE_RULE_VERSION',
    'UNIFIED_RULE_VERSION',
    'EVENT_RULE_VERSION'
] %}

{% set scopes = [
    [],
    ['BALANCING_AUTHORITY_KEY', 'BALANCING_AUTHORITY'],
    ['GRID_MONTH_UTC'],
    ['BALANCING_AUTHORITY_KEY', 'BALANCING_AUTHORITY', 'GRID_MONTH_UTC']
] %}

WITH event_source AS (

    SELECT
        e.*,
        d.BALANCING_AUTHORITY,

        DATE_TRUNC(MONTH, e.EVENT_START_UTC)::DATE
            AS GRID_MONTH_UTC

    FROM {{ ref('fct_anomaly_event') }} e

    LEFT JOIN {{ ref('dim_balancing_authority') }} d

        ON e.BALANCING_AUTHORITY_KEY =
            d.BALANCING_AUTHORITY_KEY

),

metrics AS (

    SELECT

        {{ energygrid_operational_scope_columns() }},

        BASELINE_RULE_VERSION,
        UNIFIED_RULE_VERSION,
        EVENT_RULE_VERSION,

        COUNT(*) AS ANOMALY_EVENTS,

        SUM(IFF(EVENT_PRIORITY = 'P1_EXTREME_EVENT', 1, 0))
            AS EXTREME_EVENTS,

        SUM(IFF(EVENT_PRIORITY = 'P2_SIGNIFICANT_EVENT', 1, 0))
            AS SIGNIFICANT_EVENTS,

        SUM(IFF(DURATION_CLASSIFICATION = 'ISOLATED_EVENT', 1, 0))
            AS ISOLATED_EVENTS,

        SUM(IFF(DURATION_CLASSIFICATION = 'SHORT_DURATION_EVENT', 1, 0))
            AS SHORT_DURATION_EVENTS,

        SUM(IFF(DURATION_CLASSIFICATION = 'SUSTAINED_EVENT', 1, 0))
            AS SUSTAINED_EVENTS,

        SUM(IFF(DURATION_CLASSIFICATION = 'PROLONGED_EVENT', 1, 0))
            AS PROLONGED_EVENTS,

        SUM(IFF(IS_MULTI_SIGNAL_EVENT, 1, 0))
            AS MULTI_SIGNAL_EVENTS,

        SUM(EVENT_DURATION_HOURS) AS EVENT_ANOMALOUS_HOURS,

        SUM(EXTREME_HOURS) AS EVENT_EXTREME_HOURS,

        SUM(MULTI_SIGNAL_HOURS) AS EVENT_MULTI_SIGNAL_HOURS,

        SUM(ALL_SIGNAL_HOURS) AS EVENT_ALL_SIGNAL_HOURS,

        SUM(EVENT_FLAG_OCCURRENCES)
            AS FLAGGED_SIGNAL_OCCURRENCES,

        SUM(EVENT_EXTREME_OCCURRENCES)
            AS EXTREME_SIGNAL_OCCURRENCES,

        AVG(EVENT_DURATION_HOURS)
            AS AVG_EVENT_DURATION_HOURS,

        MEDIAN(EVENT_DURATION_HOURS)
            AS MEDIAN_EVENT_DURATION_HOURS,

        MAX(EVENT_DURATION_HOURS)
            AS LONGEST_EVENT_HOURS,

        APPROX_PERCENTILE(EVENT_DURATION_HOURS, 0.95)
            AS P95_EVENT_DURATION_HOURS

    FROM event_source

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
            UNIFIED_RULE_VERSION,
            EVENT_RULE_VERSION
        ),
        256
    ) AS ANOMALY_EVENT_REPORTING_KEY,

    *,

    100.0 * EXTREME_EVENTS
        / NULLIF(ANOMALY_EVENTS, 0)
        AS EXTREME_EVENT_RATE_PCT,

    100.0 * PROLONGED_EVENTS
        / NULLIF(ANOMALY_EVENTS, 0)
        AS PROLONGED_EVENT_RATE_PCT,

    100.0 * MULTI_SIGNAL_EVENTS
        / NULLIF(ANOMALY_EVENTS, 0)
        AS MULTI_SIGNAL_EVENT_RATE_PCT,

    'EVENT_START_MONTH' AS MONTHLY_ATTRIBUTION_RULE

FROM metrics
