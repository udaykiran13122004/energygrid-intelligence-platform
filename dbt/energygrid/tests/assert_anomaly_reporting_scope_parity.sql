{% set scenarios = [
    {
        'name': 'hourly',
        'fact': 'fct_hourly_anomaly',
        'mart': 'mart_anomaly_intelligence',
        'month': 'f.GRID_MONTH_UTC',
        'versions': [],
        'metrics': {
            'OBSERVED_HOURS': 'COUNT(*)',
            'ANOMALOUS_HOURS': 'SUM(IFF(f.IS_ANOMALOUS_HOUR, 1, 0))',
            'MULTI_SIGNAL_HOURS': 'SUM(IFF(f.IS_MULTI_SIGNAL_ANOMALY, 1, 0))',
            'ALL_SIGNAL_HOURS': 'SUM(IFF(f.IS_ALL_SIGNAL_ANOMALY, 1, 0))',
            'FLAGGED_SIGNAL_OCCURRENCES': 'SUM(f.FLAGGED_SIGNAL_COUNT)',
            'EXTREME_SIGNAL_OCCURRENCES': 'SUM(f.EXTREME_SIGNAL_COUNT)'
        }
    },
    {
        'name': 'event',
        'fact': 'fct_anomaly_event',
        'mart': 'mart_anomaly_event_intelligence',
        'month': 'DATE_TRUNC(MONTH, f.EVENT_START_UTC)::DATE',
        'versions': ['EVENT_RULE_VERSION'],
        'metrics': {
            'ANOMALY_EVENTS': 'COUNT(*)',
            'EVENT_ANOMALOUS_HOURS': 'SUM(f.EVENT_DURATION_HOURS)',
            'EVENT_MULTI_SIGNAL_HOURS': 'SUM(f.MULTI_SIGNAL_HOURS)',
            'EVENT_ALL_SIGNAL_HOURS': 'SUM(f.ALL_SIGNAL_HOURS)',
            'FLAGGED_SIGNAL_OCCURRENCES': 'SUM(f.EVENT_FLAG_OCCURRENCES)',
            'EXTREME_SIGNAL_OCCURRENCES': 'SUM(f.EVENT_EXTREME_OCCURRENCES)'
        }
    }
] %}

{% set common_versions = [
    'SOURCE_TRANSFER_RUN_ID',
    'ANALYTICAL_RULE_VERSION',
    'BASELINE_RULE_VERSION',
    'SIGNAL_RULE_VERSION',
    'UNIFIED_RULE_VERSION'
] %}

WITH scope_options AS (

    SELECT
        COLUMN1 AS ALL_AUTHORITIES,
        COLUMN2 AS ALL_TIME

    FROM VALUES
        (TRUE, TRUE),
        (TRUE, FALSE),
        (FALSE, TRUE),
        (FALSE, FALSE)

)

{% for s in scenarios %}

, expected_{{ s.name }} AS (

    SELECT
        IFF(o.ALL_AUTHORITIES, 'ALL_AUTHORITIES', 'BALANCING_AUTHORITY')
            AS ANALYTICAL_SCOPE,

        IFF(o.ALL_TIME, 'ALL_TIME', 'MONTHLY')
            AS PERIOD_SCOPE,

        IFF(o.ALL_AUTHORITIES, NULL, f.BALANCING_AUTHORITY_KEY)
            AS EXPECTED_AUTHORITY_KEY,

        IFF(o.ALL_TIME, NULL, {{ s.month }})
            AS EXPECTED_MONTH,

        {% for version in common_versions + s.versions %}
            f.{{ version }},
        {% endfor %}

        COUNT(*) AS SOURCE_RECORDS,

        {% for metric, expression in s.metrics.items() %}
            {{ expression }} AS {{ metric }}
            {% if not loop.last %},{% endif %}
        {% endfor %}

    FROM {{ ref(s.fact) }} f

    CROSS JOIN scope_options o

    GROUP BY ALL

)

{% endfor %}

{% for s in scenarios %}

SELECT
    '{{ s.name }}' AS REPORT_TYPE,
    COALESCE(e.ANALYTICAL_SCOPE, a.ANALYTICAL_SCOPE) AS REPORT_SCOPE,
    COALESCE(e.PERIOD_SCOPE, a.PERIOD_SCOPE) AS PERIOD_SCOPE

FROM expected_{{ s.name }} e

FULL OUTER JOIN {{ ref(s.mart) }} a

    ON e.ANALYTICAL_SCOPE = a.ANALYTICAL_SCOPE

    AND e.PERIOD_SCOPE = a.PERIOD_SCOPE

    AND e.EXPECTED_AUTHORITY_KEY
        IS NOT DISTINCT FROM a.BALANCING_AUTHORITY_KEY

    AND e.EXPECTED_MONTH
        IS NOT DISTINCT FROM a.GRID_MONTH_UTC

    {% for version in common_versions + s.versions %}
        AND e.{{ version }} = a.{{ version }}
    {% endfor %}

WHERE e.SOURCE_RECORDS IS NULL

    OR a.SOURCE_TRANSFER_RUN_ID IS NULL

    {% for metric in s.metrics.keys() %}
        OR e.{{ metric }} IS DISTINCT FROM a.{{ metric }}
    {% endfor %}

{% if not loop.last %}

UNION ALL

{% endif %}

{% endfor %}
