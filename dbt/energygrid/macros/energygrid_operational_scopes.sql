{% macro energygrid_operational_scope_columns() %}

    IFF(
        GROUPING(BALANCING_AUTHORITY_KEY) = 1,
        'ALL_AUTHORITIES',
        'BALANCING_AUTHORITY'
    ) AS ANALYTICAL_SCOPE,

    IFF(
        GROUPING(GRID_MONTH_UTC) = 1,
        'ALL_TIME',
        'MONTHLY'
    ) AS PERIOD_SCOPE,

    BALANCING_AUTHORITY_KEY,

    IFF(
        GROUPING(BALANCING_AUTHORITY_KEY) = 1,
        'ALL_AUTHORITIES',
        BALANCING_AUTHORITY
    ) AS BALANCING_AUTHORITY,

    GRID_MONTH_UTC,
    SOURCE_TRANSFER_RUN_ID,
    ANALYTICAL_RULE_VERSION,
    SIGNAL_RULE_VERSION

{% endmacro %}


{% macro energygrid_operational_grouping_sets() %}

    GROUP BY GROUPING SETS (

        (
            SOURCE_TRANSFER_RUN_ID,
            ANALYTICAL_RULE_VERSION,
            SIGNAL_RULE_VERSION
        ),

        (
            BALANCING_AUTHORITY_KEY,
            BALANCING_AUTHORITY,
            SOURCE_TRANSFER_RUN_ID,
            ANALYTICAL_RULE_VERSION,
            SIGNAL_RULE_VERSION
        ),

        (
            GRID_MONTH_UTC,
            SOURCE_TRANSFER_RUN_ID,
            ANALYTICAL_RULE_VERSION,
            SIGNAL_RULE_VERSION
        ),

        (
            BALANCING_AUTHORITY_KEY,
            BALANCING_AUTHORITY,
            GRID_MONTH_UTC,
            SOURCE_TRANSFER_RUN_ID,
            ANALYTICAL_RULE_VERSION,
            SIGNAL_RULE_VERSION
        )

    )

{% endmacro %}


{% macro energygrid_operational_scope_key() %}

    SHA2(
        CONCAT_WS(
            '|',
            ANALYTICAL_SCOPE,
            PERIOD_SCOPE,
            COALESCE(BALANCING_AUTHORITY_KEY, 'ALL'),
            COALESCE(
                TO_VARCHAR(GRID_MONTH_UTC, 'YYYY-MM-DD'),
                'ALL'
            ),
            SOURCE_TRANSFER_RUN_ID,
            ANALYTICAL_RULE_VERSION,
            SIGNAL_RULE_VERSION
        ),
        256
    )

{% endmacro %}
