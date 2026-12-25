{% macro parse_utc_timestamp(column_name) %}

    TO_TIMESTAMP_NTZ(
        {{ column_name }},
        'YYYY-MM-DD HH24:MI:SS.FF6'
    )::TIMESTAMP_NTZ(6)

{% endmacro %}
