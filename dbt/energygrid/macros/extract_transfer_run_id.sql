{% macro extract_transfer_run_id(column_name) %}

    REGEXP_SUBSTR(
        {{ column_name }},
        '(^|/)run=([0-9a-f]{32})/',
        1,
        1,
        'e',
        2
    )

{% endmacro %}
