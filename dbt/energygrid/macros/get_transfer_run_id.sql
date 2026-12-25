{% macro get_transfer_run_id() %}

    {% set transfer_run_id = var('transfer_run_id', none) %}

    {% if transfer_run_id is none %}
        {{ exceptions.raise_compiler_error(
            "Required dbt variable missing: transfer_run_id"
        ) }}
    {% endif %}

    {% if transfer_run_id is not string %}
        {{ exceptions.raise_compiler_error(
            "transfer_run_id must be a string"
        ) }}
    {% endif %}

    {% if not modules.re.fullmatch(
        '[0-9a-f]{32}', transfer_run_id
    ) %}
        {{ exceptions.raise_compiler_error(
            "transfer_run_id must contain exactly 32 lowercase hexadecimal characters"
        ) }}
    {% endif %}

    {{ return(transfer_run_id) }}

{% endmacro %}
