{% macro cleanup_scd_fixture() %}

    {% if execute %}

        {% if target.name != 'dev' %}

            {{ exceptions.raise_compiler_error(
                'SCD fixture cleanup is restricted to dev'
            ) }}

        {% endif %}

        {% do run_query(
            'DROP TABLE IF EXISTS '
            ~ 'ENERGYGRID.DBT_DEV_SNAPSHOTS.'
            ~ 'SNAP_FIXTURE_SCD_AUTHORITY'
        ) %}

        {% do run_query(
            'DROP VIEW IF EXISTS '
            ~ 'ENERGYGRID.DBT_DEV_SNAPSHOTS.'
            ~ 'FIXTURE_SCD_AUTHORITY'
        ) %}

        {% do log(
            'SCD FIXTURE CLEANUP COMPLETED',
            info=true
        ) %}

    {% endif %}

{% endmacro %}
