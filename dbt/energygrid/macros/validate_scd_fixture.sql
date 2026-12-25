{% macro validate_scd_fixture(expected_versions, expected_region) %}

    {% if execute %}

        {% if not var('enable_scd_fixture', false) %}
            {{ exceptions.raise_compiler_error(
                'SCD fixture must be explicitly enabled'
            ) }}
        {% endif %}

        {% set validation_sql %}

            WITH versions AS (

                SELECT
                    SOURCE_REGION,
                    DBT_SCD_ID,
                    DBT_VALID_FROM,
                    DBT_VALID_TO,

                    LEAD(DBT_VALID_FROM) OVER (
                        ORDER BY DBT_VALID_FROM, DBT_SCD_ID
                    ) AS NEXT_VALID_FROM

                FROM {{ ref('snap_fixture_scd_authority') }}

            )

            SELECT
                COUNT(*) AS TOTAL_VERSIONS,

                COALESCE(
                    COUNT_IF(DBT_VALID_TO IS NULL), 0
                ) AS ACTIVE_VERSIONS,

                COALESCE(
                    COUNT_IF(DBT_VALID_TO IS NOT NULL), 0
                ) AS EXPIRED_VERSIONS,

                MAX(
                    CASE
                        WHEN DBT_VALID_TO IS NULL
                        THEN SOURCE_REGION
                    END
                ) AS ACTIVE_REGION,

                COALESCE(COUNT_IF(
                    DBT_VALID_TO IS NOT NULL
                    AND DBT_VALID_TO <= DBT_VALID_FROM
                ), 0) AS INVALID_PERIODS,

                COALESCE(COUNT_IF(
                    NEXT_VALID_FROM IS NOT NULL
                    AND DBT_VALID_TO IS DISTINCT FROM
                        NEXT_VALID_FROM
                ), 0) AS INVALID_BOUNDARIES,

                COALESCE(COUNT_IF(
                    SOURCE_REGION = 'EAST'
                    AND DBT_VALID_TO IS NOT NULL
                ), 0) AS EXPIRED_EAST_VERSIONS,

                COUNT(DISTINCT DBT_SCD_ID)
                    AS UNIQUE_VERSION_IDS

            FROM versions

        {% endset %}

        {% set result = run_query(validation_sql) %}
        {% set row = result.rows[0] %}

        {% if row[0] != expected_versions
            or row[1] != 1
            or row[2] != expected_versions - 1
            or row[3] != expected_region
            or row[4] != 0
            or row[5] != 0
            or row[6] != expected_versions - 1
            or row[7] != expected_versions %}

            {{ exceptions.raise_compiler_error(
                'SCD FIXTURE FAILED | result=' ~ row
            ) }}

        {% endif %}

        {% do log(
            'SCD FIXTURE PASSED'
            ~ ' | versions=' ~ row[0]
            ~ ' | active=' ~ row[1]
            ~ ' | expired=' ~ row[2]
            ~ ' | active_region=' ~ row[3]
            ~ ' | invalid_periods=' ~ row[4]
            ~ ' | invalid_boundaries=' ~ row[5],
            info=true
        ) %}

    {% endif %}

{% endmacro %}
