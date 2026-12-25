{% macro validate_transfer_run() %}

    {% set transfer_run_id = get_transfer_run_id() %}

    {% set validation_sql %}

        SELECT
            COUNT(*) AS audit_rows,

            COUNT(DISTINCT DATASET)
                AS distinct_datasets,

            COALESCE(COUNT_IF(
                DATASET IN (
                    'region',
                    'fuel',
                    'hourly_analytics',
                    'weather'
                )
            ), 0) AS expected_datasets,

            COALESCE(COUNT_IF(
                STATUS = 'PASSED'
                AND EXPECTED_FILES = LOADED_FILES
                AND EXPECTED_RECORDS = LOADED_RECORDS
                AND EXPECTED_FILES > 0
                AND EXPECTED_RECORDS > 0
                AND INVALID_FILE_ROW_KEYS = 0
                AND MISSING_METADATA_RECORDS = 0
                AND UNMATCHED_RECORDS = 0
                AND CONTENT_MISMATCHED_RECORDS = 0
            ), 0) AS valid_datasets,

            COALESCE(SUM(LOADED_FILES), 0)
                AS total_files,

            COALESCE(SUM(LOADED_RECORDS), 0)
                AS total_records,

            COUNT(DISTINCT SOURCE_EXPORT_ID)
                AS distinct_exports,

            COUNT(DISTINCT MANIFEST_SHA256)
                AS distinct_manifests

        FROM {{ source(
            'audit',
            'ingestion_reconciliation'
        ) }}

        WHERE TRANSFER_RUN_ID = '{{ transfer_run_id }}'

    {% endset %}

    {% if execute %}

        {% set result = run_query(validation_sql) %}

        {% set row = result.rows[0] %}

        {% if row[0] != 4
            or row[1] != 4
            or row[2] != 4
            or row[3] != 4
            or row[6] != 1
            or row[7] != 1 %}

            {{ exceptions.raise_compiler_error(
                "TRANSFER VALIDATION FAILED"
                ~ " | transfer_run_id=" ~ transfer_run_id
                ~ " | audit_rows=" ~ row[0]
                ~ " | distinct_datasets=" ~ row[1]
                ~ " | expected_datasets=" ~ row[2]
                ~ " | valid_datasets=" ~ row[3]
                ~ " | distinct_exports=" ~ row[6]
                ~ " | distinct_manifests=" ~ row[7]
            ) }}

        {% endif %}

        {% do log(
            "TRANSFER VALIDATION PASSED"
            ~ " | transfer_run_id=" ~ transfer_run_id
            ~ " | datasets=" ~ row[3]
            ~ " | files=" ~ row[4]
            ~ " | records=" ~ row[5],
            info=true
        ) %}

    {% endif %}

    {{ return(transfer_run_id) }}

{% endmacro %}
