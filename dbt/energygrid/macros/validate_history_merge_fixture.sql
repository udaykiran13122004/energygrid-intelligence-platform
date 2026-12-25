{% macro validate_history_merge_fixture() %}

    {% if execute %}

        {% set fixtures = [
            ['region', ['transfer_run_id', 'observation_id']],
            ['fuel', ['transfer_run_id', 'observation_id']],
            ['hourly', ['transfer_run_id', 'balancing_authority', 'hour_ending_utc']],
            ['weather', ['transfer_run_id', 'station', 'balancing_authority', 'hour_ending_utc']]
        ] %}

        {% set transfer_a = 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa' %}
        {% set transfer_b = 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb' %}

        {% for fixture in fixtures %}

            {% set dataset = fixture[0] %}
            {% set keys = fixture[1] %}

            {% set suffix = invocation_id | replace('-', '') %}

            {% set table_name =
                'ENERGYGRID.DBT_DEV_HISTORY.TMP_MERGE_'
                ~ dataset ~ '_' ~ suffix
            %}

            {% set create_sql %}

                CREATE TEMPORARY TABLE {{ table_name }} (
                    TRANSFER_RUN_ID VARCHAR NOT NULL,
                    OBSERVATION_ID VARCHAR NOT NULL,
                    BALANCING_AUTHORITY VARCHAR NOT NULL,
                    STATION VARCHAR NOT NULL,
                    HOUR_ENDING_UTC TIMESTAMP_NTZ NOT NULL,
                    VALUE_MW NUMBER(18, 2)
                )

            {% endset %}

            {% do run_query(create_sql) %}

            {% set initial_sql %}

                INSERT INTO {{ table_name }}
                VALUES (
                    '{{ transfer_a }}',
                    'OBS_001',
                    'TEST_BA',
                    'TEST_STATION',
                    '2026-01-10 01:00:00'::TIMESTAMP_NTZ,
                    1000
                )

            {% endset %}

            {% do run_query(initial_sql) %}

            {% set merge_sql %}

                MERGE INTO {{ table_name }} AS target

                USING (

                    SELECT
                        '{{ transfer_b }}' AS TRANSFER_RUN_ID,
                        'OBS_001' AS OBSERVATION_ID,
                        'TEST_BA' AS BALANCING_AUTHORITY,
                        'TEST_STATION' AS STATION,
                        '2026-01-10 01:00:00'::TIMESTAMP_NTZ
                            AS HOUR_ENDING_UTC,
                        1100 AS VALUE_MW

                    UNION ALL

                    SELECT
                        '{{ transfer_b }}',
                        'OBS_002',
                        'TEST_BA',
                        'TEST_STATION',
                        '2026-01-05 01:00:00'::TIMESTAMP_NTZ,
                        900

                ) AS source

                ON

                {% for key in keys %}

                    target.{{ key }} = source.{{ key }}

                    {% if not loop.last %} AND {% endif %}

                {% endfor %}

                WHEN MATCHED THEN UPDATE SET
                    target.VALUE_MW = source.VALUE_MW

                WHEN NOT MATCHED THEN INSERT (
                    TRANSFER_RUN_ID,
                    OBSERVATION_ID,
                    BALANCING_AUTHORITY,
                    STATION,
                    HOUR_ENDING_UTC,
                    VALUE_MW
                )

                VALUES (
                    source.TRANSFER_RUN_ID,
                    source.OBSERVATION_ID,
                    source.BALANCING_AUTHORITY,
                    source.STATION,
                    source.HOUR_ENDING_UTC,
                    source.VALUE_MW
                )

            {% endset %}

            {% set validation_sql %}

                SELECT
                    COUNT(*) AS TOTAL_RECORDS,

                    COUNT(DISTINCT TRANSFER_RUN_ID)
                        AS TOTAL_TRANSFERS,

                    COUNT_IF(
                        TRANSFER_RUN_ID = '{{ transfer_a }}'
                        AND OBSERVATION_ID = 'OBS_001'
                        AND HOUR_ENDING_UTC =
                            '2026-01-10 01:00:00'::TIMESTAMP_NTZ
                        AND VALUE_MW = 1000
                    ) AS ORIGINAL_RECORDS,

                    COUNT_IF(
                        TRANSFER_RUN_ID = '{{ transfer_b }}'
                        AND OBSERVATION_ID = 'OBS_001'
                        AND HOUR_ENDING_UTC =
                            '2026-01-10 01:00:00'::TIMESTAMP_NTZ
                        AND VALUE_MW = 1100
                    ) AS REVISED_RECORDS,

                    COUNT_IF(
                        TRANSFER_RUN_ID = '{{ transfer_b }}'
                        AND OBSERVATION_ID = 'OBS_002'
                        AND HOUR_ENDING_UTC =
                            '2026-01-05 01:00:00'::TIMESTAMP_NTZ
                        AND VALUE_MW = 900
                    ) AS LATE_RECORDS

                FROM {{ table_name }}

            {% endset %}

            {% for stage in ['second_transfer', 'replay'] %}

                {% do run_query(merge_sql) %}

                {% set result = run_query(validation_sql) %}
                {% set row = result.rows[0] %}

                {% if row[0] != 3
                    or row[1] != 2
                    or row[2] != 1
                    or row[3] != 1
                    or row[4] != 1 %}

                    {% do run_query(
                        'DROP TABLE IF EXISTS ' ~ table_name
                    ) %}

                    {{ exceptions.raise_compiler_error(
                        'HISTORY MERGE FIXTURE FAILED | '
                        ~ dataset ~ ' | ' ~ stage
                        ~ ' | result=' ~ row
                    ) }}

                {% endif %}

                {% do log(
                    'FIXTURE PASSED | dataset=' ~ dataset
                    ~ ' | stage=' ~ stage
                    ~ ' | records=3'
                    ~ ' | transfers=2'
                    ~ ' | original=1'
                    ~ ' | revised=1'
                    ~ ' | late_arrival=1',
                    info=true
                ) %}

            {% endfor %}

            {% do run_query(
                'DROP TABLE IF EXISTS ' ~ table_name
            ) %}

        {% endfor %}

        {% do log(
            'ALL HISTORY MERGE FIXTURES PASSED | '
            ~ 'datasets=4 | scenarios=8',
            info=true
        ) %}

    {% endif %}

{% endmacro %}
