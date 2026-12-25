{{
    config(
        enabled=var('enable_scd_fixture', false),
        materialized='view',
        schema='snapshots',
        tags=['integration_fixture']
    )
}}

{% set fixture_region = var('fixture_region', 'EAST') %}

{% if fixture_region not in ['EAST', 'CENTRAL'] %}
    {{ exceptions.raise_compiler_error(
        'Invalid SCD fixture region'
    ) }}
{% endif %}

SELECT
    SHA2('TEST_BA', 256) AS BALANCING_AUTHORITY_KEY,
    'TEST_BA' AS BALANCING_AUTHORITY,
    '{{ fixture_region }}' AS SOURCE_REGION,
    1 AS OBSERVED_REGION_COUNT
