WITH authority_regions AS (

    SELECT DISTINCT
        BALANCING_AUTHORITY,
        SOURCE_REGION
    FROM {{ ref('int_region_observations') }}

    UNION

    SELECT DISTINCT
        BALANCING_AUTHORITY,
        SOURCE_REGION
    FROM {{ ref('int_fuel_observations') }}

    UNION

    SELECT DISTINCT
        BALANCING_AUTHORITY,
        SOURCE_REGION
    FROM {{ ref('int_hourly_analytics') }}

)

SELECT
    SHA2(BALANCING_AUTHORITY, 256)
        AS BALANCING_AUTHORITY_KEY,

    BALANCING_AUTHORITY,

    MAX(SOURCE_REGION) AS SOURCE_REGION,

    COUNT(DISTINCT SOURCE_REGION)
        AS OBSERVED_REGION_COUNT,

    '{{ get_transfer_run_id() }}'
        AS SOURCE_TRANSFER_RUN_ID

FROM authority_regions

GROUP BY BALANCING_AUTHORITY
