WITH measurements AS (

    SELECT DISTINCT
        'region' AS DATASET,
        MEASUREMENT_TYPE,
        MEASUREMENT_CODE,
        MEASUREMENT_VARIANT,
        SOURCE_UNITS
    FROM {{ ref('int_region_observations') }}

    UNION

    SELECT DISTINCT
        'fuel' AS DATASET,
        MEASUREMENT_TYPE,
        MEASUREMENT_CODE,
        MEASUREMENT_VARIANT,
        SOURCE_UNITS
    FROM {{ ref('int_fuel_observations') }}

)

SELECT
    SHA2(
        TO_JSON(ARRAY_CONSTRUCT(
            DATASET,
            MEASUREMENT_TYPE,
            MEASUREMENT_CODE,
            MEASUREMENT_VARIANT,
            SOURCE_UNITS
        )),
        256
    ) AS MEASUREMENT_KEY,

    DATASET,
    MEASUREMENT_TYPE,
    MEASUREMENT_CODE,
    MEASUREMENT_VARIANT,
    SOURCE_UNITS,

    '{{ get_transfer_run_id() }}'
        AS SOURCE_TRANSFER_RUN_ID

FROM measurements
