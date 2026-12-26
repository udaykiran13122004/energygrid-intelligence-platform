{{ config(
    tags=['milestone_10', 'fuel_generation']
) }}

WITH source_observations AS (

    SELECT

        BALANCING_AUTHORITY_KEY,
        HOUR_KEY,
        MEASUREMENT_KEY,

        COUNT(*) AS SOURCE_RECORDS,

        MIN(VALUE_MW) AS SOURCE_VALUE_MW,

        MIN(MEASUREMENT_CODE)
            AS SOURCE_FUEL_CODE,

        MIN(TRANSFER_RUN_ID)
            AS SOURCE_TRANSFER_ID

    FROM {{ ref('fct_fuel_observations') }}

    GROUP BY

        BALANCING_AUTHORITY_KEY,
        HOUR_KEY,
        MEASUREMENT_KEY

),

classified_observations AS (

    SELECT

        *,

        COUNT(*) OVER (

            PARTITION BY

                BALANCING_AUTHORITY_KEY,
                HOUR_KEY,
                MEASUREMENT_KEY

        ) AS CLASSIFIED_RECORDS

    FROM {{ ref('int_fuel_generation_classified') }}

)

SELECT

    COALESCE(
        s.BALANCING_AUTHORITY_KEY,
        a.BALANCING_AUTHORITY_KEY
    ) AS BALANCING_AUTHORITY_KEY,

    COALESCE(
        s.HOUR_KEY,
        a.HOUR_KEY
    ) AS HOUR_KEY,

    COALESCE(
        s.MEASUREMENT_KEY,
        a.MEASUREMENT_KEY
    ) AS MEASUREMENT_KEY,

    s.SOURCE_VALUE_MW,
    a.NET_GENERATION_MW,

    a.GENERATION_CATEGORY

FROM source_observations s

FULL OUTER JOIN classified_observations a

    ON s.BALANCING_AUTHORITY_KEY =
        a.BALANCING_AUTHORITY_KEY

    AND s.HOUR_KEY = a.HOUR_KEY

    AND s.MEASUREMENT_KEY = a.MEASUREMENT_KEY

WHERE

    s.MEASUREMENT_KEY IS NULL

    OR a.MEASUREMENT_KEY IS NULL

    OR s.SOURCE_RECORDS <> 1

    OR a.CLASSIFIED_RECORDS <> 1

    OR s.SOURCE_VALUE_MW IS DISTINCT FROM
        a.NET_GENERATION_MW

    OR s.SOURCE_FUEL_CODE IS DISTINCT FROM
        a.MEASUREMENT_CODE

    OR s.SOURCE_TRANSFER_ID IS DISTINCT FROM
        a.SOURCE_TRANSFER_RUN_ID

    OR a.SOURCE_MEASUREMENT_CODE
        IS DISTINCT FROM
        a.MEASUREMENT_CODE

    OR a.DATASET IS DISTINCT FROM 'fuel'

    OR a.MEASUREMENT_TYPE IS DISTINCT FROM 'fuel'

    OR a.GENERATION_CATEGORY = 'UNMAPPED'

    OR a.POSITIVE_GENERATION_MW IS DISTINCT FROM

        CASE

            WHEN a.NET_GENERATION_MW IS NOT NULL

                THEN GREATEST(
                    a.NET_GENERATION_MW,
                    0
                )

        END

    OR a.NEGATIVE_GENERATION_MW IS DISTINCT FROM

        CASE

            WHEN a.NET_GENERATION_MW IS NOT NULL

                THEN LEAST(
                    a.NET_GENERATION_MW,
                    0
                )

        END
