{{ config(
    materialized='view',
    tags=['milestone_10', 'generation_mix']
) }}

WITH fuel_observations AS (

    SELECT

        BALANCING_AUTHORITY_KEY,

        HOUR_KEY,
        GRID_MONTH_UTC,

        MEASUREMENT_CODE,
        GENERATION_CATEGORY,

        NET_GENERATION_MW,
        POSITIVE_GENERATION_MW,
        NEGATIVE_GENERATION_MW,

        SOURCE_TRANSFER_RUN_ID,

        FUEL_CLASSIFICATION_VERSION

    FROM {{ ref('int_fuel_generation_classified') }}

),

generation_aggregation AS (

    SELECT

        CASE

            WHEN GROUPING(BALANCING_AUTHORITY_KEY) = 1

                THEN 'ALL_AUTHORITIES'

            ELSE 'BALANCING_AUTHORITY'

        END AS ANALYTICAL_SCOPE,

        CASE

            WHEN GROUPING(GRID_MONTH_UTC) = 1

                THEN 'ALL_TIME'

            ELSE 'MONTHLY'

        END AS TIME_SCOPE,

        BALANCING_AUTHORITY_KEY,

        GRID_MONTH_UTC,

        GENERATION_CATEGORY,

        SOURCE_TRANSFER_RUN_ID,

        FUEL_CLASSIFICATION_VERSION,

        COUNT(*) AS GENERATION_RECORDS,

        COUNT(NET_GENERATION_MW)
            AS NUMERIC_GENERATION_RECORDS,

        COUNT(DISTINCT MEASUREMENT_CODE)
            AS FUEL_CODES,

        COUNT(DISTINCT BALANCING_AUTHORITY_KEY)
            AS BALANCING_AUTHORITIES,

        COUNT(
            DISTINCT BALANCING_AUTHORITY_KEY,
                     HOUR_KEY
        ) AS COVERED_AUTHORITY_HOURS,

        SUM(NET_GENERATION_MW)
            AS NET_GENERATION_MWH,

        SUM(POSITIVE_GENERATION_MW)
            AS POSITIVE_GENERATION_MWH,

        SUM(NEGATIVE_GENERATION_MW)
            AS NEGATIVE_GENERATION_MWH,

        SUM(
            IFF(NET_GENERATION_MW < 0, 1, 0)
        ) AS NEGATIVE_GENERATION_RECORDS

    FROM fuel_observations

    GROUP BY

        SOURCE_TRANSFER_RUN_ID,

        FUEL_CLASSIFICATION_VERSION,

        GROUPING SETS (

            (GENERATION_CATEGORY),

            (
                BALANCING_AUTHORITY_KEY,
                GENERATION_CATEGORY
            ),

            (
                GRID_MONTH_UTC,
                GENERATION_CATEGORY
            ),

            (
                BALANCING_AUTHORITY_KEY,
                GRID_MONTH_UTC,
                GENERATION_CATEGORY
            )

        )

),

generation_totals AS (

    SELECT

        *,

        SUM(

            COALESCE(
                POSITIVE_GENERATION_MWH,
                0
            )

        ) OVER (

            PARTITION BY

                ANALYTICAL_SCOPE,
                TIME_SCOPE,
                BALANCING_AUTHORITY_KEY,
                GRID_MONTH_UTC,
                SOURCE_TRANSFER_RUN_ID,
                FUEL_CLASSIFICATION_VERSION

        ) AS TOTAL_POSITIVE_GENERATION_MWH

    FROM generation_aggregation

)

SELECT

    SHA2(

        TO_JSON(

            ARRAY_CONSTRUCT(

                ANALYTICAL_SCOPE,
                TIME_SCOPE,

                BALANCING_AUTHORITY_KEY,

                GRID_MONTH_UTC,

                GENERATION_CATEGORY,

                SOURCE_TRANSFER_RUN_ID,

                FUEL_CLASSIFICATION_VERSION

            )

        ),

        256

    ) AS GENERATION_MIX_KEY,

    *,

    ROUND(

        POSITIVE_GENERATION_MWH * 100.0 /

        NULLIF(
            TOTAL_POSITIVE_GENERATION_MWH,
            0
        ),

        4

    ) AS GENERATION_MIX_PCT,

    '1.0.0' AS GENERATION_MIX_RULE_VERSION

FROM generation_totals
