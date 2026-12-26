{{ config(
    tags=['milestone_10', 'generation_mix']
) }}

WITH source_totals AS (

    SELECT

        SOURCE_TRANSFER_RUN_ID,

        FUEL_CLASSIFICATION_VERSION,

        COUNT(*) AS SOURCE_RECORDS,

        SUM(NET_GENERATION_MW)
            AS SOURCE_NET_GENERATION,

        SUM(POSITIVE_GENERATION_MW)
            AS SOURCE_POSITIVE_GENERATION,

        SUM(NEGATIVE_GENERATION_MW)
            AS SOURCE_NEGATIVE_GENERATION,

        SUM(

            IFF(

                HOUR_START_UTC IS NULL

                OR HOUR_ENDING_UTC IS NULL

                OR DATEDIFF(

                    SECOND,

                    HOUR_START_UTC,

                    HOUR_ENDING_UTC

                ) <> 3600,

                1,
                0

            )

        ) AS INVALID_HOURLY_INTERVALS

    FROM {{ ref('int_fuel_generation_classified') }}

    GROUP BY

        SOURCE_TRANSFER_RUN_ID,

        FUEL_CLASSIFICATION_VERSION

),

mart_totals AS (

    SELECT

        SOURCE_TRANSFER_RUN_ID,

        FUEL_CLASSIFICATION_VERSION,

        ANALYTICAL_SCOPE,
        TIME_SCOPE,

        SUM(GENERATION_RECORDS)
            AS MART_RECORDS,

        SUM(NET_GENERATION_MWH)
            AS MART_NET_GENERATION,

        SUM(POSITIVE_GENERATION_MWH)
            AS MART_POSITIVE_GENERATION,

        SUM(NEGATIVE_GENERATION_MWH)
            AS MART_NEGATIVE_GENERATION

    FROM {{ ref('mart_generation_mix') }}

    GROUP BY

        SOURCE_TRANSFER_RUN_ID,

        FUEL_CLASSIFICATION_VERSION,

        ANALYTICAL_SCOPE,

        TIME_SCOPE

),

expected_scopes AS (

    SELECT

        COLUMN1 AS ANALYTICAL_SCOPE,

        COLUMN2 AS TIME_SCOPE

    FROM VALUES

        ('ALL_AUTHORITIES', 'ALL_TIME'),

        ('ALL_AUTHORITIES', 'MONTHLY'),

        ('BALANCING_AUTHORITY', 'ALL_TIME'),

        ('BALANCING_AUTHORITY', 'MONTHLY')

),

expected_totals AS (

    SELECT

        s.*,

        e.ANALYTICAL_SCOPE,
        e.TIME_SCOPE

    FROM source_totals s

    CROSS JOIN expected_scopes e

)

SELECT

    e.ANALYTICAL_SCOPE,
    e.TIME_SCOPE,

    e.SOURCE_RECORDS,
    m.MART_RECORDS,

    e.SOURCE_NET_GENERATION,
    m.MART_NET_GENERATION,

    e.INVALID_HOURLY_INTERVALS

FROM expected_totals e

FULL OUTER JOIN mart_totals m

    ON e.SOURCE_TRANSFER_RUN_ID =
        m.SOURCE_TRANSFER_RUN_ID

    AND e.FUEL_CLASSIFICATION_VERSION =
        m.FUEL_CLASSIFICATION_VERSION

    AND e.ANALYTICAL_SCOPE =
        m.ANALYTICAL_SCOPE

    AND e.TIME_SCOPE =
        m.TIME_SCOPE

WHERE

    e.SOURCE_TRANSFER_RUN_ID IS NULL

    OR m.SOURCE_TRANSFER_RUN_ID IS NULL

    OR e.INVALID_HOURLY_INTERVALS <> 0

    OR e.SOURCE_RECORDS IS DISTINCT FROM
        m.MART_RECORDS

    OR e.SOURCE_NET_GENERATION IS DISTINCT FROM
        m.MART_NET_GENERATION

    OR e.SOURCE_POSITIVE_GENERATION
        IS DISTINCT FROM
        m.MART_POSITIVE_GENERATION

    OR e.SOURCE_NEGATIVE_GENERATION
        IS DISTINCT FROM
        m.MART_NEGATIVE_GENERATION
