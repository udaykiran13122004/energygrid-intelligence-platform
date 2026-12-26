{{ config(
    tags=['milestone_10', 'fuel_generation']
) }}

WITH reporting_coverage AS (

    SELECT

        BALANCING_AUTHORITY_KEY,
        HOUR_KEY,
        FUEL_FAMILY,

        SUM(

            IFF(
                REPORTING_GRANULARITY = 'GENERAL',
                1,
                0
            )

        ) AS GENERAL_RECORDS,

        SUM(

            IFF(
                REPORTING_GRANULARITY = 'DETAIL',
                1,
                0
            )

        ) AS DETAIL_RECORDS

    FROM {{ ref('int_fuel_generation_classified') }}

    WHERE FUEL_FAMILY IN (

        'HYDRO',
        'SOLAR',
        'WIND'

    )

    GROUP BY

        BALANCING_AUTHORITY_KEY,
        HOUR_KEY,
        FUEL_FAMILY

)

SELECT *

FROM reporting_coverage

WHERE GENERAL_RECORDS > 0

  AND DETAIL_RECORDS > 0
