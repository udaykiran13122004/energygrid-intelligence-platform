{% set snapshots = [
    ['snap_balancing_authority', 'BALANCING_AUTHORITY_KEY'],
    ['snap_weather_station', 'WEATHER_STATION_KEY']
] %}

WITH

{% for snapshot in snapshots %}

snapshot_{{ loop.index }} AS (

    SELECT
        {{ snapshot[1] }} AS BUSINESS_KEY,
        DBT_VALID_FROM,
        DBT_VALID_TO,

        LEAD(DBT_VALID_FROM) OVER (
            PARTITION BY {{ snapshot[1] }}
            ORDER BY DBT_VALID_FROM, DBT_SCD_ID
        ) AS NEXT_VALID_FROM

    FROM {{ ref(snapshot[0]) }}

),

{% endfor %}

violations AS (

    {% for snapshot in snapshots %}

    SELECT
        '{{ snapshot[0] }}' AS snapshot_name,
        'invalid_validity_period' AS check_name,
        COUNT(*) AS failure_count

    FROM snapshot_{{ loop.index }}

    WHERE DBT_VALID_TO IS NOT NULL
      AND DBT_VALID_TO <= DBT_VALID_FROM

    UNION ALL

    SELECT
        '{{ snapshot[0] }}',
        'overlapping_versions',
        COUNT(*)

    FROM snapshot_{{ loop.index }}

    WHERE NEXT_VALID_FROM IS NOT NULL
      AND (
          DBT_VALID_TO IS NULL
          OR DBT_VALID_TO > NEXT_VALID_FROM
      )

    UNION ALL

    SELECT
        '{{ snapshot[0] }}',
        'invalid_current_version_count',
        COUNT(*)

    FROM (

        SELECT BUSINESS_KEY

        FROM snapshot_{{ loop.index }}

        GROUP BY BUSINESS_KEY

        HAVING COALESCE(
            COUNT_IF(DBT_VALID_TO IS NULL), 0
        ) <> 1

    ) AS invalid_keys

    {% if not loop.last %}
    UNION ALL
    {% endif %}

    {% endfor %}

)

SELECT *
FROM violations
WHERE failure_count > 0
