{{ config(
    materialized='table',
    tags=['milestone_10', 'anomaly_event_fact']
) }}

WITH flagged_hours AS (

    SELECT

        HOURLY_ANOMALY_KEY,

        BALANCING_AUTHORITY_KEY,

        HOUR_START_UTC,
        HOUR_ENDING_UTC,

        FLAGGED_SIGNAL_COUNT,
        EXTREME_SIGNAL_COUNT,
        ELIGIBLE_SIGNAL_COUNT,

        SIGNAL_BITMASK,

        IS_EXTREME_ANOMALY,
        IS_MULTI_SIGNAL_ANOMALY,
        IS_ALL_SIGNAL_ANOMALY,

        SOURCE_TRANSFER_RUN_ID,

        ANALYTICAL_RULE_VERSION,
        BASELINE_RULE_VERSION,
        SIGNAL_RULE_VERSION,
        UNIFIED_RULE_VERSION

    FROM {{ ref('fct_hourly_anomaly') }}

    WHERE IS_ANOMALOUS_HOUR

),

temporal_boundaries AS (

    SELECT

        *,

        LAG(HOUR_ENDING_UTC) OVER (

            PARTITION BY

                BALANCING_AUTHORITY_KEY,
                SOURCE_TRANSFER_RUN_ID,
                ANALYTICAL_RULE_VERSION,
                BASELINE_RULE_VERSION,
                SIGNAL_RULE_VERSION,
                UNIFIED_RULE_VERSION

            ORDER BY HOUR_ENDING_UTC

        ) AS PREVIOUS_ANOMALY_HOUR

    FROM flagged_hours

),

event_boundaries AS (

    SELECT

        *,

        CASE

            WHEN PREVIOUS_ANOMALY_HOUR IS NULL

                OR PREVIOUS_ANOMALY_HOUR <>
                    DATEADD(
                        HOUR,
                        -1,
                        HOUR_ENDING_UTC
                    )

                THEN 1

            ELSE 0

        END AS NEW_EVENT_FLAG

    FROM temporal_boundaries

),

event_assignment AS (

    SELECT

        *,

        SUM(NEW_EVENT_FLAG) OVER (

            PARTITION BY

                BALANCING_AUTHORITY_KEY,
                SOURCE_TRANSFER_RUN_ID,
                ANALYTICAL_RULE_VERSION,
                BASELINE_RULE_VERSION,
                SIGNAL_RULE_VERSION,
                UNIFIED_RULE_VERSION

            ORDER BY HOUR_ENDING_UTC

            ROWS BETWEEN UNBOUNDED PRECEDING
                AND CURRENT ROW

        ) AS EVENT_SEQUENCE

    FROM event_boundaries

),

event_aggregation AS (

    SELECT

        BALANCING_AUTHORITY_KEY,

        SOURCE_TRANSFER_RUN_ID,

        ANALYTICAL_RULE_VERSION,
        BASELINE_RULE_VERSION,
        SIGNAL_RULE_VERSION,
        UNIFIED_RULE_VERSION,

        EVENT_SEQUENCE,

        MIN(HOUR_START_UTC)
            AS EVENT_START_UTC,

        MAX(HOUR_ENDING_UTC)
            AS EVENT_END_UTC,

        MIN(HOUR_ENDING_UTC)
            AS FIRST_FLAGGED_HOUR_ENDING,

        MAX(HOUR_ENDING_UTC)
            AS LAST_FLAGGED_HOUR_ENDING,

        MIN_BY(
            HOURLY_ANOMALY_KEY,
            HOUR_ENDING_UTC
        ) AS FIRST_HOURLY_ANOMALY_KEY,

        MAX_BY(
            HOURLY_ANOMALY_KEY,
            HOUR_ENDING_UTC
        ) AS LAST_HOURLY_ANOMALY_KEY,

        COUNT(*) AS EVENT_DURATION_HOURS,

        SUM(FLAGGED_SIGNAL_COUNT)
            AS EVENT_FLAG_OCCURRENCES,

        SUM(EXTREME_SIGNAL_COUNT)
            AS EVENT_EXTREME_OCCURRENCES,

        SUM(
            IFF(IS_EXTREME_ANOMALY, 1, 0)
        ) AS EXTREME_HOURS,

        SUM(
            IFF(IS_MULTI_SIGNAL_ANOMALY, 1, 0)
        ) AS MULTI_SIGNAL_HOURS,

        SUM(
            IFF(IS_ALL_SIGNAL_ANOMALY, 1, 0)
        ) AS ALL_SIGNAL_HOURS,

        MAX(FLAGGED_SIGNAL_COUNT)
            AS MAX_SIMULTANEOUS_SIGNALS,

        MIN(ELIGIBLE_SIGNAL_COUNT)
            AS MIN_ELIGIBLE_SIGNALS,

        BITOR_AGG(SIGNAL_BITMASK)
            AS EVENT_SIGNAL_BITMASK

    FROM event_assignment

    GROUP BY

        BALANCING_AUTHORITY_KEY,

        SOURCE_TRANSFER_RUN_ID,

        ANALYTICAL_RULE_VERSION,
        BASELINE_RULE_VERSION,
        SIGNAL_RULE_VERSION,
        UNIFIED_RULE_VERSION,

        EVENT_SEQUENCE

),

classified_events AS (

    SELECT

        *,

        CASE

            WHEN EVENT_EXTREME_OCCURRENCES > 0

                THEN 'P1_EXTREME_EVENT'

            ELSE 'P2_SIGNIFICANT_EVENT'

        END AS EVENT_PRIORITY,

        CASE

            WHEN EVENT_DURATION_HOURS = 1

                THEN 'ISOLATED_EVENT'

            WHEN EVENT_DURATION_HOURS <= 5

                THEN 'SHORT_DURATION_EVENT'

            WHEN EVENT_DURATION_HOURS <= 23

                THEN 'SUSTAINED_EVENT'

            ELSE 'PROLONGED_EVENT'

        END AS DURATION_CLASSIFICATION,

        MULTI_SIGNAL_HOURS > 0
            AS IS_MULTI_SIGNAL_EVENT,

        EVENT_DURATION_HOURS >= 24
            AS IS_PROLONGED_EVENT,

        '1.0.0' AS EVENT_RULE_VERSION

    FROM event_aggregation

)

SELECT

    SHA2(

        TO_JSON(

            ARRAY_CONSTRUCT(

                BALANCING_AUTHORITY_KEY,

                TO_CHAR(
                    EVENT_START_UTC,
                    'YYYY-MM-DD"T"HH24:MI:SS'
                ),

                ANALYTICAL_RULE_VERSION,
                BASELINE_RULE_VERSION,
                SIGNAL_RULE_VERSION,
                UNIFIED_RULE_VERSION,
                EVENT_RULE_VERSION

            )

        ),

        256

    ) AS ANOMALY_EVENT_KEY,

    *

FROM classified_events
