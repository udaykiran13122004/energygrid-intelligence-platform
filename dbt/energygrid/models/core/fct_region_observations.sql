SELECT
    s.*,
    b.BALANCING_AUTHORITY_KEY,
    h.HOUR_KEY,
    m.MEASUREMENT_KEY

FROM {{ ref('int_region_observations') }} s

LEFT JOIN {{ ref('dim_balancing_authority') }} b
    ON s.BALANCING_AUTHORITY = b.BALANCING_AUTHORITY

LEFT JOIN {{ ref('dim_utc_hour') }} h
    ON s.HOUR_START_UTC = h.HOUR_START_UTC

LEFT JOIN {{ ref('dim_measurement') }} m
    ON m.DATASET = 'region'
    AND s.MEASUREMENT_TYPE = m.MEASUREMENT_TYPE
    AND s.MEASUREMENT_CODE = m.MEASUREMENT_CODE
    AND s.MEASUREMENT_VARIANT = m.MEASUREMENT_VARIANT
    AND s.SOURCE_UNITS = m.SOURCE_UNITS
