SELECT *
FROM {{ ref('stg_weather_hourly') }}
WHERE TRANSFER_RUN_ID = '{{ get_transfer_run_id() }}'
