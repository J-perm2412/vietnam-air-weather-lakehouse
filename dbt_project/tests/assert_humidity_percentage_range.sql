SELECT
    observation_id,
    province_id,
    observed_at,
    relative_humidity_2m
FROM {{ ref('fct_air_weather_hourly') }}
WHERE
    relative_humidity_2m IS NOT NULL
    AND (relative_humidity_2m < 0 OR relative_humidity_2m > 100)
