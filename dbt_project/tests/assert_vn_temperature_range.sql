SELECT
    observation_id,
    province_id,
    observed_at,
    temperature_2m
FROM {{ ref('fct_air_weather_hourly') }}
WHERE
    temperature_2m IS NOT NULL
    AND (temperature_2m < -5.0 OR temperature_2m > 50.0)
