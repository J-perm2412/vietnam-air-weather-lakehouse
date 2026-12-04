SELECT
    observation_id,
    province_id,
    observed_at,
    pm2_5,
    pm10,
    us_aqi,
    precipitation,
    wind_speed_10m
FROM {{ ref('fct_air_weather_hourly') }}
WHERE
    pm2_5 < 0
    OR pm10 < 0
    OR us_aqi < 0
    OR precipitation < 0
    OR wind_speed_10m < 0
