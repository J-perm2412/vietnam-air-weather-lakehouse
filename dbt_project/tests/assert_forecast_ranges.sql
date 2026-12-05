SELECT
    forecast_id,
    province_id,
    forecast_at,
    temperature_2m,
    precipitation_probability,
    precipitation,
    wind_speed_10m
FROM {{ ref('fct_weather_forecast_hourly') }}
WHERE
    (temperature_2m IS NOT NULL AND (temperature_2m < -5.0 OR temperature_2m > 50.0))
    OR (
        precipitation_probability IS NOT NULL
        AND (precipitation_probability < 0 OR precipitation_probability > 100)
    )
    OR precipitation < 0
    OR wind_speed_10m < 0
