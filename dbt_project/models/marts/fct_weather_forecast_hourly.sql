WITH latest_issue AS (
    SELECT MAX(issued_date) AS max_issued_date
    FROM {{ ref('int_forecast_hourly_combined') }}
)

SELECT
    f.forecast_id,
    f.province_id,
    f.issued_date,
    f.issued_at_utc,
    f.forecast_at,
    f.forecast_at_utc,
    f.forecast_date,
    f.forecast_hour,
    f.lead_hours,
    f.temperature_2m,
    f.relative_humidity_2m,
    f.precipitation_probability,
    f.precipitation,
    f.wind_speed_10m,
    f.weather_code,
    f.apparent_temperature,
    f.dew_point_2m,
    f.wind_direction_10m,
    f.surface_pressure,
    f.cloud_cover,
    f.pm2_5,
    f.pm10,
    f.us_aqi,
    f.european_aqi,
    f.uv_index,
    f.aqi_category_id,
    f.aqi_category_en,
    f.aqi_category_vi
FROM {{ ref('int_forecast_hourly_combined') }} AS f
INNER JOIN latest_issue AS l
    ON f.issued_date = l.max_issued_date
