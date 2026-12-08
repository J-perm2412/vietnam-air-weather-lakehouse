WITH weather_fc AS (
    SELECT * FROM {{ ref('stg_weather_forecast_hourly') }}
),

aqi_fc AS (
    SELECT * FROM {{ ref('stg_aqi_forecast_hourly') }}
),

thresholds AS (
    SELECT * FROM {{ ref('dim_aqi_thresholds') }}
)

SELECT
    w.forecast_id,
    w.province_id,
    w.province_name,
    w.region,
    w.latitude,
    w.longitude,
    w.issued_date,
    w.issued_at_utc,
    w.forecast_at,
    w.forecast_at_utc,
    w.forecast_date,
    w.forecast_hour,
    w.lead_hours,
    w.temperature_2m,
    w.relative_humidity_2m,
    w.precipitation_probability,
    w.precipitation,
    w.wind_speed_10m,
    w.weather_code,
    w.apparent_temperature,
    w.dew_point_2m,
    w.wind_direction_10m,
    w.surface_pressure,
    w.cloud_cover,
    a.pm2_5,
    a.pm10,
    a.us_aqi,
    a.european_aqi,
    a.uv_index,
    t.aqi_category_id,
    t.category_en AS aqi_category_en,
    t.category_vi AS aqi_category_vi
FROM weather_fc AS w
LEFT JOIN aqi_fc AS a
    ON
        w.province_id = a.province_id
        AND w.issued_date = a.issued_date
        AND w.forecast_at = a.forecast_at
LEFT JOIN thresholds AS t
    ON
        CASE
            WHEN a.us_aqi IS NOT NULL AND a.us_aqi < 0 THEN 0
            ELSE CAST(ROUND(a.us_aqi, 0) AS INTEGER)
        END BETWEEN t.us_aqi_min AND t.us_aqi_max
