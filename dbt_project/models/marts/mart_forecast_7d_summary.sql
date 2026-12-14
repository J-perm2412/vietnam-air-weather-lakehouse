WITH weather_mode_counts AS (
    SELECT
        f.issued_date,
        f.forecast_date,
        f.province_id,
        f.weather_code,
        ROW_NUMBER() OVER (
            PARTITION BY f.issued_date, f.forecast_date, f.province_id
            ORDER BY COUNT(*) DESC, f.weather_code ASC NULLS LAST
        ) AS rn
    FROM {{ ref('fct_weather_forecast_hourly') }} AS f
    WHERE f.weather_code IS NOT NULL
    GROUP BY
        f.issued_date,
        f.forecast_date,
        f.province_id,
        f.weather_code
),

weather_mode AS (
    SELECT
        issued_date,
        forecast_date,
        province_id,
        weather_code AS dominant_weather_code
    FROM weather_mode_counts
    WHERE rn = 1
),

daily_agg AS (
    SELECT
        CAST(f.forecast_date AS VARCHAR) || '_' || f.province_id AS daily_forecast_id,
        f.issued_date,
        f.forecast_date,
        CAST(
            DATE_DIFF('day', f.issued_date, f.forecast_date) AS INTEGER
        ) AS forecast_day_offset,
        f.province_id,
        p.province_name,
        p.region,
        COUNT(*) AS hours_forecasted,
        ROUND(MIN(f.temperature_2m), 2) AS min_temperature_2m,
        ROUND(AVG(f.temperature_2m), 2) AS avg_temperature_2m,
        ROUND(MAX(f.temperature_2m), 2) AS max_temperature_2m,
        ROUND(AVG(f.relative_humidity_2m), 1) AS avg_relative_humidity_2m,
        ROUND(MAX(f.precipitation_probability), 1) AS max_precipitation_probability,
        ROUND(SUM(COALESCE(f.precipitation, 0)), 2) AS total_precipitation,
        ROUND(AVG(f.wind_speed_10m), 2) AS avg_wind_speed_10m,
        ROUND(MAX(f.wind_speed_10m), 2) AS max_wind_speed_10m,
        ROUND(MAX(f.apparent_temperature), 2) AS max_apparent_temperature,
        ROUND(AVG(f.cloud_cover), 1) AS avg_cloud_cover,
        ROUND(AVG(f.pm2_5), 2) AS avg_pm2_5,
        ROUND(MAX(f.pm2_5), 2) AS max_pm2_5,
        ROUND(AVG(f.us_aqi), 1) AS avg_us_aqi,
        ROUND(MAX(f.us_aqi), 1) AS max_us_aqi,
        ROUND(MAX(f.uv_index), 2) AS max_uv_index
    FROM {{ ref('fct_weather_forecast_hourly') }} AS f
    INNER JOIN {{ ref('dim_provinces') }} AS p
        ON f.province_id = p.province_id
    GROUP BY
        f.issued_date,
        f.forecast_date,
        f.province_id,
        p.province_name,
        p.region
)

SELECT
    d.*,
    wm.dominant_weather_code,
    CASE
        WHEN d.total_precipitation >= 25.0 THEN 'Heavy Rain'
        WHEN d.max_temperature_2m >= 36.0 THEN 'Heat Alert'
        WHEN d.max_us_aqi >= 151.0 THEN 'Unhealthy AQI'
        WHEN d.max_uv_index >= 8.0 THEN 'High UV'
        ELSE 'Normal'
    END AS weather_alert
FROM daily_agg AS d
LEFT JOIN weather_mode AS wm
    ON
        d.issued_date = wm.issued_date
        AND d.forecast_date = wm.forecast_date
        AND d.province_id = wm.province_id
ORDER BY d.forecast_date, d.province_id
