WITH daily_agg AS (
    SELECT
        CAST(f.observed_date AS VARCHAR) || '_' || f.province_id AS daily_province_id,
        f.observed_date,
        f.province_id,
        p.province_name,
        p.region,
        COUNT(*) AS hours_observed,
        ROUND(AVG(f.pm2_5), 2) AS avg_pm2_5,
        ROUND(MAX(f.pm2_5), 2) AS max_pm2_5,
        ROUND(AVG(f.pm10), 2) AS avg_pm10,
        ROUND(AVG(f.us_aqi), 1) AS avg_us_aqi,
        ROUND(MAX(f.us_aqi), 1) AS max_us_aqi,
        ROUND(AVG(f.temperature_2m), 2) AS avg_temperature_2m,
        ROUND(MIN(f.temperature_2m), 2) AS min_temperature_2m,
        ROUND(MAX(f.temperature_2m), 2) AS max_temperature_2m,
        ROUND(AVG(f.relative_humidity_2m), 1) AS avg_relative_humidity_2m,
        ROUND(SUM(COALESCE(f.precipitation, 0)), 2) AS total_precipitation,
        ROUND(AVG(f.wind_speed_10m), 2) AS avg_wind_speed_10m,
        ROUND(AVG(f.apparent_temperature), 2) AS avg_apparent_temperature,
        ROUND(MAX(f.apparent_temperature), 2) AS max_apparent_temperature,
        ROUND(AVG(f.dew_point_2m), 2) AS avg_dew_point_2m,
        ROUND(AVG(f.surface_pressure), 1) AS avg_surface_pressure,
        ROUND(AVG(f.cloud_cover), 1) AS avg_cloud_cover,
        ROUND(MAX(f.uv_index), 2) AS max_uv_index,
        ROUND(AVG(f.dust), 2) AS avg_dust,
        ROUND(AVG(f.pm25_to_pm10_ratio), 3) AS avg_pm25_to_pm10_ratio,
        ROUND(AVG(f.outdoor_activity_score), 1) AS avg_outdoor_score,
        CAST(SUM(CASE WHEN f.is_muggy_humid THEN 1 ELSE 0 END) AS INTEGER) AS muggy_hours,
        {{ safe_corr('f.wind_speed_10m', 'f.pm2_5') }} AS corr_wind_pm2_5,
        {{ safe_corr('f.precipitation', 'f.pm2_5') }} AS corr_precip_pm2_5,
        {{ safe_corr('f.surface_pressure', 'f.pm2_5') }} AS corr_pressure_pm2_5,
        {{ safe_corr('f.uv_index', 'f.ozone') }} AS corr_uv_ozone
    FROM {{ ref('fct_air_weather_hourly') }} AS f
    INNER JOIN {{ ref('dim_provinces') }} AS p
        ON f.province_id = p.province_id
    GROUP BY
        f.observed_date,
        f.province_id,
        p.province_name,
        p.region
)

SELECT
    d.*,
    DENSE_RANK() OVER (
        PARTITION BY d.observed_date
        ORDER BY d.avg_pm2_5 DESC NULLS LAST
    ) AS daily_pollution_rank,
    DENSE_RANK() OVER (
        PARTITION BY d.observed_date, d.region
        ORDER BY d.avg_pm2_5 DESC NULLS LAST
    ) AS regional_pollution_rank,
    t.category_en AS daily_aqi_category_en,
    t.category_vi AS daily_aqi_category_vi
FROM daily_agg AS d
LEFT JOIN {{ ref('dim_aqi_thresholds') }} AS t
    ON CASE
        WHEN d.avg_us_aqi IS NOT NULL AND d.avg_us_aqi < 0 THEN 0
        ELSE CAST(ROUND(d.avg_us_aqi, 0) AS INTEGER)
    END BETWEEN t.us_aqi_min AND t.us_aqi_max
ORDER BY d.observed_date, daily_pollution_rank
