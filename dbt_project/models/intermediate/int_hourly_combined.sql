WITH weather AS (
    SELECT * FROM {{ ref('stg_weather_hourly') }}
),

aqi AS (
    SELECT * FROM {{ ref('stg_aqi_hourly') }}
),

thresholds AS (
    SELECT * FROM {{ ref('dim_aqi_thresholds') }}
),

combined AS (
    SELECT
        COALESCE(w.observation_id, a.observation_id) AS observation_id,
        COALESCE(w.province_id, a.province_id) AS province_id,
        COALESCE(w.province_name, a.province_name) AS province_name,
        COALESCE(w.region, a.region) AS region,
        COALESCE(w.latitude, a.latitude) AS latitude,
        COALESCE(w.longitude, a.longitude) AS longitude,
        COALESCE(w.observed_at, a.observed_at) AS observed_at,
        COALESCE(w.observed_at_utc, a.observed_at_utc) AS observed_at_utc,
        COALESCE(w.observed_date, a.observed_date) AS observed_date,
        COALESCE(w.observed_hour, a.observed_hour) AS observed_hour,
        w.temperature_2m,
        w.relative_humidity_2m,
        w.precipitation,
        w.wind_speed_10m,
        w.weather_code,
        w.apparent_temperature,
        w.dew_point_2m,
        w.wind_direction_10m,
        w.surface_pressure,
        w.cloud_cover,
        COALESCE(w.apparent_temperature, w.temperature_2m) AS effective_temp,
        ROUND(w.temperature_2m - w.dew_point_2m, 2) AS dew_point_spread,
        a.pm2_5,
        a.pm10,
        a.carbon_monoxide,
        a.nitrogen_dioxide,
        a.sulphur_dioxide,
        a.ozone,
        a.us_aqi,
        a.european_aqi,
        a.uv_index,
        a.dust,
        GREATEST(
            COALESCE(w.ingested_at_utc, a.ingested_at_utc),
            COALESCE(a.ingested_at_utc, w.ingested_at_utc)
        ) AS ingested_at_utc
    FROM weather AS w
    FULL OUTER JOIN aqi AS a
        ON
            w.province_id = a.province_id
            AND w.observed_at = a.observed_at
),

enriched AS (
    SELECT
        c.observation_id,
        c.province_id,
        c.province_name,
        c.region,
        c.latitude,
        c.longitude,
        c.observed_at,
        c.observed_at_utc,
        c.observed_date,
        c.observed_hour,
        c.temperature_2m,
        c.relative_humidity_2m,
        c.precipitation,
        c.wind_speed_10m,
        c.weather_code,
        c.apparent_temperature,
        c.dew_point_2m,
        c.wind_direction_10m,
        c.surface_pressure,
        c.cloud_cover,
        c.dew_point_spread,
        c.pm2_5,
        c.pm10,
        c.carbon_monoxide,
        c.nitrogen_dioxide,
        c.sulphur_dioxide,
        c.ozone,
        c.us_aqi,
        c.european_aqi,
        c.uv_index,
        c.dust,
        c.ingested_at_utc,
        t.aqi_category_id,
        t.category_en AS aqi_category_en,
        t.category_vi AS aqi_category_vi,
        CASE
            WHEN c.wind_direction_10m IS NULL THEN NULL
            WHEN c.wind_direction_10m >= 337.5 OR c.wind_direction_10m < 22.5 THEN 'N'
            WHEN c.wind_direction_10m < 67.5 THEN 'NE'
            WHEN c.wind_direction_10m < 112.5 THEN 'E'
            WHEN c.wind_direction_10m < 157.5 THEN 'SE'
            WHEN c.wind_direction_10m < 202.5 THEN 'S'
            WHEN c.wind_direction_10m < 247.5 THEN 'SW'
            WHEN c.wind_direction_10m < 292.5 THEN 'W'
            ELSE 'NW'
        END AS wind_compass_dir,
        CASE
            WHEN c.relative_humidity_2m IS NULL OR c.dew_point_spread IS NULL THEN NULL
            WHEN c.dew_point_spread <= 2.0 AND c.relative_humidity_2m >= 85.0 THEN TRUE
            ELSE FALSE
        END AS is_muggy_humid,
        CASE
            WHEN c.pm2_5 IS NOT NULL AND c.pm10 > 0 THEN ROUND(LEAST(c.pm2_5 / c.pm10, 1.0), 3)
        END AS pm25_to_pm10_ratio,
        ROUND(
            AVG(c.pm2_5) OVER (
                PARTITION BY c.province_id
                ORDER BY c.observed_at
                RANGE BETWEEN INTERVAL 23 HOUR PRECEDING AND CURRENT ROW
            ),
            2
        ) AS pm25_rolling_24h,
        COALESCE(LEAST(GREATEST(c.us_aqi - 25.0, 0.0) * 0.4, 60.0), 0.0) AS aqi_penalty,
        CASE
            WHEN c.effective_temp > 33.0 THEN LEAST((c.effective_temp - 33.0) * 3.0, 20.0)
            WHEN c.effective_temp < 15.0 THEN LEAST((15.0 - c.effective_temp) * 2.0, 15.0)
            ELSE 0.0
        END AS temp_penalty,
        CASE
            WHEN COALESCE(c.precipitation, 0.0) >= 5.0 THEN 20.0
            WHEN COALESCE(c.precipitation, 0.0) > 0.2 THEN 10.0
            ELSE 0.0
        END AS rain_penalty,
        COALESCE(GREATEST(c.uv_index - 5.0, 0.0) * 2.5, 0.0) AS uv_penalty
    FROM combined AS c
    LEFT JOIN thresholds AS t
        ON
            CASE
                WHEN c.us_aqi IS NOT NULL AND c.us_aqi < 0 THEN 0
                ELSE CAST(ROUND(c.us_aqi, 0) AS INTEGER)
            END BETWEEN t.us_aqi_min AND t.us_aqi_max
)

SELECT
    observation_id,
    province_id,
    province_name,
    region,
    latitude,
    longitude,
    observed_at,
    observed_at_utc,
    observed_date,
    observed_hour,
    temperature_2m,
    relative_humidity_2m,
    precipitation,
    wind_speed_10m,
    weather_code,
    apparent_temperature,
    dew_point_2m,
    wind_direction_10m,
    surface_pressure,
    cloud_cover,
    dew_point_spread,
    pm2_5,
    pm10,
    carbon_monoxide,
    nitrogen_dioxide,
    sulphur_dioxide,
    ozone,
    us_aqi,
    european_aqi,
    uv_index,
    dust,
    ingested_at_utc,
    aqi_category_id,
    aqi_category_en,
    aqi_category_vi,
    wind_compass_dir,
    is_muggy_humid,
    pm25_to_pm10_ratio,
    pm25_rolling_24h,
    ROUND(
        GREATEST(
            0.0,
            LEAST(100.0, 100.0 - aqi_penalty - temp_penalty - rain_penalty - uv_penalty)
        ),
        1
    ) AS outdoor_activity_score
FROM enriched
