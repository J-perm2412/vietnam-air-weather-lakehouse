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
)

SELECT
    c.*,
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
    ROUND(c.temperature_2m - c.dew_point_2m, 2) AS dew_point_spread,
    CASE
        WHEN
            c.temperature_2m IS NULL
            OR c.dew_point_2m IS NULL
            OR c.relative_humidity_2m IS NULL
            THEN NULL
        WHEN
            (c.temperature_2m - c.dew_point_2m) <= 2.0
            AND c.relative_humidity_2m >= 85.0
            THEN TRUE
        ELSE FALSE
    END AS is_muggy_humid,
    CASE
        WHEN c.pm2_5 IS NOT NULL AND c.pm10 IS NOT NULL AND c.pm10 > 0
            THEN ROUND(LEAST(c.pm2_5 / c.pm10, 1.0), 3)
        ELSE NULL
    END AS pm25_to_pm10_ratio,
    ROUND(
        AVG(c.pm2_5) OVER (
            PARTITION BY c.province_id
            ORDER BY c.observed_at
            ROWS BETWEEN 23 PRECEDING AND CURRENT ROW
        ),
        2
    ) AS pm25_rolling_24h,
    ROUND(
        GREATEST(
            0.0,
            LEAST(
                100.0,
                100.0
                - COALESCE(LEAST(GREATEST(c.us_aqi - 25.0, 0.0) * 0.4, 60.0), 0.0)
                - CASE
                    WHEN COALESCE(c.apparent_temperature, c.temperature_2m) > 33.0
                        THEN LEAST(
                            (COALESCE(c.apparent_temperature, c.temperature_2m) - 33.0) * 3.0,
                            20.0
                        )
                    WHEN COALESCE(c.apparent_temperature, c.temperature_2m) < 15.0
                        THEN LEAST(
                            (15.0 - COALESCE(c.apparent_temperature, c.temperature_2m)) * 2.0,
                            15.0
                        )
                    ELSE 0.0
                END
                - CASE
                    WHEN COALESCE(c.precipitation, 0.0) >= 5.0 THEN 20.0
                    WHEN COALESCE(c.precipitation, 0.0) > 0.2 THEN 10.0
                    ELSE 0.0
                END
                - COALESCE(GREATEST(c.uv_index - 5.0, 0.0) * 2.5, 0.0)
            )
        ),
        1
    ) AS outdoor_activity_score
FROM combined AS c
LEFT JOIN thresholds AS t
    ON
        CASE
            WHEN c.us_aqi IS NOT NULL AND c.us_aqi < 0 THEN 0
            ELSE CAST(ROUND(c.us_aqi, 0) AS INTEGER)
        END BETWEEN t.us_aqi_min AND t.us_aqi_max
