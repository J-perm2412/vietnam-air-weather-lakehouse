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
        a.pm2_5,
        a.pm10,
        a.carbon_monoxide,
        a.nitrogen_dioxide,
        a.sulphur_dioxide,
        a.ozone,
        a.us_aqi,
        a.european_aqi,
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
    t.category_vi AS aqi_category_vi
FROM combined AS c
LEFT JOIN thresholds AS t
    ON CASE
        WHEN c.us_aqi IS NOT NULL AND c.us_aqi < 0 THEN 0
        ELSE CAST(ROUND(c.us_aqi, 0) AS INTEGER)
    END BETWEEN t.us_aqi_min AND t.us_aqi_max
