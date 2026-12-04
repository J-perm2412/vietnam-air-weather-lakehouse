SELECT
    province_id || '_' || CAST(observed_at AS VARCHAR) AS observation_id,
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
    ingested_at_utc
FROM {{ source('silver', 'weather_hourly') }}
