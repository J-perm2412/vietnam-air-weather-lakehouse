SELECT
    province_id || '_' || CAST(issued_date AS VARCHAR) || '_' || CAST(forecast_at AS VARCHAR)
        AS forecast_id,
    province_id,
    province_name,
    region,
    latitude,
    longitude,
    issued_date,
    issued_at_utc,
    forecast_at,
    forecast_at_utc,
    forecast_date,
    forecast_hour,
    lead_hours,
    pm2_5,
    pm10,
    us_aqi,
    european_aqi,
    uv_index
FROM {{ source('silver', 'aqi_forecast_hourly') }}
