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
    temperature_2m,
    relative_humidity_2m,
    precipitation_probability,
    precipitation,
    wind_speed_10m,
    weather_code
FROM {{ source('silver', 'weather_forecast_hourly') }}
