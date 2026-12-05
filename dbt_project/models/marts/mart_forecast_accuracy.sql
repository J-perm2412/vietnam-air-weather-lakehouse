SELECT
    CAST(f.issued_date AS VARCHAR)
    || '_'
    || CAST(f.forecast_date AS VARCHAR)
    || '_'
    || f.province_id AS accuracy_id,
    f.issued_date,
    f.forecast_date,
    f.province_id,
    p.province_name,
    p.region,
    COUNT(*) AS matched_hours,
    ROUND(AVG(ABS(f.temperature_2m - a.temperature_2m)), 2) AS temp_mae,
    ROUND(SQRT(AVG(POWER(f.temperature_2m - a.temperature_2m, 2))), 2) AS temp_rmse,
    ROUND(AVG(f.temperature_2m - a.temperature_2m), 2) AS temp_bias,
    ROUND(AVG(ABS(f.pm2_5 - a.pm2_5)), 2) AS pm25_mae,
    ROUND(AVG(ABS(COALESCE(f.precipitation, 0) - COALESCE(a.precipitation, 0))), 2) AS precip_mae
FROM {{ ref('int_forecast_hourly_combined') }} AS f
INNER JOIN {{ ref('fct_air_weather_hourly') }} AS a
    ON
        f.province_id = a.province_id
        AND f.forecast_at = a.observed_at
INNER JOIN {{ ref('dim_provinces') }} AS p
    ON f.province_id = p.province_id
WHERE f.forecast_date >= f.issued_date
GROUP BY
    f.issued_date,
    f.forecast_date,
    f.province_id,
    p.province_name,
    p.region
ORDER BY f.issued_date DESC, f.forecast_date ASC, f.province_id ASC
