SELECT
    daily_province_id,
    observed_date,
    province_id,
    hours_observed
FROM {{ ref('mart_daily_city_ranking') }}
WHERE hours_observed < 24
