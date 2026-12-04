SELECT
    province_id,
    province_name,
    city_center,
    region,
    CAST(latitude AS DOUBLE) AS latitude,
    CAST(longitude AS DOUBLE) AS longitude
FROM {{ ref('dim_provinces_seed') }}
