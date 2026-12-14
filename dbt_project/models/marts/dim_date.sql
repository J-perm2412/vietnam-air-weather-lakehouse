WITH dates AS (
    SELECT DISTINCT observed_date
    FROM {{ ref('int_hourly_combined') }}
)

SELECT
    observed_date,
    CAST(
        EXTRACT(YEAR FROM observed_date) * 10000
        + EXTRACT(MONTH FROM observed_date) * 100
        + EXTRACT(DAY FROM observed_date) AS INTEGER
    ) AS date_key,
    CAST(EXTRACT(YEAR FROM observed_date) AS INTEGER) AS year,
    CAST(EXTRACT(MONTH FROM observed_date) AS INTEGER) AS month,
    CAST(EXTRACT(DAY FROM observed_date) AS INTEGER) AS day,
    CAST({{ iso_day_of_week('observed_date') }} AS INTEGER) AS iso_day_of_week,
    CASE
        WHEN {{ iso_day_of_week('observed_date') }} IN (6, 7) THEN TRUE
        ELSE FALSE
    END AS is_weekend,
    CASE
        WHEN EXTRACT(MONTH FROM observed_date) IN (11, 12, 1, 2, 3, 4) THEN 'Dry'
        ELSE 'Rainy'
    END AS season_vn
FROM dates
ORDER BY observed_date
