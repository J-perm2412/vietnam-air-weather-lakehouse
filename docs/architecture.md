# Kiến trúc & Thiết kế Hệ thống (v1.0.0)

## 1. Kiến trúc Medallion Lakehouse

```mermaid
flowchart LR
    API["Open-Meteo APIs<br/>(Weather & Air Quality)"] -->|"Python + Pydantic"| BRONZE
    subgraph MINIO["MinIO (S3-Compatible Object Storage)"]
        BRONZE["Bronze Layer<br/>Hive-partitioned JSON"]
        SILVER["Silver Layer<br/>ZSTD Parquet (Deduplicated)"]
        GOLD["Gold Layer<br/>Star Schema Parquet"]
    end
    BRONZE -->|"DuckDB httpfs + UNNEST"| SILVER
    SILVER -->|"dbt-duckdb + Quality Tests"| GOLD
    GOLD --> BI["Streamlit + Plotly Dashboard"]
    AF["Apache Airflow (LocalExecutor + Postgres)"] -.->|"Daily Schedule & Backfill"| BRONZE
```

---

## 2. Sơ đồ Star Schema tầng Gold

```mermaid
erDiagram
    dim_provinces ||--o{ fct_air_weather_hourly : "province_id"
    dim_date ||--o{ fct_air_weather_hourly : "observed_date"
    dim_aqi_thresholds ||--o{ fct_air_weather_hourly : "aqi_category_id"
    dim_provinces ||--o{ mart_daily_city_ranking : "province_id"
    dim_date ||--o{ mart_daily_city_ranking : "observed_date"
    dim_provinces ||--o{ fct_weather_forecast_hourly : "province_id"
    dim_aqi_thresholds ||--o{ fct_weather_forecast_hourly : "aqi_category_id"
    dim_provinces ||--o{ mart_forecast_7d_summary : "province_id"
    dim_provinces ||--o{ mart_forecast_accuracy : "province_id"

    dim_provinces {
        string province_id PK
        string province_name
        string city_center
        string region
        double latitude
        double longitude
    }

    dim_date {
        date observed_date PK
        int date_key
        int year
        int month
        int day
        int iso_day_of_week
        boolean is_weekend
        string season_vn
    }

    dim_aqi_thresholds {
        int aqi_category_id PK
        string category_en
        string category_vi
        int us_aqi_min
        int us_aqi_max
    }

    fct_air_weather_hourly {
        string observation_id PK
        string province_id FK
        date observed_date FK
        timestamp observed_at
        int observed_hour
        int aqi_category_id FK
        double temperature_2m
        double apparent_temperature
        double dew_point_2m
        double relative_humidity_2m
        double precipitation
        double wind_speed_10m
        double wind_direction_10m
        string wind_compass_dir
        double surface_pressure
        double cloud_cover
        boolean is_muggy_humid
        double pm2_5
        double pm10
        double pm25_to_pm10_ratio
        double pm25_rolling_24h
        double us_aqi
        double uv_index
        double dust
        double outdoor_activity_score
    }

    mart_daily_city_ranking {
        string daily_province_id PK
        date observed_date FK
        string province_id FK
        double avg_pm2_5
        double avg_us_aqi
        double avg_apparent_temperature
        double max_uv_index
        double avg_pm25_to_pm10_ratio
        double avg_outdoor_score
        int muggy_hours
        double corr_wind_pm2_5
        double corr_precip_pm2_5
        double corr_pressure_pm2_5
        double corr_uv_ozone
        int daily_pollution_rank
        int regional_pollution_rank
    }

    fct_weather_forecast_hourly {
        string forecast_id PK
        string province_id FK
        date issued_date
        date forecast_date
        timestamp forecast_at
        int lead_hours
        int aqi_category_id FK
        double temperature_2m
        double apparent_temperature
        double precipitation_probability
        double precipitation
        double wind_speed_10m
        double wind_direction_10m
        double pm2_5
        double us_aqi
        double uv_index
    }

    mart_forecast_7d_summary {
        string daily_forecast_id PK
        date issued_date
        date forecast_date
        string province_id FK
        double min_temperature_2m
        double max_temperature_2m
        double max_apparent_temperature
        double max_precipitation_probability
        double total_precipitation
        double avg_us_aqi
        double max_uv_index
        int dominant_weather_code
        string weather_alert
    }

    mart_forecast_accuracy {
        string accuracy_id PK
        date issued_date
        date forecast_date
        string province_id FK
        int matched_hours
        double temp_mae
        double temp_rmse
        double temp_bias
        double pm25_mae
        double precip_mae
    }
```
