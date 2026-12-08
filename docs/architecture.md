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
        double relative_humidity_2m
        double precipitation
        double wind_speed_10m
        double pm2_5
        double us_aqi
    }

    mart_daily_city_ranking {
        string daily_province_id PK
        date observed_date FK
        string province_id FK
        double avg_pm2_5
        double avg_us_aqi
        double corr_wind_pm2_5
        double corr_precip_pm2_5
        int daily_pollution_rank
        int regional_pollution_rank
    }
```
