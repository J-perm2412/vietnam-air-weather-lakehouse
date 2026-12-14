# Kiến trúc & Thiết kế Hệ thống (v1.0.0 & v2.0.0)

## 1. Kiến trúc Medallion Lakehouse

### 1.1 v1.0.0 — Lightweight Lakehouse (DuckDB)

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

### 1.2 v2.0.0 — Right-Sized Iceberg Lakehouse (Option B)

Phiên bản **v2.0.0** nâng cấp tầng Silver & Gold lên chuẩn **Apache Iceberg (format-version=2)** với ACID snapshots, schema evolution và tách biệt compute engine (`Spark local[2]` + `Trino` + `dbt-trino`) thông qua Docker Compose `profiles: ["v2"]`.

```mermaid
flowchart LR
    API["Open-Meteo APIs<br/>(Weather & Air Quality)"] -->|"Python + Pydantic"| BRONZE
    subgraph MINIO["MinIO (S3-Compatible Object Storage)"]
        BRONZE["Bronze Layer<br/>Hive-partitioned JSON"]
        WH["Iceberg Warehouse<br/>s3://lakehouse/warehouse/"]
    end
    BRONZE -->|"s3a:// JSON Read"| SPARK["lakehouse-spark<br/>(Spark local[2], 2g cap)"]
    SPARK -->|"MERGE INTO lakehouse.silver.*"| REST["lakehouse-iceberg-rest<br/>(REST Catalog, 512m)"]
    REST <-->|"Metadata & Snapshots"| WH
    WH <-->|"iceberg.silver.* -> iceberg.gold.*"| TRINO["lakehouse-trino<br/>(Single-Node, 2g / -Xmx1536m)"]
    DBT["dbt-trino<br/>(--target trino)"] -->|"SQL Models & Tests"| TRINO
    TRINO --> BI["BI / SQL Analytics"]
    AF["Airflow DAG<br/>vn_air_weather_v2_iceberg"] -.->|"Bronze + dbt-trino"| BRONZE
    AF -.->|"pool=duckdb_write"| DBT
```

#### Vì sao chọn kiến trúc Option B cho laptop 16 GB RAM?

Với khối lượng dữ liệu thực tế ~816 dòng thực đo/ngày (34 tỉnh × 24h) và ~5.700 dòng snapshot dự báo/lần phát hành, một cụm phân tán đầy đủ (`Spark Master + Worker` + `Trino` không giới hạn heap) tiêu tốn **~10 GB RAM** (dễ gây OOMKill dưới giới hạn WSL2 8 GB mặc định trên Windows 16 GB RAM). **Option B** right-size hạ tầng còn **~5.5–6.2 GB RAM peak** nhưng vẫn giữ nguyên trải nghiệm Iceberg + Spark + Trino thực tế:

| Thành phần | Cụm phân tán đầy đủ (~10 GB) | v2.0.0 Option B (~5.5–6.2 GB peak) | Lý do thiết kế |
| :--- | :--- | :--- | :--- |
| **Core v1.0** (`MinIO`, `Postgres`, `Airflow`) | ~2.5 GB | ~1.8–2.5 GB | Không nhúng Java/PySpark vào Airflow; giữ image gọn nhẹ |
| **Iceberg REST Catalog** | ~0.5 GB | `512m` (`lakehouse-iceberg-rest`) | Quản lý ACID metadata cho cả Spark và Trino qua MinIO S3 |
| **Apache Spark** | ~4.0–5.0 GB (Master + Worker) | `2g` (`local[2]`, `1g` driver) | Bỏ worker idle tax; xử lý `MERGE INTO` theo `TimestampNTZType` |
| **Trino** | ~3.0 GB (Uncapped JVM) | `2g` (`-Xmx1536m`, G1GC) | Cố định heap để tránh OOM khi chạy `dbt build --target trino` |
| **Kích hoạt** | Luôn bật | `profiles: ["v2"]` | `docker compose up -d` vẫn chạy v1.0 mặc định khi không cần Spark/Trino |

#### Quickstart v2.0.0

```powershell
# 1. Khởi chạy stack v2.0 (MinIO + Postgres + Airflow + Iceberg REST + Trino + Spark)
docker compose --profile v2 up -d --build

# 2. Chạy ETL Bronze -> Silver Apache Iceberg trong container lakehouse-spark
docker compose exec spark python -m processing.spark_bronze_to_silver
docker compose exec spark python -m processing.spark_forecast_to_silver

# 3. Build & test Gold Star Schema qua Trino
dbt build --target trino --project-dir dbt_project --profiles-dir dbt_project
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
