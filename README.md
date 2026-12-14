# Vietnam Air Quality & Weather Data Lakehouse

[![CI](https://github.com/J-perm2412/vietnam-air-weather-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/J-perm2412/vietnam-air-weather-lakehouse/actions/workflows/ci.yml)

Dự án Data Engineering end-to-end thu thập, lưu trữ, làm sạch và phân tích dữ liệu **Thời tiết** & **Chất lượng không khí (AQI / PM2.5)** tại toàn bộ **34 tỉnh/thành phố Việt Nam** (theo Nghị quyết 202/2025/QH15) từ [Open-Meteo APIs](https://open-meteo.com/).

Xem chi tiết kiến trúc hệ thống & sơ đồ Star Schema tại [docs/architecture.md](docs/architecture.md).

Dự án được thiết kế theo lộ trình **2 phiên bản**:
- **v1.0 (Lightweight Lakehouse):** `Python` + `MinIO` + `DuckDB` + `dbt-duckdb` + `Apache Airflow` + `Streamlit/Metabase` (chạy gọn nhẹ trên máy cá nhân, ~1.8–2.5 GB RAM).
- **v2.0.0 (Right-Sized Iceberg Lakehouse — Option B):** Nâng cấp tầng xử lý & truy vấn ACID với `Spark local[2]` + `Apache Iceberg REST` + `Trino (2g)` + `dbt-trino`, bật tùy chọn qua Docker Compose `profiles: ["v2"]` (~5.5–6.2 GB RAM peak thay vì ~10 GB cụm phân tán, tối ưu cho laptop 16 GB RAM).

---

## Kiến trúc tổng quan (v1.0 — Medallion Architecture)

```mermaid
flowchart LR
    API["Open-Meteo APIs<br/>(Weather & Air Quality)"] -->|"Python Ingestion"| BRONZE
    subgraph MINIO["MinIO (S3-Compatible Object Storage)"]
        BRONZE["Bronze Layer<br/>Raw JSON / Partitioned by Date"]
        SILVER["Silver Layer<br/>Clean Parquet (Deduplicated)"]
        GOLD["Gold Layer<br/>Star Schema Data Marts"]
    end
    BRONZE -->|"DuckDB Processing"| SILVER
    SILVER -->|"dbt-duckdb + Quality Tests"| GOLD
    GOLD --> BI["Dashboard<br/>(Streamlit / Metabase)"]
    AF["Apache Airflow<br/>(Orchestration)"] -.->|"Schedule & Backfill"| BRONZE
```

---

## Cấu trúc thư mục

```text
vietnam-air-weather-lakehouse/
├── config/
│   ├── provinces_vn.csv      # 34 tỉnh/thành Việt Nam (Nghị quyết 202/2025/QH15)
│   └── settings.yaml         # Cấu hình API endpoints, biến thời tiết/AQI, Lakehouse prefixes
├── ingestion/                # Script thu thập dữ liệu từ Open-Meteo lên tầng Bronze
├── processing/               # DuckDB (v1.0) & PySpark + Iceberg (v2.0) làm sạch sang tầng Silver
├── dbt_project/              # dbt models (staging -> intermediate -> marts) hỗ trợ DuckDB & Trino
├── orchestration/
│   └── dags/                 # Apache Airflow DAGs (daily, backfill, v2_iceberg)
├── docker/
│   ├── airflow/              # Dockerfile Airflow + dbt-duckdb + dbt-trino
│   ├── spark/                # Dockerfile & spark-defaults.conf (Spark local[2] + Iceberg)
│   └── trino/                # Cấu hình catalog Iceberg REST & JVM (-Xmx1536m)
├── dashboard/                # Dashboard trực quan hóa dữ liệu tầng Gold
├── tests/                    # Unit tests (pytest)
├── docs/                     # Sơ đồ kiến trúc (v1.0 & v2.0), ERD
├── docker-compose.yml        # Hạ tầng Docker (v1.0 mặc định + profiles: ["v2"])
├── Makefile                  # Lệnh tắt cho Linux/macOS
├── pyproject.toml            # Quản lý dependencies & cấu hình ruff/pytest
└── .env.example              # Mẫu biến môi trường
```

---

## Hướng dẫn chạy nhanh (Quickstart — Giai đoạn 0)

### 1. Chuẩn bị môi trường
- Cài đặt **Docker Desktop** và **Python >= 3.11**.
- Tạo file `.env` từ mẫu (nếu chưa có):
  - **Windows (PowerShell):**
    ```powershell
    Copy-Item .env.example .env
    ```
  - **Linux / macOS:**
    ```bash
    cp .env.example .env
    ```

### 2. Khởi chạy hạ tầng MinIO
- **Windows (PowerShell):**
  ```powershell
  docker compose up -d
  docker compose ps
  ```
- **Linux / macOS (hoặc có `make`):**
  ```bash
  make up
  make ps
  ```

### 3. Kiểm tra MinIO Console
Mở trình duyệt tại [http://localhost:9001](http://localhost:9001) và đăng nhập bằng thông tin mặc định trong `.env`:
- **Username:** `minioadmin`
- **Password:** `minioadmin`

Kiểm tra bucket `lakehouse` đã được tạo sẵn với 3 thư mục `bronze/`, `silver/`, `gold/`.

---

## Giai đoạn 1 — Chạy Ingestion lên tầng Bronze

### 1. Cài đặt môi trường Python (`.venv`)
- **Windows (PowerShell):**
  ```powershell
  python -m venv .venv
  .venv\Scripts\Activate.ps1
  pip install -e ".[dev]"
  ```
- **Linux / macOS:**
  ```bash
  python3 -m venv .venv
  source .venv/bin/activate
  pip install -e ".[dev]"
  ```

### 2. Chạy thu thập dữ liệu Open-Meteo lên MinIO Bronze
```powershell
# Nạp dữ liệu ngày hôm qua cho toàn bộ 34 tỉnh/thành (Weather + Air Quality)
python -m ingestion.load_bronze

# Chạy bù (backfill) theo khoảng ngày cụ thể
python -m ingestion.load_bronze --start-date 2026-12-01 --end-date 2026-12-03

# Chỉ nạp một số tỉnh và kiểm tra schema trước khi đẩy lên MinIO (--dry-run)
python -m ingestion.load_bronze --start-date 2026-12-03 --provinces HN,HCM,DN --dry-run

# Gộp nhiều tỉnh trong 1 HTTP request (--batch-size mặc định là 10; đặt 1 để gọi từng tỉnh)
python -m ingestion.load_bronze --start-date 2026-12-03 --batch-size 10

# Thu thập dự báo Thời tiết 7 ngày & AQI 5 ngày tới cho toàn bộ 34 tỉnh/thành
python -m ingestion.load_forecast --batch-size 10
```

Dữ liệu thô được lưu theo phân vùng chuẩn Hive:
`s3://lakehouse/bronze/{weather|air_quality}/year=YYYY/month=MM/day=DD/{province_id}.json`.

### 3. Kiểm tra lint & unit test
```powershell
ruff check .
pytest -v
```

---

## Giai đoạn 2 — Xử lý tầng Silver bằng DuckDB

Chuyển đổi dữ liệu JSON thô từ MinIO Bronze sang bảng **Parquet** phẳng, chuẩn hóa múi giờ `Asia/Ho_Chi_Minh`, hỗ trợ **Schema Evolution** (tương thích ngược với các file JSON cũ thiếu cột mở rộng như `apparent_temperature`, `dew_point_2m`, `wind_direction_10m`, `surface_pressure`, `cloud_cover`, `uv_index`, `dust`) và khử trùng lặp theo `(province_id, observed_at)` để đảm bảo idempotency:

```powershell
# Xử lý dữ liệu ngày hôm qua cho cả Weather và Air Quality
python -m processing.bronze_to_silver

# Xử lý theo khoảng ngày cụ thể hoặc chỉ định 1 nguồn
python -m processing.bronze_to_silver --start-date 2026-12-01 --end-date 2026-12-03
python -m processing.bronze_to_silver --start-date 2026-12-03 --source weather

# Xử lý dữ liệu dự báo sang tầng Silver (tách biệt theo issue_date=YYYY-MM-DD)
python -m processing.forecast_to_silver
```

Dữ liệu sạch tầng Silver được lưu tại:
- `s3://lakehouse/silver/weather_hourly/observed_date=YYYY-MM-DD/data.parquet`
- `s3://lakehouse/silver/aqi_hourly/observed_date=YYYY-MM-DD/data.parquet`

---

## Giai đoạn 3 — Data Modeling & Quality tầng Gold với `dbt-duckdb`

### 1. Cài đặt adapter `dbt-duckdb`
```powershell
pip install -e ".[dev,dbt]"
```

### 2. Chạy build & kiểm tra chất lượng dữ liệu
```powershell
# Chạy toàn bộ seeds, models (staging -> intermediate -> marts) và tests
dbt build --project-dir dbt_project --profiles-dir dbt_project

# Sinh tài liệu & biểu đồ Data Lineage
dbt docs generate --project-dir dbt_project --profiles-dir dbt_project
```

Mô hình **Star Schema** xuất ra tầng Gold (`s3://lakehouse/gold/*.parquet`, đọc Silver với `union_by_name=true`):
- `dim_provinces.parquet`: Thông tin 34 tỉnh/thành phố theo vùng miền.
- `dim_date.parquet`: Chiều thời gian kèm cờ cuối tuần và mùa khô/mưa tại Việt Nam.
- `fct_air_weather_hourly.parquet`: Bảng fact hợp nhất chỉ số thời tiết & AQI theo giờ/tỉnh, kèm chỉ số dẫn xuất (`wind_compass_dir`, `dew_point_spread`, `is_muggy_humid`, `pm25_to_pm10_ratio`, `pm25_rolling_24h`, `outdoor_activity_score`).
- `mart_daily_city_ranking.parquet`: Bảng phân tích theo ngày, xếp hạng ô nhiễm PM2.5, giờ nồm ẩm, điểm hoạt động ngoài trời và tương quan gió/mưa/áp suất/UV.
- `fct_weather_forecast_hourly.parquet`: Bảng fact dự báo thời tiết 7 ngày & AQI/UV 5 ngày theo giờ.
- `mart_forecast_7d_summary.parquet`: Tổng hợp dự báo 7 ngày kèm cảnh báo (`Heavy Rain`, `Heat Alert`, `Unhealthy AQI`, `High UV`).
- `mart_forecast_accuracy.parquet`: Đối chiếu sai số **Dự báo vs Thực đo** (`MAE`, `RMSE`, `Bias`).

---

## Giai đoạn 4 — Orchestration với Apache Airflow

Toàn bộ luồng `[extract_weather, extract_aqi] -> bronze_to_silver -> dbt_seed -> dbt_run -> dbt_test` được điều phối bởi **Apache Airflow (`LocalExecutor` + PostgreSQL)** qua 2 DAG:
- `vn_air_weather_daily`: Chạy hằng ngày lúc `01:00 UTC` (`08:00 ICT`), hỗ trợ ghi đè ngày qua `conf={"target_date": "YYYY-MM-DD"}`.
- `vn_air_weather_backfill`: Chạy thủ công theo khoảng ngày (`start_date`, `end_date`, tùy chọn `provinces`).

```powershell
# Dựng toàn bộ stack (MinIO + PostgreSQL + Airflow Webserver/Scheduler)
docker compose up -d --build

# Kiểm tra trạng thái container & mở Airflow UI tại http://localhost:8080 (airflow / airflow)
docker compose ps
```

---

## Giai đoạn 5 — Dashboard & CI/CD

### 1. Chạy Dashboard Streamlit đọc trực tiếp tầng Gold
```powershell
pip install -e ".[dev,dbt,dashboard]"
streamlit run dashboard/app.py
```
Mở trình duyệt tại `http://localhost:8501` để khám phá **Dashboard 5 Tab**:
1. **Tổng quan & Bản đồ:** Bản đồ US AQI & PM2.5 34 tỉnh/thành, Top 10 ô nhiễm/sạch nhất, Donut phân loại AQI và Box plot 4 vùng miền.
2. **Giờ cao điểm & Xu hướng:** Heatmap `Tỉnh × Khung giờ (0h–23h)` và biểu đồ diễn biến theo giờ/ngày.
3. **So sánh Tỉnh/Thành:** Chọn đối đầu 2–4 tỉnh với Radar Chart đa chỉ số (PM2.5, PM10, NO2, SO2, O3, CO, Độ ẩm, Gió) & đường diễn biến song song theo giờ.
4. **Thời tiết & Tương quan:** Giải mã trạng thái thời tiết WMO (`weather_code`), **Hoa gió Ô nhiễm (Pollution Wind Rose)** theo 8 hướng la bàn, so sánh **Nhiệt độ thực vs Cảm nhận & Nồm ẩm**, biên độ nhiệt độ min/avg/max theo vùng, và tương quan Pearson Gió/Mưa/Áp suất/UV với PM2.5 & Ozone.
5. **Dự báo 7 ngày:** Thẻ thời tiết & **UV max** 7 ngày theo tỉnh, đường nối Thực đo → Dự báo, xác suất mưa theo giờ, dự báo PM2.5/AQI 5 ngày, bản đồ dự báo 34 tỉnh và bảng đối chiếu sai số `Forecast vs Actual`.

### 2. Chạy toàn bộ cổng kiểm tra CI (gồm E2E Bronze → Silver → dbt Gold)
```powershell
ruff check .
pytest -v
sqlfluff lint dbt_project/models dbt_project/tests
```

---

## v2.0.0 — Right-Sized Iceberg Lakehouse (Option B)

Phiên bản **v2.0.0** bổ sung kiến trúc Lakehouse chuẩn **Apache Iceberg** (`Spark local[2]` + `Iceberg REST` + `Trino` + `dbt-trino`) thông qua Docker Compose `profiles: ["v2"]`, giữ nguyên v1.0 DuckDB mặc định khi chạy `docker compose up -d`.

### Vì sao Option B phù hợp với laptop 16 GB RAM?
- Một cụm phân tán đầy đủ (`Spark Master + Worker` + `Trino` mặc định) tiêu tốn **~10 GB RAM**, dễ chạm giới hạn WSL2 (8 GB mặc định trên Windows 16 GB RAM) trong khi dữ liệu chỉ ở mức ~816 dòng thực đo/ngày.
- **Option B** right-size toàn bộ stack v2 xuống **~5.5–6.2 GB RAM peak**:
  - `lakehouse-iceberg-rest` (`512m`): Iceberg REST Catalog dùng chung cho Spark và Trino, lưu warehouse tại `s3://lakehouse/warehouse/`.
  - `lakehouse-spark` (`2g`, `spark.master local[2]`, `spark.driver.memory 1g`): Đọc Bronze JSON từ MinIO (`s3a://`), chuẩn hóa `TimestampNTZType` (giờ Việt Nam ICT) và `MERGE INTO lakehouse.silver.*` (Iceberg v2, ACID snapshots, schema evolution).
  - `lakehouse-trino` (`2g`, `-Xmx1536m`): Single-node Trino đọc `iceberg.silver.*` và build Gold Star Schema `iceberg.gold.*`.
  - `dbt-trino`: Chạy trực tiếp từ local hoặc Airflow DAG `vn_air_weather_v2_iceberg` (`schedule=None`, `pool="duckdb_write"`), không nhúng Java/PySpark vào container Airflow.

### Quickstart v2.0.0 (`Spark + Iceberg + Trino`)

```powershell
# 1. Khởi chạy stack v2.0 (MinIO + Postgres + Airflow + Iceberg REST + Trino + Spark)
docker compose --profile v2 up -d --build

# 2. (Tùy chọn) Thu thập dữ liệu Bronze mới nếu chưa có trong MinIO
python -m ingestion.load_bronze
python -m ingestion.load_forecast

# 3. Xử lý Bronze JSON -> Silver Apache Iceberg (idempotent MERGE INTO)
docker compose exec spark python -m processing.spark_bronze_to_silver
docker compose exec spark python -m processing.spark_forecast_to_silver

# 4. Build & test toàn bộ Gold Star Schema qua Trino
dbt build --target trino --project-dir dbt_project --profiles-dir dbt_project
```

> **Mẹo (`Makefile` & `pip`):** Nếu dùng `make`, có thể chạy `make up-v2`, `make spark-silver`, `make spark-forecast`, `make dbt-build-trino`, và `make down-v2`. Để chạy `dbt-trino` ở máy local ngoài Docker, cài thêm extra `pip install -e ".[dev,dbt,v2]"`. Hoặc kích hoạt DAG thủ công `vn_air_weather_v2_iceberg` trên Airflow UI để chạy bước ingest + `dbt_seed_trino -> dbt_run_trino -> dbt_test_trino`.
