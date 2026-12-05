# Changelog

## [1.2.0] - 2026-12-06

### Added
- **7-day Weather & 5-day AQI Forecasting pipeline:**
  - `ingestion/load_forecast.py` & batch forecast methods (`fetch_weather_forecast_batch`, `fetch_aqi_forecast_batch`) saving raw forecast envelopes partitioned by `issue_date=YYYY-MM-DD`.
  - `processing/forecast_to_silver.py` flattening hourly forecast arrays with `lead_hours` and deduplication to Silver Parquet.
  - Gold dbt Star Schema forecast models (`fct_weather_forecast_hourly`, `mart_forecast_7d_summary` with weather alerts, and `mart_forecast_accuracy` computing Forecast vs Actual MAE/RMSE/Bias) + `assert_forecast_ranges.sql`.
  - Integrated forecast extract & transform tasks into daily Airflow DAG `vn_air_weather_daily`.
  - Added **Tab 5 (`🔮 Dự báo 7 ngày`)** to Streamlit Dashboard with 7-day city cards, Actual vs Forecast temperature line chart, hourly rain probability, 5-day AQI forecast, 34-province forecast map, and accuracy metrics expander.

## [1.1.0] - 2026-12-04

### Added
- Expanded coverage from 20 to all **34 Vietnamese provinces/municipalities** per National Assembly Resolution 202/2025/QH15 (`config/provinces_vn.csv` and `dbt_project/seeds/dim_provinces_seed.csv`).
- Multi-location batch requests in `OpenMeteoClient` (`fetch_weather_batch`, `fetch_air_quality_batch`) with `--batch-size` CLI flag (default `10`) and automatic single-province fallback on transient batch errors (~10x fewer HTTP requests).
- Offline `ci` profile target in `dbt_project/profiles.yml` + `LAKEHOUSE_BASE_URI` source switch so full `dbt build` runs in CI without MinIO.
- End-to-end integration test `tests/test_e2e_pipeline.py` verifying Bronze JSON → Silver DuckDB → `dbt build --target ci` → Gold Dashboard loader (`34` provinces, `816` hourly facts).
- Data completeness singular test `assert_daily_hours_completeness.sql` ensuring 24 hourly observations per `(observed_date, province_id)`.
- Dashboard analytics upgrades: reorganized into 4 interactive tabs (`Overview & Map`, `Peak Hours 24h Heatmap`, `City Head-to-Head Radar & Hourly Comparison`, `WMO Weather & Correlations`), plus US EPA AQI donut chart, regional PM2.5 box plot, and Pearson correlation KPIs.
- `.gitattributes` for consistent LF line endings across Windows & Linux Docker containers.

### Fixed
- Nested generic test arguments under `arguments:` in `dbt_project/models/marts/schema.yml` to eliminate all `dbt-core` 1.12 deprecation warnings.
- Replaced deprecated Streamlit `use_container_width=True` with `width="stretch"`.

## [1.0.0] - 2026-12-04

### Added
- Initial release of Vietnam Air Quality & Weather Lightweight Lakehouse (`Python` + `MinIO` + `DuckDB` + `dbt-duckdb` + `Apache Airflow` + `Streamlit` + `GitHub Actions CI`).
