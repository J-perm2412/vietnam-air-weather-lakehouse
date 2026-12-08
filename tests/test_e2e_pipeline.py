"""Offline end-to-end integration test: Bronze JSON -> Silver DuckDB -> dbt Gold -> Dashboard."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from datetime import date
from pathlib import Path

import duckdb

from dashboard.data_loader import load_gold_tables
from ingestion.config import load_provinces
from processing.bronze_to_silver import process_bronze_to_silver
from processing.duckdb_client import create_duckdb_connection
from processing.forecast_to_silver import process_forecast_to_silver

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DBT_PROJECT_DIR = PROJECT_ROOT / "dbt_project"


def _find_dbt_executable() -> str:
    sibling_exe = Path(sys.executable).with_name("dbt.exe")
    if sibling_exe.exists():
        return str(sibling_exe)
    sibling = Path(sys.executable).with_name("dbt")
    if sibling.exists():
        return str(sibling)
    which_dbt = shutil.which("dbt")
    if which_dbt:
        return which_dbt
    raise FileNotFoundError("Could not locate `dbt` executable in environment")


def _seed_24h_bronze_dataset(base_dir: Path, target_date: str) -> None:
    provinces = load_provinces()
    assert len(provinces) == 34
    times = [f"{target_date}T{hour:02d}:00" for hour in range(24)]
    year, month, day = target_date.split("-")

    for idx, prov in enumerate(provinces):
        weather_dir = (
            base_dir / "bronze" / "weather" / f"year={year}" / f"month={month}" / f"day={day}"
        )
        aqi_dir = (
            base_dir / "bronze" / "air_quality" / f"year={year}" / f"month={month}" / f"day={day}"
        )
        weather_dir.mkdir(parents=True, exist_ok=True)
        aqi_dir.mkdir(parents=True, exist_ok=True)

        weather_env = {
            "source": "weather",
            "province_id": prov.province_id,
            "province_name": prov.province_name,
            "region": prov.region,
            "target_date": target_date,
            "ingested_at_utc": "2026-12-04T01:00:00+00:00",
            "api_endpoint": "https://api.open-meteo.com/v1/forecast",
            "payload": {
                "latitude": prov.latitude,
                "longitude": prov.longitude,
                "utc_offset_seconds": 25200,
                "timezone": "Asia/Ho_Chi_Minh",
                "hourly_units": {"time": "iso8601"},
                "hourly": {
                    "time": times,
                    "temperature_2m": [22.0 + (h % 6) + idx * 0.1 for h in range(24)],
                    "relative_humidity_2m": [75.0 + (h % 10) for h in range(24)],
                    "precipitation": [0.0 if h % 4 else 0.5 for h in range(24)],
                    "wind_speed_10m": [3.0 + (h % 5) for h in range(24)],
                    "weather_code": [2 for _ in range(24)],
                    "apparent_temperature": [23.5 + (h % 6) + idx * 0.1 for h in range(24)],
                    "dew_point_2m": [19.0 + (h % 4) for h in range(24)],
                    "wind_direction_10m": [float((h * 30) % 360) for h in range(24)],
                    "surface_pressure": [1012.0 + (h % 3) for h in range(24)],
                    "cloud_cover": [30.0 + (h % 40) for h in range(24)],
                },
            },
        }
        aqi_env = {
            "source": "air_quality",
            "province_id": prov.province_id,
            "province_name": prov.province_name,
            "region": prov.region,
            "target_date": target_date,
            "ingested_at_utc": "2026-12-04T01:00:00+00:00",
            "api_endpoint": "https://air-quality-api.open-meteo.com/v1/air-quality",
            "payload": {
                "latitude": prov.latitude,
                "longitude": prov.longitude,
                "utc_offset_seconds": 25200,
                "timezone": "Asia/Ho_Chi_Minh",
                "hourly_units": {"time": "iso8601"},
                "hourly": {
                    "time": times,
                    "pm2_5": [20.0 + idx + (h % 5) for h in range(24)],
                    "pm10": [30.0 + idx for h in range(24)],
                    "carbon_monoxide": [500.0 for _ in range(24)],
                    "nitrogen_dioxide": [20.0 for _ in range(24)],
                    "sulphur_dioxide": [10.0 for _ in range(24)],
                    "ozone": [35.0 + (h % 12) for h in range(24)],
                    "us_aqi": [70.0 + idx for _ in range(24)],
                    "european_aqi": [40.0 + idx for _ in range(24)],
                    "uv_index": [max(0.0, float(8 - abs(12 - h))) for h in range(24)],
                    "dust": [10.0 + (h % 5) for h in range(24)],
                },
            },
        }
        (weather_dir / f"{prov.province_id}.json").write_text(
            json.dumps(weather_env), encoding="utf-8"
        )
        (aqi_dir / f"{prov.province_id}.json").write_text(json.dumps(aqi_env), encoding="utf-8")

        fc_times = [
            f"2026-12-03T{hour:02d}:00" for hour in range(24)
        ] + [
            f"2026-12-04T{hour:02d}:00" for hour in range(24)
        ]
        fc_w_dir = base_dir / "bronze" / "weather_forecast" / f"issue_date={target_date}"
        fc_a_dir = base_dir / "bronze" / "aqi_forecast" / f"issue_date={target_date}"
        fc_w_dir.mkdir(parents=True, exist_ok=True)
        fc_a_dir.mkdir(parents=True, exist_ok=True)

        fc_weather_env = {
            "source": "weather_forecast",
            "province_id": prov.province_id,
            "province_name": prov.province_name,
            "region": prov.region,
            "issued_date": target_date,
            "issued_at_utc": "2026-12-03T01:00:00+00:00",
            "forecast_days": 2,
            "api_endpoint": "https://api.open-meteo.com/v1/forecast",
            "payload": {
                "latitude": prov.latitude,
                "longitude": prov.longitude,
                "utc_offset_seconds": 25200,
                "timezone": "Asia/Ho_Chi_Minh",
                "hourly_units": {"time": "iso8601"},
                "hourly": {
                    "time": fc_times,
                    "temperature_2m": [22.5 + (h % 6) + idx * 0.1 for h in range(48)],
                    "relative_humidity_2m": [76.0 + (h % 10) for h in range(48)],
                    "precipitation_probability": [20.0 + (h % 50) for h in range(48)],
                    "precipitation": [0.0 if h % 4 else 0.4 for h in range(48)],
                    "wind_speed_10m": [3.5 + (h % 5) for h in range(48)],
                    "weather_code": [2 for _ in range(48)],
                    "apparent_temperature": [24.0 + (h % 6) + idx * 0.1 for h in range(48)],
                    "dew_point_2m": [19.5 + (h % 4) for h in range(48)],
                    "wind_direction_10m": [float((h * 30) % 360) for h in range(48)],
                    "surface_pressure": [1011.5 + (h % 3) for h in range(48)],
                    "cloud_cover": [35.0 + (h % 30) for h in range(48)],
                },
            },
        }
        fc_aqi_env = {
            "source": "aqi_forecast",
            "province_id": prov.province_id,
            "province_name": prov.province_name,
            "region": prov.region,
            "issued_date": target_date,
            "issued_at_utc": "2026-12-03T01:00:00+00:00",
            "forecast_days": 2,
            "api_endpoint": "https://air-quality-api.open-meteo.com/v1/air-quality",
            "payload": {
                "latitude": prov.latitude,
                "longitude": prov.longitude,
                "utc_offset_seconds": 25200,
                "timezone": "Asia/Ho_Chi_Minh",
                "hourly_units": {"time": "iso8601"},
                "hourly": {
                    "time": fc_times,
                    "pm2_5": [21.0 + idx + (h % 5) for h in range(48)],
                    "pm10": [31.0 + idx for h in range(48)],
                    "us_aqi": [72.0 + idx for h in range(48)],
                    "european_aqi": [42.0 + idx for h in range(48)],
                    "uv_index": [max(0.0, float(8 - abs(12 - (h % 24)))) for h in range(48)],
                },
            },
        }
        (fc_w_dir / f"{prov.province_id}.json").write_text(
            json.dumps(fc_weather_env), encoding="utf-8"
        )
        (fc_a_dir / f"{prov.province_id}.json").write_text(
            json.dumps(fc_aqi_env), encoding="utf-8"
        )


def test_e2e_bronze_silver_dbt_gold_pipeline(tmp_path: Path) -> None:
    target_day = date(2026, 12, 3)
    _seed_24h_bronze_dataset(tmp_path, target_day.isoformat())

    con = create_duckdb_connection(minio_config=None)
    try:
        silver_summary = process_bronze_to_silver(
            start_date=target_day,
            end_date=target_day,
            sources=["weather", "air_quality"],
            con=con,
            base_uri=tmp_path.as_posix(),
        )
        fc_summary = process_forecast_to_silver(
            issued_date=target_day,
            sources=["weather_forecast", "aqi_forecast"],
            con=con,
            base_uri=tmp_path.as_posix(),
        )
    finally:
        con.close()

    assert not silver_summary.errors
    assert len(silver_summary.results) == 2
    assert not fc_summary.errors
    assert len(fc_summary.results) == 2

    gold_dir = tmp_path / "gold"
    gold_dir.mkdir(parents=True, exist_ok=True)

    env = os.environ.copy()
    env.update(
        {
            "LAKEHOUSE_BASE_URI": tmp_path.as_posix(),
            "DUCKDB_PATH": (tmp_path / "ci.duckdb").as_posix(),
            "DBT_TARGET_PATH": (tmp_path / "dbt_target").as_posix(),
            "DBT_LOG_PATH": (tmp_path / "dbt_logs").as_posix(),
            "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
        }
    )

    dbt_bin = _find_dbt_executable()
    proc = subprocess.run(
        [
            dbt_bin,
            "build",
            "--target",
            "ci",
            "--project-dir",
            str(DBT_PROJECT_DIR),
            "--profiles-dir",
            str(DBT_PROJECT_DIR),
        ],
        cwd=str(PROJECT_ROOT),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"dbt build failed:\n{proc.stdout}\n{proc.stderr}"
    assert "MissingArgumentsPropertyInGenericTestDeprecation" not in proc.stdout

    read_con = duckdb.connect(":memory:")
    try:
        gold_tables = load_gold_tables(read_con, base_uri=tmp_path.as_posix(), gold_prefix="gold")
    finally:
        read_con.close()

    assert len(gold_tables["dim_provinces"]) == 34
    assert len(gold_tables["dim_date"]) == 1
    assert len(gold_tables["fct_air_weather_hourly"]) == 816
    assert len(gold_tables["mart_daily_city_ranking"]) == 34
    assert len(gold_tables["fct_weather_forecast_hourly"]) == 1632
    assert len(gold_tables["mart_forecast_7d_summary"]) == 68
    assert len(gold_tables["mart_forecast_accuracy"]) == 34
    assert (gold_tables["mart_forecast_accuracy"]["temp_mae"] >= 0).all()

    hourly_gold = gold_tables["fct_air_weather_hourly"]
    for col in (
        "wind_compass_dir",
        "dew_point_spread",
        "pm25_to_pm10_ratio",
        "pm25_rolling_24h",
        "outdoor_activity_score",
    ):
        assert col in hourly_gold.columns
        assert hourly_gold[col].notna().all()

    daily_gold = gold_tables["mart_daily_city_ranking"]
    for col in ("avg_outdoor_score", "max_uv_index", "avg_apparent_temperature"):
        assert col in daily_gold.columns
        assert daily_gold[col].notna().all()

    fc_7d_gold = gold_tables["mart_forecast_7d_summary"]
    for col in ("max_uv_index", "max_apparent_temperature"):
        assert col in fc_7d_gold.columns
        assert fc_7d_gold[col].notna().all()
