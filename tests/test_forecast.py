"""Offline unit tests for 7-day weather & 5-day AQI forecast ingestion, Silver, and Dashboard."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path
from unittest.mock import MagicMock

import pandas as pd
import pytest
import requests
from pydantic import ValidationError

from dashboard.data_loader import build_actual_vs_forecast_series, get_province_7d_forecast
from ingestion.api_client import OpenMeteoClient
from ingestion.config import HttpConfig, OpenMeteoConfig, Province
from ingestion.load_forecast import ingest_forecast_bronze
from ingestion.load_forecast import main as forecast_cli_main
from ingestion.schemas import (
    OpenMeteoAirQualityForecastResponse,
    OpenMeteoWeatherForecastResponse,
)
from ingestion.storage import build_forecast_bronze_key
from processing.duckdb_client import create_duckdb_connection
from processing.forecast_to_silver import main as forecast_silver_cli_main
from processing.forecast_to_silver import process_forecast_to_silver


class FakeForecastStorage:
    """In-memory stand-in for `MinioStorage`."""

    def __init__(self) -> None:
        self.objects: dict[str, dict] = {}

    def put_json(self, key: str, data: dict) -> str:
        self.objects[key] = data
        return f"s3://lakehouse/{key}"


def _sample_configs() -> tuple[OpenMeteoConfig, HttpConfig, list[Province]]:
    om_cfg = OpenMeteoConfig(
        weather_forecast_url="https://api.open-meteo.com/v1/forecast",
        weather_archive_url="https://archive-api.open-meteo.com/v1/archive",
        air_quality_url="https://air-quality-api.open-meteo.com/v1/air-quality",
        timezone="Asia/Ho_Chi_Minh",
        weather_hourly_variables=["temperature_2m"],
        air_quality_hourly_variables=["pm2_5"],
    )
    http_cfg = HttpConfig(
        timeout_seconds=10,
        max_retries=1,
        backoff_seconds=0.1,
        request_delay_seconds=0.0,
    )
    provinces = [
        Province(
            province_id="HN",
            province_name="Ha Noi",
            city_center="Ha Noi",
            region="North",
            latitude=21.0285,
            longitude=105.8542,
        ),
        Province(
            province_id="HCM",
            province_name="Ho Chi Minh City",
            city_center="Ho Chi Minh City",
            region="South",
            latitude=10.8231,
            longitude=106.6297,
        ),
    ]
    return om_cfg, http_cfg, provinces


def _weather_forecast_json(temp_offset: float = 0.0) -> dict:
    return {
        "latitude": 21.0285,
        "longitude": 105.8542,
        "utc_offset_seconds": 25200,
        "timezone": "Asia/Ho_Chi_Minh",
        "hourly_units": {"time": "iso8601"},
        "hourly": {
            "time": ["2026-12-06T00:00", "2026-12-06T01:00"],
            "temperature_2m": [20.0 + temp_offset, 21.0 + temp_offset],
            "relative_humidity_2m": [85.0, 86.0],
            "precipitation_probability": [30.0, 60.0],
            "precipitation": [0.0, 1.2],
            "wind_speed_10m": [5.0, 6.0],
            "weather_code": [2, 61],
        },
    }


def _aqi_forecast_json(pm_offset: float = 0.0) -> dict:
    return {
        "latitude": 21.0285,
        "longitude": 105.8542,
        "utc_offset_seconds": 25200,
        "timezone": "Asia/Ho_Chi_Minh",
        "hourly_units": {"time": "iso8601"},
        "hourly": {
            "time": ["2026-12-06T00:00", "2026-12-06T01:00"],
            "pm2_5": [25.0 + pm_offset, None],
            "pm10": [32.0 + pm_offset, 35.0 + pm_offset],
            "us_aqi": [78.0, None],
            "european_aqi": [44.0, 46.0],
        },
    }


def test_forecast_schemas_and_key_builder() -> None:
    w_resp = OpenMeteoWeatherForecastResponse.model_validate(_weather_forecast_json())
    a_resp = OpenMeteoAirQualityForecastResponse.model_validate(_aqi_forecast_json())
    assert w_resp.hourly.precipitation_probability == [30.0, 60.0]
    assert a_resp.hourly.pm2_5 == [25.0, None]

    bad_payload = _weather_forecast_json()
    bad_payload["hourly"]["precipitation_probability"] = [30.0]
    with pytest.raises(ValidationError, match="precipitation_probability"):
        OpenMeteoWeatherForecastResponse.model_validate(bad_payload)

    key = build_forecast_bronze_key("bronze", "weather_forecast", "2026-12-06", "HN")
    assert key == "bronze/weather_forecast/issue_date=2026-12-06/HN.json"


def test_fetch_forecast_batch_and_ingest_forecast_bronze() -> None:
    om_cfg, http_cfg, provinces = _sample_configs()
    session = MagicMock(spec=requests.Session)
    session.headers = {}

    resp_w = MagicMock()
    resp_w.status_code = 200
    resp_w.json.return_value = [_weather_forecast_json(0.0), _weather_forecast_json(7.0)]

    resp_a = MagicMock()
    resp_a.status_code = 200
    resp_a.json.return_value = [_aqi_forecast_json(0.0), _aqi_forecast_json(-5.0)]

    session.get.side_effect = [resp_w, resp_a]

    client = OpenMeteoClient(om_cfg, http_cfg, session=session)
    storage = FakeForecastStorage()

    summary = ingest_forecast_bronze(
        issued_date=date(2026, 12, 6),
        sources=["weather_forecast", "aqi_forecast"],
        provinces=provinces,
        client=client,
        storage=storage,  # type: ignore[arg-type]
        batch_size=10,
    )

    assert not summary.errors
    assert len(summary.uploaded_keys) == 4
    assert "bronze/weather_forecast/issue_date=2026-12-06/HN.json" in storage.objects
    assert "bronze/aqi_forecast/issue_date=2026-12-06/HCM.json" in storage.objects
    assert session.get.call_count == 2


def test_process_forecast_to_silver_flattens_dedups_and_computes_lead_hours(
    tmp_path: Path,
) -> None:
    for fname, issued_at, temp in [
        ("HN_old.json", "2026-12-06T00:01:00+00:00", [10.0, 11.0]),
        ("HN_new.json", "2026-12-06T01:00:00+00:00", [20.5, 21.5]),
    ]:
        w_dir = tmp_path / "bronze" / "weather_forecast" / "issue_date=2026-12-06"
        w_dir.mkdir(parents=True, exist_ok=True)
        payload = _weather_forecast_json()
        payload["hourly"]["temperature_2m"] = temp
        env = {
            "source": "weather_forecast",
            "province_id": "hn",
            "province_name": "Ha Noi",
            "region": "North",
            "issued_date": "2026-12-06",
            "issued_at_utc": issued_at,
            "forecast_days": 7,
            "api_endpoint": "https://api.open-meteo.com/v1/forecast",
            "payload": payload,
        }
        (w_dir / fname).write_text(json.dumps(env), encoding="utf-8")

    a_dir = tmp_path / "bronze" / "aqi_forecast" / "issue_date=2026-12-06"
    a_dir.mkdir(parents=True, exist_ok=True)
    a_env = {
        "source": "aqi_forecast",
        "province_id": "HN",
        "province_name": "Ha Noi",
        "region": "North",
        "issued_date": "2026-12-06",
        "issued_at_utc": "2026-12-06T01:00:00+00:00",
        "forecast_days": 5,
        "api_endpoint": "https://air-quality-api.open-meteo.com/v1/air-quality",
        "payload": _aqi_forecast_json(),
    }
    (a_dir / "HN.json").write_text(json.dumps(a_env), encoding="utf-8")

    con = create_duckdb_connection(minio_config=None)
    try:
        summary = process_forecast_to_silver(
            issued_date=date(2026, 12, 6),
            sources=["weather_forecast", "aqi_forecast"],
            con=con,
            base_uri=tmp_path.as_posix(),
        )
        assert not summary.errors
        assert len(summary.results) == 2
        w_res = summary.results[0]
        assert w_res.raw_rows == 4
        assert w_res.silver_rows == 2
        assert w_res.duplicates_removed == 2

        rows = con.execute(
            f"SELECT province_id, lead_hours, temperature_2m, precipitation_probability "
            f"FROM read_parquet('{w_res.output_uri}') ORDER BY forecast_at"
        ).fetchall()
    finally:
        con.close()

    assert rows == [("HN", 0, 20.5, 30.0), ("HN", 1, 21.5, 60.0)]


def test_dashboard_forecast_helpers_and_cli_validation() -> None:
    assert forecast_cli_main(["--batch-size", "0", "--dry-run"]) == 1
    assert forecast_cli_main(["--provinces", "INVALID_ID", "--dry-run"]) == 1
    assert forecast_silver_cli_main(["--issue-date", "not-a-date"]) != 0

    summary_df = pd.DataFrame(
        [
            {
                "daily_forecast_id": "2026-12-07_HN",
                "issued_date": date(2026, 12, 6),
                "forecast_date": date(2026, 12, 7),
                "province_id": "HN",
                "dominant_weather_code": 61,
                "max_temperature_2m": 25.0,
                "min_temperature_2m": 18.0,
                "max_precipitation_probability": 80.0,
                "total_precipitation": 12.0,
                "weather_alert": "Normal",
            },
            {
                "daily_forecast_id": "2026-12-06_HN",
                "issued_date": date(2026, 12, 6),
                "forecast_date": date(2026, 12, 6),
                "province_id": "HN",
                "dominant_weather_code": 0,
                "max_temperature_2m": 27.0,
                "min_temperature_2m": 19.0,
                "max_precipitation_probability": 10.0,
                "total_precipitation": 0.0,
                "weather_alert": "Normal",
            },
        ]
    )
    prov_7d = get_province_7d_forecast(summary_df, "HN")
    assert list(prov_7d["forecast_date"]) == [date(2026, 12, 6), date(2026, 12, 7)]
    assert list(prov_7d["weather_emoji"]) == ["☀️", "🌧️"]

    actual_df = pd.DataFrame(
        [{"province_id": "HN", "observed_at": "2026-12-05 23:00:00", "temperature_2m": 21.0}]
    )
    forecast_df = pd.DataFrame(
        [{"province_id": "HN", "forecast_at": "2026-12-06 00:00:00", "temperature_2m": 22.0}]
    )
    series = build_actual_vs_forecast_series(actual_df, forecast_df, "HN", metric="temperature_2m")
    assert set(series["series_type"]) == {"Thực đo", "Dự báo"}
    assert len(series) == 2


def test_forecast_extended_fields_and_schema_evolution(tmp_path: Path) -> None:
    w_old = _weather_forecast_json()
    w_new = _weather_forecast_json(temp_offset=5.0)
    w_new["hourly"].update(
        {
            "apparent_temperature": [27.0, 28.0],
            "dew_point_2m": [22.0, 22.5],
            "wind_direction_10m": [90.0, 110.0],
            "surface_pressure": [1010.0, 1010.5],
            "cloud_cover": [30.0, 40.0],
        }
    )
    a_new = _aqi_forecast_json()
    a_new["hourly"]["uv_index"] = [1.5, 6.2]

    assert OpenMeteoWeatherForecastResponse.model_validate(w_new).hourly.wind_direction_10m == [
        90.0,
        110.0,
    ]
    assert OpenMeteoAirQualityForecastResponse.model_validate(a_new).hourly.uv_index == [1.5, 6.2]

    w_dir = tmp_path / "bronze" / "weather_forecast" / "issue_date=2026-12-06"
    a_dir = tmp_path / "bronze" / "aqi_forecast" / "issue_date=2026-12-06"
    w_dir.mkdir(parents=True, exist_ok=True)
    a_dir.mkdir(parents=True, exist_ok=True)

    for pid, payload in [("HN", w_old), ("HCM", w_new)]:
        env = {
            "source": "weather_forecast",
            "province_id": pid,
            "province_name": pid,
            "region": "North" if pid == "HN" else "South",
            "issued_date": "2026-12-06",
            "issued_at_utc": "2026-12-06T01:00:00+00:00",
            "forecast_days": 7,
            "api_endpoint": "https://api.open-meteo.com/v1/forecast",
            "payload": payload,
        }
        (w_dir / f"{pid}.json").write_text(json.dumps(env), encoding="utf-8")

    a_env = {
        "source": "aqi_forecast",
        "province_id": "HCM",
        "province_name": "HCM",
        "region": "South",
        "issued_date": "2026-12-06",
        "issued_at_utc": "2026-12-06T01:00:00+00:00",
        "forecast_days": 5,
        "api_endpoint": "https://air-quality-api.open-meteo.com/v1/air-quality",
        "payload": a_new,
    }
    (a_dir / "HCM.json").write_text(json.dumps(a_env), encoding="utf-8")

    con = create_duckdb_connection(minio_config=None)
    try:
        summary = process_forecast_to_silver(
            issued_date=date(2026, 12, 6),
            sources=["weather_forecast", "aqi_forecast"],
            con=con,
            base_uri=tmp_path.as_posix(),
        )
        assert not summary.errors
        w_rows = con.execute(
            f"SELECT province_id, apparent_temperature, wind_direction_10m "
            f"FROM read_parquet('{summary.results[0].output_uri}') "
            "ORDER BY province_id, forecast_at"
        ).fetchall()
        a_rows = con.execute(
            f"SELECT uv_index FROM read_parquet('{summary.results[1].output_uri}') "
            "ORDER BY forecast_at"
        ).fetchall()
    finally:
        con.close()

    assert w_rows == [
        ("HCM", 27.0, 90.0),
        ("HCM", 28.0, 110.0),
        ("HN", None, None),
        ("HN", None, None),
    ]
    assert a_rows == [(1.5,), (6.2,)]
