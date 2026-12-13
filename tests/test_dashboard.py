"""Offline unit tests for dashboard Gold data loading and aggregation helpers."""

from __future__ import annotations

import ast
from datetime import date
from pathlib import Path

import duckdb
import pandas as pd

from dashboard.data_loader import (
    build_city_radar_data,
    build_pollution_wind_rose,
    build_province_hour_heatmap,
    compute_weather_correlations,
    degrees_to_compass,
    get_aqi_category_distribution,
    get_hourly_pm25_profile,
    get_province_7d_forecast,
    get_top_and_cleanest_cities,
    load_gold_tables,
    map_wmo_weather_code,
    summarize_comfort_and_muggy,
    summarize_provinces,
    summarize_regional_temperature,
    summarize_weather_conditions,
)


def _create_sample_gold_parquets(gold_dir: Path) -> None:
    gold_dir.mkdir(parents=True, exist_ok=True)
    provinces = pd.DataFrame(
        [
            {
                "province_id": "HN",
                "province_name": "Ha Noi",
                "city_center": "Ha Noi",
                "region": "North",
                "latitude": 21.0285,
                "longitude": 105.8542,
            },
            {
                "province_id": "DN",
                "province_name": "Da Nang",
                "city_center": "Da Nang",
                "region": "Central",
                "latitude": 16.0544,
                "longitude": 108.2022,
            },
        ]
    )
    dates = pd.DataFrame(
        [
            {
                "observed_date": date(2026, 12, 3),
                "date_key": 20261203,
                "year": 2026,
                "month": 12,
                "day": 3,
                "iso_day_of_week": 4,
                "is_weekend": False,
                "season_vn": "Dry",
            }
        ]
    )
    hourly = pd.DataFrame(
        [
            {
                "observation_id": "HN_2026-12-03 00:00:00",
                "province_id": "HN",
                "observed_date": date(2026, 12, 3),
                "observed_at": "2026-12-03 00:00:00",
                "observed_hour": 0,
                "aqi_category_en": "Moderate",
                "aqi_category_vi": "Trung binh",
                "pm2_5": 35.0,
                "pm10": 50.0,
                "carbon_monoxide": 700.0,
                "nitrogen_dioxide": 30.0,
                "sulphur_dioxide": 15.0,
                "ozone": 40.0,
                "us_aqi": 95.0,
                "temperature_2m": 22.0,
                "relative_humidity_2m": 85.0,
                "wind_speed_10m": 4.0,
                "precipitation": 0.0,
                "weather_code": 3,
            },
            {
                "observation_id": "DN_2026-12-03 00:00:00",
                "province_id": "DN",
                "observed_date": date(2026, 12, 3),
                "observed_at": "2026-12-03 00:00:00",
                "observed_hour": 0,
                "aqi_category_en": "Good",
                "aqi_category_vi": "Tot",
                "pm2_5": 12.0,
                "pm10": 20.0,
                "carbon_monoxide": 350.0,
                "nitrogen_dioxide": 10.0,
                "sulphur_dioxide": 5.0,
                "ozone": 35.0,
                "us_aqi": 45.0,
                "temperature_2m": 25.0,
                "relative_humidity_2m": 75.0,
                "wind_speed_10m": 9.0,
                "precipitation": 0.2,
                "weather_code": 61,
            },
        ]
    )
    daily = pd.DataFrame(
        [
            {
                "daily_province_id": "2026-12-03_HN",
                "observed_date": date(2026, 12, 3),
                "province_id": "HN",
                "province_name": "Ha Noi",
                "region": "North",
                "avg_pm2_5": 35.0,
                "max_pm2_5": 40.0,
                "avg_us_aqi": 95.0,
                "avg_temperature_2m": 22.0,
                "avg_wind_speed_10m": 4.0,
                "total_precipitation": 0.0,
                "corr_wind_pm2_5": -0.45,
            },
            {
                "daily_province_id": "2026-12-03_DN",
                "observed_date": date(2026, 12, 3),
                "province_id": "DN",
                "province_name": "Da Nang",
                "region": "Central",
                "avg_pm2_5": 12.0,
                "max_pm2_5": 15.0,
                "avg_us_aqi": 45.0,
                "avg_temperature_2m": 25.0,
                "avg_wind_speed_10m": 9.0,
                "total_precipitation": 0.2,
                "corr_wind_pm2_5": -0.30,
            },
        ]
    )

    provinces.to_parquet(gold_dir / "dim_provinces.parquet", index=False)
    dates.to_parquet(gold_dir / "dim_date.parquet", index=False)
    hourly.to_parquet(gold_dir / "fct_air_weather_hourly.parquet", index=False)
    daily.to_parquet(gold_dir / "mart_daily_city_ranking.parquet", index=False)


def test_load_gold_tables_and_aggregations(tmp_path: Path) -> None:
    _create_sample_gold_parquets(tmp_path / "gold")
    con = duckdb.connect(":memory:")
    try:
        tables = load_gold_tables(con, base_uri=tmp_path.as_posix(), gold_prefix="gold")
    finally:
        con.close()

    assert {
        "dim_provinces",
        "dim_date",
        "fct_air_weather_hourly",
        "mart_daily_city_ranking",
        "fct_weather_forecast_hourly",
        "mart_forecast_7d_summary",
        "mart_forecast_accuracy",
    }.issubset(tables.keys())
    assert tables["fct_weather_forecast_hourly"].empty
    summary = summarize_provinces(tables["mart_daily_city_ranking"], tables["dim_provinces"])
    assert list(summary["province_id"]) == ["HN", "DN"]
    assert summary.loc[0, "latitude"] == 21.0285

    most_polluted, cleanest = get_top_and_cleanest_cities(summary, top_n=1)
    assert most_polluted.loc[0, "province_id"] == "HN"
    assert cleanest.loc[0, "province_id"] == "DN"

    hourly_profile = get_hourly_pm25_profile(
        tables["fct_air_weather_hourly"], tables["dim_provinces"]
    )
    assert len(hourly_profile) == 2
    assert set(hourly_profile["region"]) == {"North", "Central"}

    aqi_dist = get_aqi_category_distribution(tables["fct_air_weather_hourly"])
    assert len(aqi_dist) == 2
    assert aqi_dist["share_pct"].sum() == 100.0

    corrs = compute_weather_correlations(tables["fct_air_weather_hourly"])
    assert corrs["wind_vs_pm25"] == -1.0
    assert corrs["precip_vs_pm25"] == -1.0

    assert map_wmo_weather_code(0) == "Quang đãng"
    assert map_wmo_weather_code(61) == "Mưa"
    assert map_wmo_weather_code(None) == "Khác"

    heatmap = build_province_hour_heatmap(
        tables["fct_air_weather_hourly"], tables["dim_provinces"], metric="pm2_5"
    )
    assert list(heatmap.index) == ["Ha Noi", "Da Nang"]
    assert heatmap.loc["Ha Noi", 0] == 35.0

    radar = build_city_radar_data(
        tables["fct_air_weather_hourly"], tables["dim_provinces"], ["HN", "DN"]
    )
    assert len(radar) == 16
    hn_pm25_row = radar[(radar["province_id"] == "HN") & (radar["metric"] == "pm2_5")].iloc[0]
    assert hn_pm25_row["normalized_score"] == 100.0

    weather_conds = summarize_weather_conditions(tables["fct_air_weather_hourly"])
    assert set(weather_conds["weather_label"]) == {"Ít / Nhiều mây", "Mưa"}
    assert weather_conds["share_pct"].sum() == 100.0

    reg_temp = summarize_regional_temperature(
        tables["fct_air_weather_hourly"], tables["dim_provinces"]
    )
    assert set(reg_temp["region"]) == {"North", "Central"}
    assert reg_temp.loc[reg_temp["region"] == "Central", "total_precip"].iloc[0] == 0.2


def test_extended_dashboard_helpers() -> None:
    assert degrees_to_compass(0.0) == "N"
    assert degrees_to_compass(45.0) == "NE"
    assert degrees_to_compass(225.0) == "SW"
    assert degrees_to_compass(350.0) == "N"
    assert degrees_to_compass(None) is None

    provinces = pd.DataFrame(
        [
            {"province_id": "HN", "region": "North"},
            {"province_id": "DN", "region": "Central"},
        ]
    )
    hourly = pd.DataFrame(
        [
            {
                "province_id": "HN",
                "pm2_5": 40.0,
                "wind_speed_10m": 3.0,
                "precipitation": 0.0,
                "wind_direction_10m": 45.0,
                "surface_pressure": 1018.0,
                "uv_index": 2.0,
                "ozone": 30.0,
                "temperature_2m": 20.0,
                "apparent_temperature": 21.0,
                "dew_point_2m": 18.5,
                "is_muggy_humid": True,
                "outdoor_activity_score": 65.0,
                "pm25_to_pm10_ratio": 0.72,
            },
            {
                "province_id": "DN",
                "pm2_5": 15.0,
                "wind_speed_10m": 8.0,
                "precipitation": 0.5,
                "wind_direction_10m": 135.0,
                "surface_pressure": 1010.0,
                "uv_index": 7.0,
                "ozone": 60.0,
                "temperature_2m": 28.0,
                "apparent_temperature": 31.0,
                "dew_point_2m": 22.0,
                "is_muggy_humid": False,
                "outdoor_activity_score": 82.0,
                "pm25_to_pm10_ratio": 0.48,
            },
        ]
    )

    rose = build_pollution_wind_rose(hourly)
    assert list(rose["wind_compass_dir"]) == ["NE", "SE"]
    assert list(rose["avg_pm2_5"]) == [40.0, 15.0]
    assert build_pollution_wind_rose(hourly.drop(columns=["wind_direction_10m"])).empty

    comfort = summarize_comfort_and_muggy(hourly, provinces)
    assert len(comfort) == 2
    north_row = comfort[comfort["region"] == "North"].iloc[0]
    assert north_row["muggy_hours"] == 1
    assert north_row["heat_gap"] == 1.0
    assert north_row["avg_outdoor_score"] == 65.0

    corrs = compute_weather_correlations(hourly)
    assert corrs["pressure_vs_pm25"] == 1.0
    assert corrs["uv_vs_ozone"] == 1.0


def test_get_province_7d_forecast_filters_to_latest_issued_date() -> None:
    df = pd.DataFrame(
        [
            {
                "province_id": "HN",
                "issued_date": date(2026, 12, 11),
                "forecast_date": date(2026, 12, 12),
                "dominant_weather_code": 61,
            },
            {
                "province_id": "HN",
                "issued_date": date(2026, 12, 12),
                "forecast_date": date(2026, 12, 12),
                "dominant_weather_code": 0,
            },
            {
                "province_id": "HN",
                "issued_date": date(2026, 12, 12),
                "forecast_date": date(2026, 12, 13),
                "dominant_weather_code": 2,
            },
        ]
    )
    latest = get_province_7d_forecast(df, "HN")
    assert len(latest) == 2
    assert set(latest["issued_date"]) == {date(2026, 12, 12)}
    assert list(latest["weather_label"]) == ["Quang đãng", "Ít / Nhiều mây"]


def test_dashboard_app_parses_cleanly() -> None:
    app_path = Path(__file__).resolve().parents[1] / "dashboard" / "app.py"
    source = app_path.read_text(encoding="utf-8")
    ast.parse(source, filename=str(app_path))
