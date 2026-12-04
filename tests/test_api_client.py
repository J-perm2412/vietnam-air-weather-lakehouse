"""Unit tests for OpenMeteoClient routing, query params, and retry behavior."""

from __future__ import annotations

from datetime import date
from unittest.mock import MagicMock

import pytest
import requests

from ingestion.api_client import OpenMeteoClient
from ingestion.config import HttpConfig, OpenMeteoConfig, Province


def _sample_configs() -> tuple[OpenMeteoConfig, HttpConfig, Province]:
    om_cfg = OpenMeteoConfig(
        weather_forecast_url="https://api.open-meteo.com/v1/forecast",
        weather_archive_url="https://archive-api.open-meteo.com/v1/archive",
        air_quality_url="https://air-quality-api.open-meteo.com/v1/air-quality",
        timezone="Asia/Ho_Chi_Minh",
        weather_hourly_variables=[
            "temperature_2m",
            "relative_humidity_2m",
            "precipitation",
            "wind_speed_10m",
            "weather_code",
        ],
        air_quality_hourly_variables=[
            "pm2_5",
            "pm10",
            "carbon_monoxide",
            "nitrogen_dioxide",
            "sulphur_dioxide",
            "ozone",
            "us_aqi",
            "european_aqi",
        ],
    )
    http_cfg = HttpConfig(
        timeout_seconds=10,
        max_retries=2,
        backoff_seconds=1.0,
        request_delay_seconds=0.0,
    )
    province = Province(
        province_id="HN",
        province_name="Ha Noi",
        city_center="Ha Noi",
        region="North",
        latitude=21.0285,
        longitude=105.8542,
    )
    return om_cfg, http_cfg, province


def _mock_response(status_code: int, json_data: dict | None = None) -> MagicMock:
    resp = MagicMock()
    resp.status_code = status_code
    resp.json.return_value = json_data or {}
    if status_code >= 400:
        err = requests.HTTPError(f"HTTP {status_code}", response=resp)
        resp.raise_for_status.side_effect = err
    else:
        resp.raise_for_status.return_value = None
    return resp


def _valid_weather_json() -> dict:
    return {
        "latitude": 21.0285,
        "longitude": 105.8542,
        "utc_offset_seconds": 25200,
        "timezone": "Asia/Ho_Chi_Minh",
        "hourly_units": {"time": "iso8601"},
        "hourly": {
            "time": ["2026-12-03T00:00"],
            "temperature_2m": [22.0],
            "relative_humidity_2m": [90.0],
            "precipitation": [0.0],
            "wind_speed_10m": [5.0],
            "weather_code": [2],
        },
    }


def _valid_aqi_json() -> dict:
    return {
        "latitude": 21.0285,
        "longitude": 105.8542,
        "utc_offset_seconds": 25200,
        "timezone": "Asia/Ho_Chi_Minh",
        "hourly_units": {"time": "iso8601"},
        "hourly": {
            "time": ["2026-12-03T00:00"],
            "pm2_5": [25.0],
            "pm10": [30.0],
            "carbon_monoxide": [600.0],
            "nitrogen_dioxide": [30.0],
            "sulphur_dioxide": [20.0],
            "ozone": [35.0],
            "us_aqi": [78.0],
            "european_aqi": [42.0],
        },
    }


def test_select_weather_segments_routing() -> None:
    om_cfg, http_cfg, _ = _sample_configs()
    client = OpenMeteoClient(om_cfg, http_cfg)
    today = date(2026, 12, 4)  # cutoff = 2026-11-29

    archive_only = client.select_weather_segments(
        date(2026, 11, 20), date(2026, 11, 29), today=today
    )
    assert archive_only == [(om_cfg.weather_archive_url, date(2026, 11, 20), date(2026, 11, 29))]

    forecast_only = client.select_weather_segments(
        date(2026, 11, 30), date(2026, 12, 3), today=today
    )
    assert forecast_only == [
        (om_cfg.weather_forecast_url, date(2026, 11, 30), date(2026, 12, 3))
    ]

    split = client.select_weather_segments(date(2026, 11, 27), date(2026, 12, 2), today=today)
    assert split == [
        (om_cfg.weather_archive_url, date(2026, 11, 27), date(2026, 11, 29)),
        (om_cfg.weather_forecast_url, date(2026, 11, 30), date(2026, 12, 2)),
    ]


def test_fetch_weather_and_air_quality_params_and_retry_503() -> None:
    om_cfg, http_cfg, province = _sample_configs()
    session = MagicMock(spec=requests.Session)
    session.headers = {}
    sleeps: list[float] = []

    session.get.side_effect = [
        _mock_response(503),
        _mock_response(200, _valid_weather_json()),
        _mock_response(429),
        _mock_response(200, _valid_aqi_json()),
    ]

    client = OpenMeteoClient(om_cfg, http_cfg, session=session, sleep_fn=sleeps.append)

    weather_results = client.fetch_weather(
        province, date(2026, 12, 3), date(2026, 12, 3), today=date(2026, 12, 4)
    )
    endpoint, weather_resp = weather_results[0]
    assert endpoint == om_cfg.weather_forecast_url
    assert weather_resp.hourly.temperature_2m == [22.0]

    aqi_endpoint, aqi_resp = client.fetch_air_quality(
        province, date(2026, 12, 3), date(2026, 12, 3)
    )
    assert aqi_endpoint == om_cfg.air_quality_url
    assert aqi_resp.hourly.pm2_5 == [25.0]
    assert sleeps == [1.0, 1.0]

    first_call_kwargs = session.get.call_args_list[0].kwargs
    assert first_call_kwargs["params"]["latitude"] == 21.0285
    assert first_call_kwargs["params"]["timezone"] == "Asia/Ho_Chi_Minh"
    assert first_call_kwargs["timeout"] == 10


def test_retry_on_timeout_and_fail_after_exhausting_retries() -> None:
    om_cfg, http_cfg, province = _sample_configs()
    session = MagicMock(spec=requests.Session)
    session.headers = {}
    sleeps: list[float] = []

    session.get.side_effect = requests.Timeout("timed out")
    client = OpenMeteoClient(om_cfg, http_cfg, session=session, sleep_fn=sleeps.append)

    with pytest.raises(requests.Timeout):
        client.fetch_air_quality(province, date(2026, 12, 3), date(2026, 12, 3))

    assert session.get.call_count == 3  # 1 initial + 2 retries
    assert sleeps == [1.0, 2.0]


def test_no_retry_on_non_retryable_400() -> None:
    om_cfg, http_cfg, province = _sample_configs()
    session = MagicMock(spec=requests.Session)
    session.headers = {}
    sleeps: list[float] = []

    session.get.return_value = _mock_response(400)
    client = OpenMeteoClient(om_cfg, http_cfg, session=session, sleep_fn=sleeps.append)

    with pytest.raises(requests.HTTPError):
        client.fetch_air_quality(province, date(2026, 12, 3), date(2026, 12, 3))

    assert session.get.call_count == 1
    assert sleeps == []


def test_fetch_weather_and_aqi_batch_multi_province() -> None:
    om_cfg, http_cfg, hn = _sample_configs()
    hcm = Province(
        province_id="HCM",
        province_name="Ho Chi Minh City",
        city_center="Ho Chi Minh City",
        region="South",
        latitude=10.8231,
        longitude=106.6297,
    )
    session = MagicMock(spec=requests.Session)
    session.headers = {}

    w1 = _valid_weather_json()
    w2 = _valid_weather_json()
    w2["hourly"]["temperature_2m"] = [28.0]

    a1 = _valid_aqi_json()
    a2 = _valid_aqi_json()
    a2["hourly"]["pm2_5"] = [19.0]

    session.get.side_effect = [
        _mock_response(200, [w1, w2]),
        _mock_response(200, [a1, a2]),
    ]

    client = OpenMeteoClient(om_cfg, http_cfg, session=session)
    w_batch = client.fetch_weather_batch(
        [hn, hcm], date(2026, 12, 3), date(2026, 12, 3), today=date(2026, 12, 4)
    )
    a_batch = client.fetch_air_quality_batch([hn, hcm], date(2026, 12, 3), date(2026, 12, 3))

    assert w_batch["HN"][0][1].hourly.temperature_2m == [22.0]
    assert w_batch["HCM"][0][1].hourly.temperature_2m == [28.0]
    assert a_batch["HN"][1].hourly.pm2_5 == [25.0]
    assert a_batch["HCM"][1].hourly.pm2_5 == [19.0]

    weather_params = session.get.call_args_list[0].kwargs["params"]
    assert weather_params["latitude"] == "21.0285,10.8231"
    assert weather_params["longitude"] == "105.8542,106.6297"
    assert session.get.call_count == 2

