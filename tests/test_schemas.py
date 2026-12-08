"""Unit tests for Pydantic schemas and daily response splitting."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from ingestion.schemas import (
    OpenMeteoAirQualityResponse,
    OpenMeteoWeatherResponse,
    split_response_by_date,
)


def _sample_weather_payload(hours: int = 2) -> dict:
    times = [f"2026-12-03T{h:02d}:00" for h in range(hours)]
    return {
        "latitude": 21.0285,
        "longitude": 105.8542,
        "utc_offset_seconds": 25200,
        "timezone": "Asia/Ho_Chi_Minh",
        "timezone_abbreviation": "GMT+7",
        "elevation": 12.0,
        "hourly_units": {
            "time": "iso8601",
            "temperature_2m": "°C",
            "relative_humidity_2m": "%",
            "precipitation": "mm",
            "wind_speed_10m": "km/h",
            "weather_code": "wmo code",
        },
        "hourly": {
            "time": times,
            "temperature_2m": [22.5 if i % 2 == 0 else None for i in range(hours)],
            "relative_humidity_2m": [85.0 for _ in range(hours)],
            "precipitation": [0.0 for _ in range(hours)],
            "wind_speed_10m": [5.4 for _ in range(hours)],
            "weather_code": [2 if i % 2 == 0 else None for i in range(hours)],
        },
    }


def _sample_aqi_payload(hours: int = 2) -> dict:
    times = [f"2026-12-03T{h:02d}:00" for h in range(hours)]
    return {
        "latitude": 21.0285,
        "longitude": 105.8542,
        "utc_offset_seconds": 25200,
        "timezone": "Asia/Ho_Chi_Minh",
        "hourly_units": {"time": "iso8601", "pm2_5": "μg/m³"},
        "hourly": {
            "time": times,
            "pm2_5": [28.4 if i == 0 else None for i in range(hours)],
            "pm10": [35.0 for _ in range(hours)],
            "carbon_monoxide": [500.0 for _ in range(hours)],
            "nitrogen_dioxide": [22.0 for _ in range(hours)],
            "sulphur_dioxide": [11.0 for _ in range(hours)],
            "ozone": [40.0 for _ in range(hours)],
            "us_aqi": [85.0 if i == 0 else None for i in range(hours)],
            "european_aqi": [45.0 for _ in range(hours)],
        },
    }


def test_weather_and_aqi_accept_none_values() -> None:
    weather = OpenMeteoWeatherResponse.model_validate(_sample_weather_payload(hours=2))
    aqi = OpenMeteoAirQualityResponse.model_validate(_sample_aqi_payload(hours=2))

    assert weather.hourly.temperature_2m == [22.5, None]
    assert weather.hourly.weather_code == [2, None]
    assert aqi.hourly.pm2_5 == [28.4, None]
    assert aqi.hourly.us_aqi == [85.0, None]


def test_length_mismatch_raises_validation_error() -> None:
    payload = _sample_weather_payload(hours=2)
    payload["hourly"]["temperature_2m"] = [22.5]

    with pytest.raises(ValidationError, match="temperature_2m"):
        OpenMeteoWeatherResponse.model_validate(payload)


def test_empty_time_raises_validation_error() -> None:
    payload = _sample_aqi_payload(hours=0)

    with pytest.raises(ValidationError, match="must not be empty"):
        OpenMeteoAirQualityResponse.model_validate(payload)


def test_split_response_by_date_splits_48_hours() -> None:
    day1 = [f"2026-12-02T{h:02d}:00" for h in range(24)]
    day2 = [f"2026-12-03T{h:02d}:00" for h in range(24)]
    payload = _sample_weather_payload(hours=48)
    payload["hourly"]["time"] = day1 + day2
    payload["hourly"]["temperature_2m"] = [float(i) for i in range(48)]

    resp = OpenMeteoWeatherResponse.model_validate(payload)
    daily = split_response_by_date(resp)

    assert list(daily.keys()) == ["2026-12-02", "2026-12-03"]
    assert len(daily["2026-12-02"].hourly.time) == 24
    assert len(daily["2026-12-03"].hourly.time) == 24
    assert daily["2026-12-02"].hourly.temperature_2m[0] == 0.0
    assert daily["2026-12-03"].hourly.temperature_2m[0] == 24.0
    assert daily["2026-12-03"].hourly.temperature_2m[-1] == 47.0
    assert daily["2026-12-02"].hourly.apparent_temperature is None


def test_extended_optional_fields_and_length_validation() -> None:
    w_payload = _sample_weather_payload(hours=2)
    w_payload["hourly"].update(
        {
            "apparent_temperature": [24.0, 23.5],
            "dew_point_2m": [20.5, 20.0],
            "wind_direction_10m": [135.0, 180.0],
            "surface_pressure": [1012.5, 1013.0],
            "cloud_cover": [40.0, 55.0],
        }
    )
    w_resp = OpenMeteoWeatherResponse.model_validate(w_payload)
    assert w_resp.hourly.wind_direction_10m == [135.0, 180.0]
    assert w_resp.hourly.apparent_temperature == [24.0, 23.5]

    a_payload = _sample_aqi_payload(hours=2)
    a_payload["hourly"].update({"uv_index": [0.0, 4.5], "dust": [12.0, 14.0]})
    a_resp = OpenMeteoAirQualityResponse.model_validate(a_payload)
    assert a_resp.hourly.uv_index == [0.0, 4.5]
    assert a_resp.hourly.dust == [12.0, 14.0]

    bad_w = _sample_weather_payload(hours=2)
    bad_w["hourly"]["wind_direction_10m"] = [90.0]
    with pytest.raises(ValidationError, match="wind_direction_10m"):
        OpenMeteoWeatherResponse.model_validate(bad_w)
