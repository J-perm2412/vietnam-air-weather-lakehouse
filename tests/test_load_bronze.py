"""Unit tests for Bronze key formatting, ingestion orchestration, and CLI guards."""

from __future__ import annotations

from datetime import date
from unittest.mock import MagicMock

from ingestion.config import Province
from ingestion.load_bronze import ingest_bronze, main
from ingestion.schemas import OpenMeteoAirQualityResponse, OpenMeteoWeatherResponse
from ingestion.storage import build_bronze_key


class FakeStorage:
    """In-memory stand-in for `MinioStorage`."""

    def __init__(self) -> None:
        self.objects: dict[str, dict] = {}

    def put_json(self, key: str, data: dict) -> str:
        self.objects[key] = data
        return f"s3://lakehouse/{key}"


def _sample_province() -> Province:
    return Province(
        province_id="HN",
        province_name="Ha Noi",
        city_center="Ha Noi",
        region="North",
        latitude=21.0285,
        longitude=105.8542,
    )


def _fake_weather_response() -> OpenMeteoWeatherResponse:
    return OpenMeteoWeatherResponse.model_validate(
        {
            "latitude": 21.0285,
            "longitude": 105.8542,
            "utc_offset_seconds": 25200,
            "timezone": "Asia/Ho_Chi_Minh",
            "hourly_units": {"time": "iso8601"},
            "hourly": {
                "time": ["2026-12-03T00:00", "2026-12-03T01:00"],
                "temperature_2m": [22.0, 21.5],
                "relative_humidity_2m": [90.0, 91.0],
                "precipitation": [0.0, 0.0],
                "wind_speed_10m": [5.0, 4.8],
                "weather_code": [2, 3],
            },
        }
    )


def _fake_aqi_response() -> OpenMeteoAirQualityResponse:
    return OpenMeteoAirQualityResponse.model_validate(
        {
            "latitude": 21.0285,
            "longitude": 105.8542,
            "utc_offset_seconds": 25200,
            "timezone": "Asia/Ho_Chi_Minh",
            "hourly_units": {"time": "iso8601"},
            "hourly": {
                "time": ["2026-12-03T00:00", "2026-12-03T01:00"],
                "pm2_5": [25.0, 26.0],
                "pm10": [30.0, 31.0],
                "carbon_monoxide": [600.0, 590.0],
                "nitrogen_dioxide": [30.0, 29.0],
                "sulphur_dioxide": [20.0, 19.0],
                "ozone": [35.0, 36.0],
                "us_aqi": [78.0, 80.0],
                "european_aqi": [42.0, 43.0],
            },
        }
    )


def test_build_bronze_key_hive_partitioning() -> None:
    key = build_bronze_key("bronze", "weather", "2026-12-03", "HN")
    assert key == "bronze/weather/year=2026/month=12/day=03/HN.json"


def test_ingest_bronze_uploads_and_respects_dry_run() -> None:
    client = MagicMock()
    client.fetch_weather.return_value = [
        ("https://api.open-meteo.com/v1/forecast", _fake_weather_response())
    ]
    client.fetch_air_quality.return_value = (
        "https://air-quality-api.open-meteo.com/v1/air-quality",
        _fake_aqi_response(),
    )

    storage = FakeStorage()
    province = _sample_province()

    summary = ingest_bronze(
        start_date=date(2026, 12, 3),
        end_date=date(2026, 12, 3),
        sources=["weather", "air_quality"],
        provinces=[province],
        client=client,
        storage=storage,  # type: ignore[arg-type]
        dry_run=False,
    )

    assert not summary.errors
    assert len(summary.uploaded_keys) == 2
    assert "bronze/weather/year=2026/month=12/day=03/HN.json" in storage.objects
    assert "bronze/air_quality/year=2026/month=12/day=03/HN.json" in storage.objects

    dry_storage = FakeStorage()
    dry_summary = ingest_bronze(
        start_date=date(2026, 12, 3),
        end_date=date(2026, 12, 3),
        sources=["weather"],
        provinces=[province],
        client=client,
        storage=dry_storage,  # type: ignore[arg-type]
        dry_run=True,
    )
    assert dry_summary.dry_run_keys == ["bronze/weather/year=2026/month=12/day=03/HN.json"]
    assert dry_storage.objects == {}


def test_cli_validation_errors_return_nonzero() -> None:
    assert main(["--start-date", "2026-12-05", "--end-date", "2026-12-01", "--dry-run"]) == 1
    assert (
        main(["--start-date", "2026-12-03", "--provinces", "UNKNOWN_CITY", "--dry-run"]) == 1
    )
