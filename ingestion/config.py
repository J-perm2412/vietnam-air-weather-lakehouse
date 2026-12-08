"""Configuration loaders and Pydantic settings models for Bronze ingestion."""

from __future__ import annotations

import csv
import os
from pathlib import Path

import yaml
from dotenv import load_dotenv
from pydantic import BaseModel, Field

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_SETTINGS_PATH = PROJECT_ROOT / "config" / "settings.yaml"
DEFAULT_PROVINCES_PATH = PROJECT_ROOT / "config" / "provinces_vn.csv"


class Province(BaseModel):
    """Metadata and coordinates for a Vietnamese province/municipality."""

    province_id: str
    province_name: str
    city_center: str
    region: str
    latitude: float
    longitude: float


class OpenMeteoConfig(BaseModel):
    """Open-Meteo API endpoints and requested hourly variables."""

    weather_forecast_url: str
    weather_archive_url: str
    air_quality_url: str
    timezone: str = "Asia/Ho_Chi_Minh"
    weather_hourly_variables: list[str]
    air_quality_hourly_variables: list[str]
    forecast_weather_days: int = 7
    forecast_aqi_days: int = 5
    weather_forecast_hourly_variables: list[str] = Field(
        default_factory=lambda: [
            "temperature_2m",
            "relative_humidity_2m",
            "precipitation_probability",
            "precipitation",
            "wind_speed_10m",
            "weather_code",
            "apparent_temperature",
            "dew_point_2m",
            "wind_direction_10m",
            "surface_pressure",
            "cloud_cover",
        ]
    )
    air_quality_forecast_hourly_variables: list[str] = Field(
        default_factory=lambda: [
            "pm2_5",
            "pm10",
            "us_aqi",
            "european_aqi",
            "uv_index",
        ]
    )


class HttpConfig(BaseModel):
    """HTTP client timeout, retry, and rate-limiting settings."""

    timeout_seconds: int = 30
    max_retries: int = 3
    backoff_seconds: float = 2.0
    request_delay_seconds: float = 0.2


class LakehouseConfig(BaseModel):
    """Storage layer prefixes inside the lakehouse bucket."""

    prefixes: dict[str, str] = Field(
        default_factory=lambda: {"bronze": "bronze", "silver": "silver", "gold": "gold"}
    )


class MinioConfig(BaseModel):
    """S3-compatible MinIO connection settings loaded from environment variables."""

    endpoint: str = "http://localhost:9000"
    access_key: str = "minioadmin"
    secret_key: str = "minioadmin"
    bucket: str = "lakehouse"
    region: str = "us-east-1"

    @classmethod
    def from_env(cls) -> MinioConfig:
        """Build MinioConfig from environment variables with .env.example defaults."""
        return cls(
            endpoint=os.getenv("MINIO_ENDPOINT", "http://localhost:9000"),
            access_key=os.getenv("MINIO_ROOT_USER", "minioadmin"),
            secret_key=os.getenv("MINIO_ROOT_PASSWORD", "minioadmin"),
            bucket=os.getenv("MINIO_BUCKET", "lakehouse"),
            region=os.getenv("AWS_REGION", "us-east-1"),
        )


class AppConfig(BaseModel):
    """Top-level configuration combining YAML pipeline settings and MinIO env."""

    open_meteo: OpenMeteoConfig
    http: HttpConfig
    lakehouse: LakehouseConfig
    minio: MinioConfig


def load_app_config(settings_path: Path | None = None) -> AppConfig:
    """Load `.env` and `config/settings.yaml` into an `AppConfig` instance."""
    load_dotenv(PROJECT_ROOT / ".env")
    path = settings_path or DEFAULT_SETTINGS_PATH
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    return AppConfig(
        open_meteo=OpenMeteoConfig(**raw["open_meteo"]),
        http=HttpConfig(**raw["http"]),
        lakehouse=LakehouseConfig(**raw["lakehouse"]),
        minio=MinioConfig.from_env(),
    )


def load_provinces(csv_path: Path | None = None) -> list[Province]:
    """Load Vietnamese province coordinates from `config/provinces_vn.csv`."""
    path = csv_path or DEFAULT_PROVINCES_PATH
    with path.open("r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        return [
            Province(
                province_id=row["province_id"].strip(),
                province_name=row["province_name"].strip(),
                city_center=row["city_center"].strip(),
                region=row["region"].strip(),
                latitude=float(row["latitude"]),
                longitude=float(row["longitude"]),
            )
            for row in reader
        ]
