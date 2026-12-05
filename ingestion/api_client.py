"""HTTP client for Open-Meteo Weather and Air Quality APIs."""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from datetime import date, datetime, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import requests

from ingestion.config import HttpConfig, OpenMeteoConfig, Province
from ingestion.schemas import (
    OpenMeteoAirQualityForecastResponse,
    OpenMeteoAirQualityResponse,
    OpenMeteoWeatherForecastResponse,
    OpenMeteoWeatherResponse,
)

logger = logging.getLogger(__name__)

ARCHIVE_LAG_DAYS = 5
RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}
DEFAULT_VN_TZ = timezone(timedelta(hours=7))


def get_vn_today(tz_name: str = "Asia/Ho_Chi_Minh") -> date:
    """Return today's date in the configured timezone, falling back to UTC+7 on Windows."""
    try:
        tz = ZoneInfo(tz_name)
    except ZoneInfoNotFoundError:
        tz = DEFAULT_VN_TZ
    return datetime.now(tz).date()


class OpenMeteoClient:
    """Resilient client for Open-Meteo Weather (Forecast/Archive) and Air Quality APIs."""

    def __init__(
        self,
        open_meteo_config: OpenMeteoConfig,
        http_config: HttpConfig,
        session: requests.Session | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self.open_meteo_config = open_meteo_config
        self.http_config = http_config
        self.session = session or requests.Session()
        self.session.headers.setdefault("User-Agent", "vietnam-air-weather-lakehouse/0.1.0")
        self.sleep_fn = sleep_fn

    def select_weather_segments(
        self,
        start_date: date,
        end_date: date,
        today: date | None = None,
    ) -> list[tuple[str, date, date]]:
        """Split a date range between weather archive and forecast endpoints."""
        if start_date > end_date:
            raise ValueError(f"start_date ({start_date}) must be <= end_date ({end_date})")

        ref_today = today or get_vn_today(self.open_meteo_config.timezone)
        cutoff = ref_today - timedelta(days=ARCHIVE_LAG_DAYS)

        if end_date <= cutoff:
            return [(self.open_meteo_config.weather_archive_url, start_date, end_date)]
        if start_date > cutoff:
            return [(self.open_meteo_config.weather_forecast_url, start_date, end_date)]
        return [
            (self.open_meteo_config.weather_archive_url, start_date, cutoff),
            (
                self.open_meteo_config.weather_forecast_url,
                cutoff + timedelta(days=1),
                end_date,
            ),
        ]

    def _get_json(self, url: str, params: dict[str, Any]) -> Any:
        """Perform GET request with retries on transient errors and optional rate limiting."""
        max_retries = self.http_config.max_retries
        last_exc: Exception | None = None

        for attempt in range(max_retries + 1):
            try:
                response = self.session.get(
                    url,
                    params=params,
                    timeout=self.http_config.timeout_seconds,
                )
                if response.status_code in RETRYABLE_STATUS_CODES:
                    response.raise_for_status()
                if 400 <= response.status_code < 500:
                    response.raise_for_status()
                response.raise_for_status()

                if self.http_config.request_delay_seconds > 0:
                    self.sleep_fn(self.http_config.request_delay_seconds)
                return response.json()
            except requests.HTTPError as exc:
                status = exc.response.status_code if exc.response is not None else None
                if status is not None and status not in RETRYABLE_STATUS_CODES:
                    raise
                last_exc = exc
            except requests.RequestException as exc:
                last_exc = exc

            if attempt < max_retries:
                delay = self.http_config.backoff_seconds * (2**attempt)
                logger.warning(
                    "Transient error calling %s (attempt %d/%d): %s. Retrying in %.1fs",
                    url,
                    attempt + 1,
                    max_retries + 1,
                    last_exc,
                    delay,
                )
                self.sleep_fn(delay)

        assert last_exc is not None
        raise last_exc

    def fetch_weather(
        self,
        province: Province,
        start_date: date,
        end_date: date,
        today: date | None = None,
    ) -> list[tuple[str, OpenMeteoWeatherResponse]]:
        """Fetch hourly weather data for a province across archive/forecast segments."""
        segments = self.select_weather_segments(start_date, end_date, today=today)
        results: list[tuple[str, OpenMeteoWeatherResponse]] = []

        for endpoint, seg_start, seg_end in segments:
            params = {
                "latitude": province.latitude,
                "longitude": province.longitude,
                "hourly": ",".join(self.open_meteo_config.weather_hourly_variables),
                "timezone": self.open_meteo_config.timezone,
                "start_date": seg_start.isoformat(),
                "end_date": seg_end.isoformat(),
            }
            raw = self._get_json(endpoint, params)
            results.append((endpoint, OpenMeteoWeatherResponse.model_validate(raw)))
        return results

    def fetch_air_quality(
        self,
        province: Province,
        start_date: date,
        end_date: date,
    ) -> tuple[str, OpenMeteoAirQualityResponse]:
        """Fetch hourly air quality data for a province."""
        if start_date > end_date:
            raise ValueError(f"start_date ({start_date}) must be <= end_date ({end_date})")

        endpoint = self.open_meteo_config.air_quality_url
        params = {
            "latitude": province.latitude,
            "longitude": province.longitude,
            "hourly": ",".join(self.open_meteo_config.air_quality_hourly_variables),
            "timezone": self.open_meteo_config.timezone,
            "start_date": start_date.isoformat(),
            "end_date": end_date.isoformat(),
        }
        raw = self._get_json(endpoint, params)
        return endpoint, OpenMeteoAirQualityResponse.model_validate(raw)

    @staticmethod
    def _normalize_batch_response(raw: Any, expected_count: int) -> list[dict[str, Any]]:
        """Normalize single-location dict or multi-location list into a fixed-length list."""
        if expected_count == 1:
            if isinstance(raw, dict):
                return [raw]
            if isinstance(raw, list) and len(raw) == 1 and isinstance(raw[0], dict):
                return raw
        elif (
            isinstance(raw, list)
            and len(raw) == expected_count
            and all(isinstance(item, dict) for item in raw)
        ):
            return raw
        raise ValueError(
            f"Expected {expected_count} Open-Meteo location payload(s), got {type(raw).__name__}"
        )

    def fetch_weather_batch(
        self,
        provinces: list[Province],
        start_date: date,
        end_date: date,
        today: date | None = None,
    ) -> dict[str, list[tuple[str, OpenMeteoWeatherResponse]]]:
        """Fetch hourly weather data for multiple provinces in batched HTTP calls."""
        if not provinces:
            return {}

        segments = self.select_weather_segments(start_date, end_date, today=today)
        results: dict[str, list[tuple[str, OpenMeteoWeatherResponse]]] = {
            p.province_id: [] for p in provinces
        }
        lat_param = ",".join(str(p.latitude) for p in provinces)
        lon_param = ",".join(str(p.longitude) for p in provinces)

        for endpoint, seg_start, seg_end in segments:
            params = {
                "latitude": lat_param,
                "longitude": lon_param,
                "hourly": ",".join(self.open_meteo_config.weather_hourly_variables),
                "timezone": self.open_meteo_config.timezone,
                "start_date": seg_start.isoformat(),
                "end_date": seg_end.isoformat(),
            }
            raw = self._get_json(endpoint, params)
            items = self._normalize_batch_response(raw, len(provinces))
            for province, item in zip(provinces, items, strict=True):
                results[province.province_id].append(
                    (endpoint, OpenMeteoWeatherResponse.model_validate(item))
                )
        return results

    def fetch_air_quality_batch(
        self,
        provinces: list[Province],
        start_date: date,
        end_date: date,
    ) -> dict[str, tuple[str, OpenMeteoAirQualityResponse]]:
        """Fetch hourly air quality data for multiple provinces in one batched HTTP call."""
        if start_date > end_date:
            raise ValueError(f"start_date ({start_date}) must be <= end_date ({end_date})")
        if not provinces:
            return {}

        endpoint = self.open_meteo_config.air_quality_url
        params = {
            "latitude": ",".join(str(p.latitude) for p in provinces),
            "longitude": ",".join(str(p.longitude) for p in provinces),
            "hourly": ",".join(self.open_meteo_config.air_quality_hourly_variables),
            "timezone": self.open_meteo_config.timezone,
            "start_date": start_date.isoformat(),
            "end_date": end_date.isoformat(),
        }
        raw = self._get_json(endpoint, params)
        items = self._normalize_batch_response(raw, len(provinces))
        return {
            province.province_id: (endpoint, OpenMeteoAirQualityResponse.model_validate(item))
            for province, item in zip(provinces, items, strict=True)
        }

    def fetch_weather_forecast(
        self,
        province: Province,
        forecast_days: int | None = None,
    ) -> tuple[str, OpenMeteoWeatherForecastResponse]:
        """Fetch multi-day hourly weather forecast for a single province."""
        days = forecast_days or self.open_meteo_config.forecast_weather_days
        endpoint = self.open_meteo_config.weather_forecast_url
        params = {
            "latitude": province.latitude,
            "longitude": province.longitude,
            "hourly": ",".join(self.open_meteo_config.weather_forecast_hourly_variables),
            "timezone": self.open_meteo_config.timezone,
            "forecast_days": days,
        }
        raw = self._get_json(endpoint, params)
        return endpoint, OpenMeteoWeatherForecastResponse.model_validate(raw)

    def fetch_weather_forecast_batch(
        self,
        provinces: list[Province],
        forecast_days: int | None = None,
    ) -> dict[str, tuple[str, OpenMeteoWeatherForecastResponse]]:
        """Fetch multi-day hourly weather forecasts for multiple provinces in one HTTP call."""
        if not provinces:
            return {}
        days = forecast_days or self.open_meteo_config.forecast_weather_days
        endpoint = self.open_meteo_config.weather_forecast_url
        params = {
            "latitude": ",".join(str(p.latitude) for p in provinces),
            "longitude": ",".join(str(p.longitude) for p in provinces),
            "hourly": ",".join(self.open_meteo_config.weather_forecast_hourly_variables),
            "timezone": self.open_meteo_config.timezone,
            "forecast_days": days,
        }
        raw = self._get_json(endpoint, params)
        items = self._normalize_batch_response(raw, len(provinces))
        return {
            province.province_id: (
                endpoint,
                OpenMeteoWeatherForecastResponse.model_validate(item),
            )
            for province, item in zip(provinces, items, strict=True)
        }

    def fetch_aqi_forecast(
        self,
        province: Province,
        forecast_days: int | None = None,
    ) -> tuple[str, OpenMeteoAirQualityForecastResponse]:
        """Fetch multi-day hourly AQI forecast for a single province."""
        days = forecast_days or self.open_meteo_config.forecast_aqi_days
        endpoint = self.open_meteo_config.air_quality_url
        params = {
            "latitude": province.latitude,
            "longitude": province.longitude,
            "hourly": ",".join(self.open_meteo_config.air_quality_forecast_hourly_variables),
            "timezone": self.open_meteo_config.timezone,
            "forecast_days": days,
        }
        raw = self._get_json(endpoint, params)
        return endpoint, OpenMeteoAirQualityForecastResponse.model_validate(raw)

    def fetch_aqi_forecast_batch(
        self,
        provinces: list[Province],
        forecast_days: int | None = None,
    ) -> dict[str, tuple[str, OpenMeteoAirQualityForecastResponse]]:
        """Fetch multi-day hourly AQI forecasts for multiple provinces in one HTTP call."""
        if not provinces:
            return {}
        days = forecast_days or self.open_meteo_config.forecast_aqi_days
        endpoint = self.open_meteo_config.air_quality_url
        params = {
            "latitude": ",".join(str(p.latitude) for p in provinces),
            "longitude": ",".join(str(p.longitude) for p in provinces),
            "hourly": ",".join(self.open_meteo_config.air_quality_forecast_hourly_variables),
            "timezone": self.open_meteo_config.timezone,
            "forecast_days": days,
        }
        raw = self._get_json(endpoint, params)
        items = self._normalize_batch_response(raw, len(provinces))
        return {
            province.province_id: (
                endpoint,
                OpenMeteoAirQualityForecastResponse.model_validate(item),
            )
            for province, item in zip(provinces, items, strict=True)
        }
