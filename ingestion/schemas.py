"""Pydantic schemas for Open-Meteo responses and Bronze JSON envelopes."""

from __future__ import annotations

from collections import defaultdict
from typing import Literal, TypeVar

from pydantic import BaseModel, ConfigDict, model_validator


class _HourlySeriesMixin(BaseModel):
    """Shared validator ensuring non-empty `time` and equal-length hourly arrays."""

    time: list[str]

    @model_validator(mode="after")
    def validate_series_lengths(self) -> _HourlySeriesMixin:
        n = len(self.time)
        if n == 0:
            raise ValueError("hourly.time must not be empty")
        for field_name in self.__class__.model_fields:
            if field_name == "time":
                continue
            values = getattr(self, field_name)
            if values is None:
                continue
            if len(values) != n:
                raise ValueError(
                    f"hourly.{field_name} length ({len(values)}) does not match time length ({n})"
                )
        return self


class WeatherHourlyData(_HourlySeriesMixin):
    """Hourly weather arrays returned by Open-Meteo Forecast/Archive APIs."""

    temperature_2m: list[float | None]
    relative_humidity_2m: list[float | None]
    precipitation: list[float | None]
    wind_speed_10m: list[float | None]
    weather_code: list[int | None]
    apparent_temperature: list[float | None] | None = None
    dew_point_2m: list[float | None] | None = None
    wind_direction_10m: list[float | None] | None = None
    surface_pressure: list[float | None] | None = None
    cloud_cover: list[float | None] | None = None


class AirQualityHourlyData(_HourlySeriesMixin):
    """Hourly air quality arrays returned by Open-Meteo Air Quality API."""

    pm2_5: list[float | None]
    pm10: list[float | None]
    carbon_monoxide: list[float | None]
    nitrogen_dioxide: list[float | None]
    sulphur_dioxide: list[float | None]
    ozone: list[float | None]
    us_aqi: list[float | None]
    european_aqi: list[float | None]
    uv_index: list[float | None] | None = None
    dust: list[float | None] | None = None


class WeatherForecastHourlyData(_HourlySeriesMixin):
    """Hourly 7-day weather forecast arrays from Open-Meteo Forecast API."""

    temperature_2m: list[float | None]
    relative_humidity_2m: list[float | None]
    precipitation_probability: list[float | None]
    precipitation: list[float | None]
    wind_speed_10m: list[float | None]
    weather_code: list[int | None]
    apparent_temperature: list[float | None] | None = None
    dew_point_2m: list[float | None] | None = None
    wind_direction_10m: list[float | None] | None = None
    surface_pressure: list[float | None] | None = None
    cloud_cover: list[float | None] | None = None


class AirQualityForecastHourlyData(_HourlySeriesMixin):
    """Hourly 5-day air quality forecast arrays from Open-Meteo Air Quality API."""

    pm2_5: list[float | None]
    pm10: list[float | None]
    us_aqi: list[float | None]
    european_aqi: list[float | None]
    uv_index: list[float | None] | None = None


class _BaseOpenMeteoResponse(BaseModel):
    """Common top-level metadata from Open-Meteo responses."""

    model_config = ConfigDict(extra="allow")

    latitude: float
    longitude: float
    utc_offset_seconds: int
    timezone: str
    timezone_abbreviation: str | None = None
    elevation: float | None = None
    hourly_units: dict[str, str]


class OpenMeteoWeatherResponse(_BaseOpenMeteoResponse):
    """Validated Open-Meteo weather API response."""

    hourly: WeatherHourlyData


class OpenMeteoAirQualityResponse(_BaseOpenMeteoResponse):
    """Validated Open-Meteo air quality API response."""

    hourly: AirQualityHourlyData


class OpenMeteoWeatherForecastResponse(_BaseOpenMeteoResponse):
    """Validated Open-Meteo 7-day weather forecast response."""

    hourly: WeatherForecastHourlyData


class OpenMeteoAirQualityForecastResponse(_BaseOpenMeteoResponse):
    """Validated Open-Meteo 5-day air quality forecast response."""

    hourly: AirQualityForecastHourlyData


ResponseT = TypeVar("ResponseT", OpenMeteoWeatherResponse, OpenMeteoAirQualityResponse)


class BronzeEnvelope(BaseModel):
    """Envelope stored per `(source, date, province_id)` in MinIO Bronze."""

    source: Literal["weather", "air_quality"]
    province_id: str
    province_name: str
    region: str
    target_date: str
    ingested_at_utc: str
    api_endpoint: str
    payload: OpenMeteoWeatherResponse | OpenMeteoAirQualityResponse


class ForecastBronzeEnvelope(BaseModel):
    """Envelope stored per `(source, issue_date, province_id)` in MinIO Bronze."""

    source: Literal["weather_forecast", "aqi_forecast"]
    province_id: str
    province_name: str
    region: str
    issued_date: str
    issued_at_utc: str
    forecast_days: int
    api_endpoint: str
    payload: OpenMeteoWeatherForecastResponse | OpenMeteoAirQualityForecastResponse


def split_response_by_date(response: ResponseT) -> dict[str, ResponseT]:
    """Split a multi-day Open-Meteo response into daily responses keyed by `YYYY-MM-DD`."""
    indices_by_date: dict[str, list[int]] = defaultdict(list)
    for idx, ts in enumerate(response.hourly.time):
        indices_by_date[ts[:10]].append(idx)

    hourly_cls = type(response.hourly)
    hourly_fields = list(hourly_cls.model_fields.keys())
    base_data = response.model_dump(exclude={"hourly"})

    daily_responses: dict[str, ResponseT] = {}
    for day_str, idxs in sorted(indices_by_date.items()):
        sliced_hourly: dict[str, list | None] = {}
        for field in hourly_fields:
            values = getattr(response.hourly, field)
            sliced_hourly[field] = None if values is None else [values[i] for i in idxs]
        daily_responses[day_str] = type(response)(
            **base_data,
            hourly=hourly_cls(**sliced_hourly),
        )
    return daily_responses
