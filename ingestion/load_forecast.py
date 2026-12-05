"""CLI entrypoint for ingesting 7-day Weather & 5-day AQI forecasts into MinIO Bronze."""

from __future__ import annotations

import argparse
import logging
from datetime import UTC, date, datetime

import requests
from botocore.exceptions import BotoCoreError, ClientError
from pydantic import ValidationError

from ingestion.api_client import OpenMeteoClient, get_vn_today
from ingestion.config import Province, load_app_config, load_provinces
from ingestion.load_bronze import IngestionSummary
from ingestion.schemas import (
    ForecastBronzeEnvelope,
    OpenMeteoAirQualityForecastResponse,
    OpenMeteoWeatherForecastResponse,
)
from ingestion.storage import MinioStorage, build_forecast_bronze_key

logger = logging.getLogger(__name__)

VALID_FORECAST_SOURCES = ("weather_forecast", "aqi_forecast")

ForecastPayload = OpenMeteoWeatherForecastResponse | OpenMeteoAirQualityForecastResponse


def _fetch_single_forecast(
    client: OpenMeteoClient,
    province: Province,
    source: str,
    weather_days: int,
    aqi_days: int,
) -> tuple[str, ForecastPayload]:
    if source == "weather_forecast":
        return client.fetch_weather_forecast(province, forecast_days=weather_days)
    return client.fetch_aqi_forecast(province, forecast_days=aqi_days)


def _fetch_batch_forecast(
    client: OpenMeteoClient,
    provinces: list[Province],
    source: str,
    weather_days: int,
    aqi_days: int,
) -> dict[str, tuple[str, ForecastPayload]]:
    if source == "weather_forecast":
        return dict(client.fetch_weather_forecast_batch(provinces, forecast_days=weather_days))
    return dict(client.fetch_aqi_forecast_batch(provinces, forecast_days=aqi_days))


def _store_forecast(
    province: Province,
    source: str,
    issued_date: date,
    forecast_days: int,
    endpoint: str,
    payload: ForecastPayload,
    storage: MinioStorage | None,
    bronze_prefix: str,
    dry_run: bool,
    summary: IngestionSummary,
) -> None:
    issued_str = issued_date.isoformat()
    key = build_forecast_bronze_key(bronze_prefix, source, issued_str, province.province_id)
    envelope = ForecastBronzeEnvelope(
        source=source,  # type: ignore[arg-type]
        province_id=province.province_id,
        province_name=province.province_name,
        region=province.region,
        issued_date=issued_str,
        issued_at_utc=datetime.now(UTC).isoformat(),
        forecast_days=forecast_days,
        api_endpoint=endpoint,
        payload=payload,
    )
    if dry_run:
        summary.dry_run_keys.append(key)
        logger.info("[DRY-RUN] Validated %s", key)
    else:
        assert storage is not None
        uri = storage.put_json(key, envelope.model_dump())
        summary.uploaded_keys.append(uri)
        logger.info("Uploaded %s", uri)


def _ingest_single_forecast(
    province: Province,
    source: str,
    issued_date: date,
    forecast_days: int,
    weather_days: int,
    aqi_days: int,
    client: OpenMeteoClient,
    storage: MinioStorage | None,
    bronze_prefix: str,
    dry_run: bool,
    summary: IngestionSummary,
) -> None:
    try:
        endpoint, payload = _fetch_single_forecast(
            client, province, source, weather_days, aqi_days
        )
        _store_forecast(
            province,
            source,
            issued_date,
            forecast_days,
            endpoint,
            payload,
            storage,
            bronze_prefix,
            dry_run,
            summary,
        )
    except (
        requests.RequestException,
        ValidationError,
        BotoCoreError,
        ClientError,
        ValueError,
        OSError,
    ) as exc:
        msg = f"{province.province_id}/{source}: {exc}"
        logger.error("Failed ingesting forecast %s", msg)
        summary.errors.append(msg)


def ingest_forecast_bronze(
    issued_date: date,
    sources: list[str],
    provinces: list[Province],
    client: OpenMeteoClient,
    storage: MinioStorage | None,
    bronze_prefix: str = "bronze",
    dry_run: bool = False,
    batch_size: int = 10,
    weather_days: int = 7,
    aqi_days: int = 5,
) -> IngestionSummary:
    """Fetch 7-day weather & 5-day AQI forecasts per province/source and upload to Bronze."""
    if batch_size < 1:
        raise ValueError(f"batch_size ({batch_size}) must be >= 1")
    if not dry_run and storage is None:
        raise ValueError("storage must be provided when dry_run is False")

    summary = IngestionSummary()

    for source in sources:
        forecast_days = weather_days if source == "weather_forecast" else aqi_days
        if batch_size > 1 and len(provinces) > 1:
            for idx in range(0, len(provinces), batch_size):
                chunk = provinces[idx : idx + batch_size]
                if len(chunk) == 1:
                    _ingest_single_forecast(
                        chunk[0],
                        source,
                        issued_date,
                        forecast_days,
                        weather_days,
                        aqi_days,
                        client,
                        storage,
                        bronze_prefix,
                        dry_run,
                        summary,
                    )
                    continue

                try:
                    batch_map = _fetch_batch_forecast(
                        client, chunk, source, weather_days, aqi_days
                    )
                except (requests.RequestException, ValidationError, ValueError) as exc:
                    logger.warning(
                        "Batch forecast fetch failed for %s (%d provinces): %s. "
                        "Falling back to single-province mode.",
                        source,
                        len(chunk),
                        exc,
                    )
                    for province in chunk:
                        _ingest_single_forecast(
                            province,
                            source,
                            issued_date,
                            forecast_days,
                            weather_days,
                            aqi_days,
                            client,
                            storage,
                            bronze_prefix,
                            dry_run,
                            summary,
                        )
                    continue

                for province in chunk:
                    try:
                        endpoint, payload = batch_map[province.province_id]
                        _store_forecast(
                            province,
                            source,
                            issued_date,
                            forecast_days,
                            endpoint,
                            payload,
                            storage,
                            bronze_prefix,
                            dry_run,
                            summary,
                        )
                    except (
                        ValidationError,
                        BotoCoreError,
                        ClientError,
                        ValueError,
                        OSError,
                    ) as exc:
                        msg = f"{province.province_id}/{source}: {exc}"
                        logger.error("Failed storing forecast %s", msg)
                        summary.errors.append(msg)
        else:
            for province in provinces:
                _ingest_single_forecast(
                    province,
                    source,
                    issued_date,
                    forecast_days,
                    weather_days,
                    aqi_days,
                    client,
                    storage,
                    bronze_prefix,
                    dry_run,
                    summary,
                )

    return summary


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Ingest Open-Meteo 7-day Weather & 5-day AQI forecasts into MinIO Bronze."
    )
    parser.add_argument(
        "--issue-date",
        type=date.fromisoformat,
        default=None,
        help="Forecast issue date (YYYY-MM-DD). Defaults to today in Asia/Ho_Chi_Minh.",
    )
    parser.add_argument(
        "--source",
        choices=["all", *VALID_FORECAST_SOURCES],
        default="all",
        help="Which forecast source(s) to ingest (default: all).",
    )
    parser.add_argument(
        "--provinces",
        type=str,
        default=None,
        help="Optional comma-separated province IDs (e.g. HN,HCM,DN).",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=10,
        help="Provinces per Open-Meteo batch API call (default: 10; 1 disables batching).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Fetch and validate forecast responses without uploading to MinIO.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint returning 0 on full success and 1 on validation or ingestion errors."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    try:
        args = _parse_args(argv)
    except SystemExit as exc:
        return int(exc.code) if isinstance(exc.code, int) else 1

    if args.batch_size < 1:
        logger.error("Invalid --batch-size (%s): must be >= 1", args.batch_size)
        return 1

    config = load_app_config()
    all_provinces = load_provinces()
    issued_date: date = args.issue_date or get_vn_today(config.open_meteo.timezone)

    if args.provinces:
        requested_ids = [p.strip().upper() for p in args.provinces.split(",") if p.strip()]
        province_map = {p.province_id.upper(): p for p in all_provinces}
        unknown = [pid for pid in requested_ids if pid not in province_map]
        if unknown:
            logger.error("Unknown province ID(s): %s", ", ".join(unknown))
            return 1
        selected_provinces = [province_map[pid] for pid in requested_ids]
    else:
        selected_provinces = all_provinces

    sources = list(VALID_FORECAST_SOURCES) if args.source == "all" else [args.source]
    client = OpenMeteoClient(config.open_meteo, config.http)
    storage = None if args.dry_run else MinioStorage(config.minio)

    summary = ingest_forecast_bronze(
        issued_date=issued_date,
        sources=sources,
        provinces=selected_provinces,
        client=client,
        storage=storage,
        bronze_prefix=config.lakehouse.prefixes.get("bronze", "bronze"),
        dry_run=args.dry_run,
        batch_size=args.batch_size,
        weather_days=config.open_meteo.forecast_weather_days,
        aqi_days=config.open_meteo.forecast_aqi_days,
    )

    logger.info(
        "Forecast ingestion complete: uploaded=%d dry_run=%d errors=%d",
        len(summary.uploaded_keys),
        len(summary.dry_run_keys),
        len(summary.errors),
    )
    return 0 if not summary.errors else 1


if __name__ == "__main__":
    raise SystemExit(main())
