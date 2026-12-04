"""CLI entrypoint for ingesting Open-Meteo Weather & Air Quality data into MinIO Bronze."""

from __future__ import annotations

import argparse
import logging
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta

import requests
from botocore.exceptions import BotoCoreError, ClientError
from pydantic import ValidationError

from ingestion.api_client import OpenMeteoClient, get_vn_today
from ingestion.config import Province, load_app_config, load_provinces
from ingestion.schemas import BronzeEnvelope, split_response_by_date
from ingestion.storage import MinioStorage, build_bronze_key

logger = logging.getLogger(__name__)

VALID_SOURCES = ("weather", "air_quality")


@dataclass
class IngestionSummary:
    """Execution summary returned by `ingest_bronze`."""

    uploaded_keys: list[str] = field(default_factory=list)
    dry_run_keys: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)


def _fetch_for_source(
    client: OpenMeteoClient,
    province: Province,
    source: str,
    start_date: date,
    end_date: date,
) -> list[tuple[str, object]]:
    if source == "weather":
        return list(client.fetch_weather(province, start_date, end_date))
    endpoint, payload = client.fetch_air_quality(province, start_date, end_date)
    return [(endpoint, payload)]


def ingest_bronze(
    start_date: date,
    end_date: date,
    sources: list[str],
    provinces: list[Province],
    client: OpenMeteoClient,
    storage: MinioStorage | None,
    bronze_prefix: str = "bronze",
    dry_run: bool = False,
) -> IngestionSummary:
    """Fetch Open-Meteo data per province/source, validate, split daily, and upload to Bronze."""
    if start_date > end_date:
        raise ValueError(f"start_date ({start_date}) must be <= end_date ({end_date})")
    if not dry_run and storage is None:
        raise ValueError("storage must be provided when dry_run is False")

    summary = IngestionSummary()

    for province in provinces:
        for source in sources:
            try:
                segments = _fetch_for_source(client, province, source, start_date, end_date)
                for endpoint, response in segments:
                    daily_map = split_response_by_date(response)  # type: ignore[arg-type]
                    for day_str, daily_payload in daily_map.items():
                        key = build_bronze_key(
                            bronze_prefix, source, day_str, province.province_id
                        )
                        envelope = BronzeEnvelope(
                            source=source,  # type: ignore[arg-type]
                            province_id=province.province_id,
                            province_name=province.province_name,
                            region=province.region,
                            target_date=day_str,
                            ingested_at_utc=datetime.now(UTC).isoformat(),
                            api_endpoint=endpoint,
                            payload=daily_payload,
                        )
                        if dry_run:
                            summary.dry_run_keys.append(key)
                            logger.info("[DRY-RUN] Validated %s", key)
                        else:
                            assert storage is not None
                            uri = storage.put_json(key, envelope.model_dump())
                            summary.uploaded_keys.append(uri)
                            logger.info("Uploaded %s", uri)
            except (
                requests.RequestException,
                ValidationError,
                BotoCoreError,
                ClientError,
                ValueError,
                OSError,
            ) as exc:
                msg = f"{province.province_id}/{source}: {exc}"
                logger.error("Failed ingesting %s", msg)
                summary.errors.append(msg)

    return summary


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Ingest Open-Meteo Weather & Air Quality data into MinIO Bronze layer."
    )
    parser.add_argument(
        "--start-date",
        type=date.fromisoformat,
        default=None,
        help="Start date (YYYY-MM-DD). Defaults to yesterday in Asia/Ho_Chi_Minh.",
    )
    parser.add_argument(
        "--end-date",
        type=date.fromisoformat,
        default=None,
        help="End date (YYYY-MM-DD). Defaults to --start-date.",
    )
    parser.add_argument(
        "--source",
        choices=["all", *VALID_SOURCES],
        default="all",
        help="Which source(s) to ingest (default: all).",
    )
    parser.add_argument(
        "--provinces",
        type=str,
        default=None,
        help="Optional comma-separated province IDs (e.g. HN,HCM,DN).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Fetch and validate responses without uploading to MinIO.",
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

    config = load_app_config()
    all_provinces = load_provinces()

    default_yesterday = get_vn_today(config.open_meteo.timezone) - timedelta(days=1)
    start_date: date = args.start_date or default_yesterday
    end_date: date = args.end_date or start_date

    if start_date > end_date:
        logger.error("Invalid date range: start_date (%s) > end_date (%s)", start_date, end_date)
        return 1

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

    sources = list(VALID_SOURCES) if args.source == "all" else [args.source]
    client = OpenMeteoClient(config.open_meteo, config.http)
    storage = None if args.dry_run else MinioStorage(config.minio)

    summary = ingest_bronze(
        start_date=start_date,
        end_date=end_date,
        sources=sources,
        provinces=selected_provinces,
        client=client,
        storage=storage,
        bronze_prefix=config.lakehouse.prefixes.get("bronze", "bronze"),
        dry_run=args.dry_run,
    )

    logger.info(
        "Ingestion complete: uploaded=%d dry_run=%d errors=%d",
        len(summary.uploaded_keys),
        len(summary.dry_run_keys),
        len(summary.errors),
    )
    return 0 if not summary.errors else 1


if __name__ == "__main__":
    raise SystemExit(main())
