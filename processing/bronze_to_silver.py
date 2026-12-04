"""Bronze JSON to Silver Parquet transformation pipeline powered by DuckDB."""

from __future__ import annotations

import argparse
import logging
from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path

import duckdb

from ingestion.api_client import get_vn_today
from ingestion.config import load_app_config
from processing.duckdb_client import create_duckdb_connection

logger = logging.getLogger(__name__)

VALID_SOURCES = ("weather", "air_quality")
SILVER_TABLE_MAP = {
    "weather": "weather_hourly",
    "air_quality": "aqi_hourly",
}


@dataclass
class TransformResult:
    """Statistics for a single `(source, target_date)` Silver write."""

    source: str
    target_date: date
    output_uri: str
    raw_rows: int
    silver_rows: int
    duplicates_removed: int


@dataclass
class ProcessingSummary:
    """Aggregated summary across all `(source, target_date)` pairs processed."""

    results: list[TransformResult] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)


def _join_uri(base_uri: str, *parts: str) -> str:
    clean_base = base_uri.rstrip("/")
    clean_parts = [p.strip("/") for p in parts if p.strip("/")]
    return "/".join([clean_base, *clean_parts])


def _escape_sql_literal(value: str) -> str:
    return value.replace("'", "''")


def build_bronze_glob(base_uri: str, bronze_prefix: str, source: str, target_date: date) -> str:
    """Build Hive-partitioned Bronze JSON glob path for a given source and date."""
    return _join_uri(
        base_uri,
        bronze_prefix,
        source,
        f"year={target_date.year:04d}",
        f"month={target_date.month:02d}",
        f"day={target_date.day:02d}",
        "*.json",
    )


def build_silver_output_uri(
    base_uri: str, silver_prefix: str, source: str, target_date: date
) -> str:
    """Build Hive-partitioned Silver Parquet output URI for a given source and date."""
    if source not in SILVER_TABLE_MAP:
        raise ValueError(f"Unsupported source: {source}")
    table_name = SILVER_TABLE_MAP[source]
    return _join_uri(
        base_uri,
        silver_prefix,
        table_name,
        f"observed_date={target_date.isoformat()}",
        "data.parquet",
    )


def build_weather_silver_sql(bronze_glob: str, target_date: date, tz_name: str) -> str:
    """Build SQL query flattening and typing Bronze weather JSON for `target_date`."""
    escaped_glob = _escape_sql_literal(bronze_glob)
    escaped_tz = _escape_sql_literal(tz_name)
    return f"""
    WITH unnested AS (
        SELECT
            UPPER(TRIM(CAST(province_id AS VARCHAR))) AS province_id,
            TRIM(CAST(province_name AS VARCHAR)) AS province_name,
            TRIM(CAST(region AS VARCHAR)) AS region,
            CAST(payload.latitude AS DOUBLE) AS latitude,
            CAST(payload.longitude AS DOUBLE) AS longitude,
            UNNEST(payload.hourly.time) AS observed_at_str,
            UNNEST(payload.hourly.temperature_2m) AS temperature_2m,
            UNNEST(payload.hourly.relative_humidity_2m) AS relative_humidity_2m,
            UNNEST(payload.hourly.precipitation) AS precipitation,
            UNNEST(payload.hourly.wind_speed_10m) AS wind_speed_10m,
            UNNEST(payload.hourly.weather_code) AS weather_code,
            CAST(ingested_at_utc AS TIMESTAMPTZ) AS ingested_at_utc
        FROM read_json_auto('{escaped_glob}', union_by_name=true)
    ),
    typed AS (
        SELECT
            province_id,
            province_name,
            region,
            latitude,
            longitude,
            CAST(observed_at_str AS TIMESTAMP) AS observed_at,
            timezone('{escaped_tz}', CAST(observed_at_str AS TIMESTAMP)) AS observed_at_utc,
            CAST(CAST(observed_at_str AS TIMESTAMP) AS DATE) AS observed_date,
            CAST(
                EXTRACT(HOUR FROM CAST(observed_at_str AS TIMESTAMP)) AS INTEGER
            ) AS observed_hour,
            CAST(temperature_2m AS DOUBLE) AS temperature_2m,
            CAST(relative_humidity_2m AS DOUBLE) AS relative_humidity_2m,
            CAST(precipitation AS DOUBLE) AS precipitation,
            CAST(wind_speed_10m AS DOUBLE) AS wind_speed_10m,
            CAST(weather_code AS INTEGER) AS weather_code,
            ingested_at_utc
        FROM unnested
    )
    SELECT *
    FROM typed
    WHERE province_id IS NOT NULL
      AND observed_at IS NOT NULL
      AND observed_date = DATE '{target_date.isoformat()}'
    """


def build_aqi_silver_sql(bronze_glob: str, target_date: date, tz_name: str) -> str:
    """Build SQL query flattening and typing Bronze air-quality JSON for `target_date`."""
    escaped_glob = _escape_sql_literal(bronze_glob)
    escaped_tz = _escape_sql_literal(tz_name)
    return f"""
    WITH unnested AS (
        SELECT
            UPPER(TRIM(CAST(province_id AS VARCHAR))) AS province_id,
            TRIM(CAST(province_name AS VARCHAR)) AS province_name,
            TRIM(CAST(region AS VARCHAR)) AS region,
            CAST(payload.latitude AS DOUBLE) AS latitude,
            CAST(payload.longitude AS DOUBLE) AS longitude,
            UNNEST(payload.hourly.time) AS observed_at_str,
            UNNEST(payload.hourly.pm2_5) AS pm2_5,
            UNNEST(payload.hourly.pm10) AS pm10,
            UNNEST(payload.hourly.carbon_monoxide) AS carbon_monoxide,
            UNNEST(payload.hourly.nitrogen_dioxide) AS nitrogen_dioxide,
            UNNEST(payload.hourly.sulphur_dioxide) AS sulphur_dioxide,
            UNNEST(payload.hourly.ozone) AS ozone,
            UNNEST(payload.hourly.us_aqi) AS us_aqi,
            UNNEST(payload.hourly.european_aqi) AS european_aqi,
            CAST(ingested_at_utc AS TIMESTAMPTZ) AS ingested_at_utc
        FROM read_json_auto('{escaped_glob}', union_by_name=true)
    ),
    typed AS (
        SELECT
            province_id,
            province_name,
            region,
            latitude,
            longitude,
            CAST(observed_at_str AS TIMESTAMP) AS observed_at,
            timezone('{escaped_tz}', CAST(observed_at_str AS TIMESTAMP)) AS observed_at_utc,
            CAST(CAST(observed_at_str AS TIMESTAMP) AS DATE) AS observed_date,
            CAST(
                EXTRACT(HOUR FROM CAST(observed_at_str AS TIMESTAMP)) AS INTEGER
            ) AS observed_hour,
            CAST(pm2_5 AS DOUBLE) AS pm2_5,
            CAST(pm10 AS DOUBLE) AS pm10,
            CAST(carbon_monoxide AS DOUBLE) AS carbon_monoxide,
            CAST(nitrogen_dioxide AS DOUBLE) AS nitrogen_dioxide,
            CAST(sulphur_dioxide AS DOUBLE) AS sulphur_dioxide,
            CAST(ozone AS DOUBLE) AS ozone,
            CAST(us_aqi AS DOUBLE) AS us_aqi,
            CAST(european_aqi AS DOUBLE) AS european_aqi,
            ingested_at_utc
        FROM unnested
    )
    SELECT *
    FROM typed
    WHERE province_id IS NOT NULL
      AND observed_at IS NOT NULL
      AND observed_date = DATE '{target_date.isoformat()}'
    """


def transform_day_to_silver(
    con: duckdb.DuckDBPyConnection,
    source: str,
    target_date: date,
    bronze_glob: str,
    output_uri: str,
    tz_name: str = "Asia/Ho_Chi_Minh",
) -> TransformResult:
    """Flatten, deduplicate by `(province_id, observed_at)`, and write ZSTD Parquet."""
    if source == "weather":
        flat_sql = build_weather_silver_sql(bronze_glob, target_date, tz_name)
    elif source == "air_quality":
        flat_sql = build_aqi_silver_sql(bronze_glob, target_date, tz_name)
    else:
        raise ValueError(f"Unsupported source: {source}")

    con.execute(f"CREATE OR REPLACE TEMP VIEW _bronze_flat AS {flat_sql}")
    raw_row = con.execute("SELECT COUNT(*) FROM _bronze_flat").fetchone()
    raw_rows = int(raw_row[0]) if raw_row is not None else 0

    con.execute(
        """
        CREATE OR REPLACE TEMP VIEW _silver_dedup AS
        SELECT *
        FROM _bronze_flat
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY province_id, observed_at
            ORDER BY ingested_at_utc DESC
        ) = 1
        ORDER BY province_id, observed_at
        """
    )
    silver_row = con.execute("SELECT COUNT(*) FROM _silver_dedup").fetchone()
    silver_rows = int(silver_row[0]) if silver_row is not None else 0

    if silver_rows == 0:
        raise ValueError(f"No Silver rows produced for {source} on {target_date}")

    if not output_uri.startswith("s3://"):
        Path(output_uri).parent.mkdir(parents=True, exist_ok=True)

    escaped_out = _escape_sql_literal(output_uri)
    con.execute(
        f"COPY (SELECT * FROM _silver_dedup) TO '{escaped_out}' (FORMAT PARQUET, COMPRESSION ZSTD)"
    )

    return TransformResult(
        source=source,
        target_date=target_date,
        output_uri=output_uri,
        raw_rows=raw_rows,
        silver_rows=silver_rows,
        duplicates_removed=raw_rows - silver_rows,
    )


def process_bronze_to_silver(
    start_date: date,
    end_date: date,
    sources: list[str],
    con: duckdb.DuckDBPyConnection,
    base_uri: str,
    bronze_prefix: str = "bronze",
    silver_prefix: str = "silver",
    tz_name: str = "Asia/Ho_Chi_Minh",
) -> ProcessingSummary:
    """Process a date range and source list from Bronze JSON to Silver Parquet."""
    if start_date > end_date:
        raise ValueError(f"start_date ({start_date}) must be <= end_date ({end_date})")

    summary = ProcessingSummary()
    current = start_date
    while current <= end_date:
        for source in sources:
            bronze_glob = build_bronze_glob(base_uri, bronze_prefix, source, current)
            output_uri = build_silver_output_uri(base_uri, silver_prefix, source, current)
            try:
                result = transform_day_to_silver(
                    con=con,
                    source=source,
                    target_date=current,
                    bronze_glob=bronze_glob,
                    output_uri=output_uri,
                    tz_name=tz_name,
                )
                summary.results.append(result)
                logger.info(
                    "Processed %s %s -> %s (raw=%d, silver=%d, deduped=%d)",
                    source,
                    current.isoformat(),
                    result.output_uri,
                    result.raw_rows,
                    result.silver_rows,
                    result.duplicates_removed,
                )
            except (duckdb.Error, ValueError, OSError) as exc:
                msg = f"{source}/{current.isoformat()}: {exc}"
                logger.error("Failed processing %s", msg)
                summary.errors.append(msg)
        current += timedelta(days=1)

    return summary


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Transform Bronze Open-Meteo JSON to Silver Parquet using DuckDB."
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
        help="Which source(s) to process (default: all).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint returning 0 on full success and 1 on validation or DuckDB errors."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    try:
        args = _parse_args(argv)
    except SystemExit as exc:
        return int(exc.code) if isinstance(exc.code, int) else 1

    config = load_app_config()
    default_yesterday = get_vn_today(config.open_meteo.timezone) - timedelta(days=1)
    start_date: date = args.start_date or default_yesterday
    end_date: date = args.end_date or start_date

    if start_date > end_date:
        logger.error("Invalid date range: start_date (%s) > end_date (%s)", start_date, end_date)
        return 1

    sources = list(VALID_SOURCES) if args.source == "all" else [args.source]
    base_uri = f"s3://{config.minio.bucket}"
    bronze_prefix = config.lakehouse.prefixes.get("bronze", "bronze")
    silver_prefix = config.lakehouse.prefixes.get("silver", "silver")

    con = create_duckdb_connection(
        minio_config=config.minio,
        timezone_name=config.open_meteo.timezone,
    )
    try:
        summary = process_bronze_to_silver(
            start_date=start_date,
            end_date=end_date,
            sources=sources,
            con=con,
            base_uri=base_uri,
            bronze_prefix=bronze_prefix,
            silver_prefix=silver_prefix,
            tz_name=config.open_meteo.timezone,
        )
    finally:
        con.close()

    logger.info(
        "Silver processing complete: tables=%d errors=%d",
        len(summary.results),
        len(summary.errors),
    )
    return 0 if not summary.errors else 1


if __name__ == "__main__":
    raise SystemExit(main())
