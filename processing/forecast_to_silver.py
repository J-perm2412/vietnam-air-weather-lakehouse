"""Forecast Bronze JSON to Silver Parquet transformation pipeline powered by DuckDB."""

from __future__ import annotations

import argparse
import logging
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

import duckdb

from ingestion.api_client import get_vn_today
from ingestion.config import load_app_config
from processing.duckdb_client import create_duckdb_connection

logger = logging.getLogger(__name__)

VALID_FORECAST_SOURCES = ("weather_forecast", "aqi_forecast")
SILVER_FORECAST_TABLE_MAP = {
    "weather_forecast": "weather_forecast_hourly",
    "aqi_forecast": "aqi_forecast_hourly",
}


@dataclass
class ForecastTransformResult:
    """Statistics for a single `(source, issued_date)` Silver forecast write."""

    source: str
    issued_date: date
    output_uri: str
    raw_rows: int
    silver_rows: int
    duplicates_removed: int


@dataclass
class ForecastProcessingSummary:
    """Aggregated summary across forecast sources processed."""

    results: list[ForecastTransformResult] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)


def _join_uri(base_uri: str, *parts: str) -> str:
    clean_base = base_uri.rstrip("/")
    clean_parts = [p.strip("/") for p in parts if p.strip("/")]
    return "/".join([clean_base, *clean_parts])


def _escape_sql_literal(value: str) -> str:
    return value.replace("'", "''")


def build_forecast_bronze_glob(
    base_uri: str,
    bronze_prefix: str,
    source: str,
    issued_date: date,
) -> str:
    """Build Bronze JSON glob path `{base}/{bronze}/{source}/issue_date=YYYY-MM-DD/*.json`."""
    return _join_uri(
        base_uri,
        bronze_prefix,
        source,
        f"issue_date={issued_date.isoformat()}",
        "*.json",
    )


def build_forecast_silver_output_uri(
    base_uri: str,
    silver_prefix: str,
    source: str,
    issued_date: date,
) -> str:
    """Build Silver Parquet URI `{base}/{silver}/{table}/issue_date=YYYY-MM-DD/data.parquet`."""
    if source not in SILVER_FORECAST_TABLE_MAP:
        raise ValueError(f"Unsupported forecast source: {source}")
    table_name = SILVER_FORECAST_TABLE_MAP[source]
    return _join_uri(
        base_uri,
        silver_prefix,
        table_name,
        f"issue_date={issued_date.isoformat()}",
        "data.parquet",
    )


def build_weather_forecast_silver_sql(
    bronze_glob: str,
    issued_date: date,
    tz_name: str,
) -> str:
    """Build SQL query flattening and typing Bronze 7-day weather forecast JSON."""
    escaped_glob = _escape_sql_literal(bronze_glob)
    escaped_tz = _escape_sql_literal(tz_name)
    hourly_struct = (
        "STRUCT("
        "time VARCHAR[], "
        "temperature_2m DOUBLE[], "
        "relative_humidity_2m DOUBLE[], "
        "precipitation_probability DOUBLE[], "
        "precipitation DOUBLE[], "
        "wind_speed_10m DOUBLE[], "
        "weather_code INTEGER[], "
        "apparent_temperature DOUBLE[], "
        "dew_point_2m DOUBLE[], "
        "wind_direction_10m DOUBLE[], "
        "surface_pressure DOUBLE[], "
        "cloud_cover DOUBLE[]"
        ")"
    )
    payload_struct = f"STRUCT(latitude DOUBLE, longitude DOUBLE, hourly {hourly_struct})"
    return f"""
    WITH raw_files AS (
        SELECT
            UPPER(TRIM(CAST(province_id AS VARCHAR))) AS province_id,
            TRIM(CAST(province_name AS VARCHAR)) AS province_name,
            TRIM(CAST(region AS VARCHAR)) AS region,
            CAST(payload.latitude AS DOUBLE) AS latitude,
            CAST(payload.longitude AS DOUBLE) AS longitude,
            CAST(issued_date AS DATE) AS issued_date,
            CAST(issued_at_utc AS TIMESTAMPTZ) AS issued_at_utc,
            payload.hourly AS hourly
        FROM read_json(
            '{escaped_glob}',
            format='auto',
            columns={{
                'province_id': 'VARCHAR',
                'province_name': 'VARCHAR',
                'region': 'VARCHAR',
                'issued_date': 'VARCHAR',
                'issued_at_utc': 'VARCHAR',
                'payload': '{payload_struct}'
            }}
        )
    ),
    indexed AS (
        SELECT
            province_id,
            province_name,
            region,
            latitude,
            longitude,
            issued_date,
            issued_at_utc,
            hourly,
            UNNEST(range(1, len(hourly.time) + 1)) AS idx
        FROM raw_files
    ),
    typed AS (
        SELECT
            province_id,
            province_name,
            region,
            latitude,
            longitude,
            issued_date,
            issued_at_utc,
            CAST(hourly.time[idx] AS TIMESTAMP) AS forecast_at,
            timezone('{escaped_tz}', CAST(hourly.time[idx] AS TIMESTAMP)) AS forecast_at_utc,
            CAST(CAST(hourly.time[idx] AS TIMESTAMP) AS DATE) AS forecast_date,
            CAST(
                EXTRACT(HOUR FROM CAST(hourly.time[idx] AS TIMESTAMP)) AS INTEGER
            ) AS forecast_hour,
            CAST(
                DATE_DIFF(
                    'hour',
                    CAST(issued_date AS TIMESTAMP),
                    CAST(hourly.time[idx] AS TIMESTAMP)
                ) AS INTEGER
            ) AS lead_hours,
            CAST(hourly.temperature_2m[idx] AS DOUBLE) AS temperature_2m,
            CAST(hourly.relative_humidity_2m[idx] AS DOUBLE) AS relative_humidity_2m,
            CAST(hourly.precipitation_probability[idx] AS DOUBLE) AS precipitation_probability,
            CAST(hourly.precipitation[idx] AS DOUBLE) AS precipitation,
            CAST(hourly.wind_speed_10m[idx] AS DOUBLE) AS wind_speed_10m,
            CAST(hourly.weather_code[idx] AS INTEGER) AS weather_code,
            CAST(hourly.apparent_temperature[idx] AS DOUBLE) AS apparent_temperature,
            CAST(hourly.dew_point_2m[idx] AS DOUBLE) AS dew_point_2m,
            CAST(hourly.wind_direction_10m[idx] AS DOUBLE) AS wind_direction_10m,
            CAST(hourly.surface_pressure[idx] AS DOUBLE) AS surface_pressure,
            CAST(hourly.cloud_cover[idx] AS DOUBLE) AS cloud_cover
        FROM indexed
    )
    SELECT *
    FROM typed
    WHERE province_id IS NOT NULL
      AND forecast_at IS NOT NULL
      AND issued_date = DATE '{issued_date.isoformat()}'
    """


def build_aqi_forecast_silver_sql(
    bronze_glob: str,
    issued_date: date,
    tz_name: str,
) -> str:
    """Build SQL query flattening and typing Bronze 5-day AQI forecast JSON."""
    escaped_glob = _escape_sql_literal(bronze_glob)
    escaped_tz = _escape_sql_literal(tz_name)
    hourly_struct = (
        "STRUCT("
        "time VARCHAR[], "
        "pm2_5 DOUBLE[], "
        "pm10 DOUBLE[], "
        "us_aqi DOUBLE[], "
        "european_aqi DOUBLE[], "
        "uv_index DOUBLE[]"
        ")"
    )
    payload_struct = f"STRUCT(latitude DOUBLE, longitude DOUBLE, hourly {hourly_struct})"
    return f"""
    WITH raw_files AS (
        SELECT
            UPPER(TRIM(CAST(province_id AS VARCHAR))) AS province_id,
            TRIM(CAST(province_name AS VARCHAR)) AS province_name,
            TRIM(CAST(region AS VARCHAR)) AS region,
            CAST(payload.latitude AS DOUBLE) AS latitude,
            CAST(payload.longitude AS DOUBLE) AS longitude,
            CAST(issued_date AS DATE) AS issued_date,
            CAST(issued_at_utc AS TIMESTAMPTZ) AS issued_at_utc,
            payload.hourly AS hourly
        FROM read_json(
            '{escaped_glob}',
            format='auto',
            columns={{
                'province_id': 'VARCHAR',
                'province_name': 'VARCHAR',
                'region': 'VARCHAR',
                'issued_date': 'VARCHAR',
                'issued_at_utc': 'VARCHAR',
                'payload': '{payload_struct}'
            }}
        )
    ),
    indexed AS (
        SELECT
            province_id,
            province_name,
            region,
            latitude,
            longitude,
            issued_date,
            issued_at_utc,
            hourly,
            UNNEST(range(1, len(hourly.time) + 1)) AS idx
        FROM raw_files
    ),
    typed AS (
        SELECT
            province_id,
            province_name,
            region,
            latitude,
            longitude,
            issued_date,
            issued_at_utc,
            CAST(hourly.time[idx] AS TIMESTAMP) AS forecast_at,
            timezone('{escaped_tz}', CAST(hourly.time[idx] AS TIMESTAMP)) AS forecast_at_utc,
            CAST(CAST(hourly.time[idx] AS TIMESTAMP) AS DATE) AS forecast_date,
            CAST(
                EXTRACT(HOUR FROM CAST(hourly.time[idx] AS TIMESTAMP)) AS INTEGER
            ) AS forecast_hour,
            CAST(
                DATE_DIFF(
                    'hour',
                    CAST(issued_date AS TIMESTAMP),
                    CAST(hourly.time[idx] AS TIMESTAMP)
                ) AS INTEGER
            ) AS lead_hours,
            CAST(hourly.pm2_5[idx] AS DOUBLE) AS pm2_5,
            CAST(hourly.pm10[idx] AS DOUBLE) AS pm10,
            CAST(hourly.us_aqi[idx] AS DOUBLE) AS us_aqi,
            CAST(hourly.european_aqi[idx] AS DOUBLE) AS european_aqi,
            CAST(hourly.uv_index[idx] AS DOUBLE) AS uv_index
        FROM indexed
    )
    SELECT *
    FROM typed
    WHERE province_id IS NOT NULL
      AND forecast_at IS NOT NULL
      AND issued_date = DATE '{issued_date.isoformat()}'
    """


def transform_forecast_to_silver(
    con: duckdb.DuckDBPyConnection,
    source: str,
    issued_date: date,
    bronze_glob: str,
    output_uri: str,
    tz_name: str = "Asia/Ho_Chi_Minh",
) -> ForecastTransformResult:
    """Flatten, deduplicate by `(province_id, issued_date, forecast_at)`, and write Parquet."""
    if source == "weather_forecast":
        flat_sql = build_weather_forecast_silver_sql(bronze_glob, issued_date, tz_name)
    elif source == "aqi_forecast":
        flat_sql = build_aqi_forecast_silver_sql(bronze_glob, issued_date, tz_name)
    else:
        raise ValueError(f"Unsupported forecast source: {source}")

    con.execute(f"CREATE OR REPLACE TEMP TABLE _fc_bronze_flat AS {flat_sql}")
    raw_row = con.execute("SELECT COUNT(*) FROM _fc_bronze_flat").fetchone()
    raw_rows = int(raw_row[0]) if raw_row is not None else 0

    con.execute(
        """
        CREATE OR REPLACE TEMP TABLE _fc_silver_dedup AS
        SELECT *
        FROM _fc_bronze_flat
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY province_id, issued_date, forecast_at
            ORDER BY issued_at_utc DESC
        ) = 1
        ORDER BY province_id, forecast_at
        """
    )
    silver_row = con.execute("SELECT COUNT(*) FROM _fc_silver_dedup").fetchone()
    silver_rows = int(silver_row[0]) if silver_row is not None else 0

    if silver_rows == 0:
        raise ValueError(f"No Silver forecast rows produced for {source} on {issued_date}")

    if not output_uri.startswith("s3://"):
        Path(output_uri).parent.mkdir(parents=True, exist_ok=True)

    escaped_out = _escape_sql_literal(output_uri)
    con.execute(
        f"COPY (SELECT * FROM _fc_silver_dedup) TO '{escaped_out}' "
        "(FORMAT PARQUET, COMPRESSION ZSTD)"
    )

    return ForecastTransformResult(
        source=source,
        issued_date=issued_date,
        output_uri=output_uri,
        raw_rows=raw_rows,
        silver_rows=silver_rows,
        duplicates_removed=raw_rows - silver_rows,
    )


def process_forecast_to_silver(
    issued_date: date,
    sources: list[str],
    con: duckdb.DuckDBPyConnection,
    base_uri: str,
    bronze_prefix: str = "bronze",
    silver_prefix: str = "silver",
    tz_name: str = "Asia/Ho_Chi_Minh",
) -> ForecastProcessingSummary:
    """Process forecast sources for `issued_date` from Bronze JSON to Silver Parquet."""
    summary = ForecastProcessingSummary()
    for source in sources:
        bronze_glob = build_forecast_bronze_glob(base_uri, bronze_prefix, source, issued_date)
        output_uri = build_forecast_silver_output_uri(base_uri, silver_prefix, source, issued_date)
        try:
            result = transform_forecast_to_silver(
                con=con,
                source=source,
                issued_date=issued_date,
                bronze_glob=bronze_glob,
                output_uri=output_uri,
                tz_name=tz_name,
            )
            summary.results.append(result)
            logger.info(
                "Processed %s %s -> %s (raw=%d, silver=%d, deduped=%d)",
                source,
                issued_date.isoformat(),
                result.output_uri,
                result.raw_rows,
                result.silver_rows,
                result.duplicates_removed,
            )
        except (duckdb.Error, ValueError, OSError) as exc:
            msg = f"{source}/{issued_date.isoformat()}: {exc}"
            logger.error("Failed processing forecast %s", msg)
            summary.errors.append(msg)
    return summary


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Transform Bronze Open-Meteo forecast JSON to Silver Parquet using DuckDB."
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
        help="Which forecast source(s) to process (default: all).",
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
    issued_date: date = args.issue_date or get_vn_today(config.open_meteo.timezone)
    sources = list(VALID_FORECAST_SOURCES) if args.source == "all" else [args.source]
    base_uri = f"s3://{config.minio.bucket}"

    con = create_duckdb_connection(
        minio_config=config.minio,
        timezone_name=config.open_meteo.timezone,
    )
    try:
        summary = process_forecast_to_silver(
            issued_date=issued_date,
            sources=sources,
            con=con,
            base_uri=base_uri,
            bronze_prefix=config.lakehouse.prefixes.get("bronze", "bronze"),
            silver_prefix=config.lakehouse.prefixes.get("silver", "silver"),
            tz_name=config.open_meteo.timezone,
        )
    finally:
        con.close()

    logger.info(
        "Forecast Silver processing complete: tables=%d errors=%d",
        len(summary.results),
        len(summary.errors),
    )
    return 0 if not summary.errors else 1


if __name__ == "__main__":
    raise SystemExit(main())
