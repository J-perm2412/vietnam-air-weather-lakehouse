"""Forecast Bronze JSON to Silver Apache Iceberg pipeline powered by PySpark."""

from __future__ import annotations

import argparse
import logging
from dataclasses import dataclass, field
from datetime import date

from pyspark.errors import PySparkException
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DataType,
    DoubleType,
    IntegerType,
    TimestampNTZType,
    TimestampType,
)

from ingestion.api_client import get_vn_today
from ingestion.config import load_app_config
from processing.spark_session import (
    DEFAULT_ICEBERG_CATALOG,
    DEFAULT_SILVER_NAMESPACE,
    build_hourly_metric_cols,
    create_spark_session,
    deduplicate_by_window,
    ensure_iceberg_table,
    get_hourly_field_names,
    get_iceberg_rest_uri,
    join_uri,
    merge_into_iceberg_table,
)

logger = logging.getLogger(__name__)

VALID_FORECAST_SOURCES = ("weather_forecast", "aqi_forecast")


@dataclass(frozen=True)
class ForecastSourceSpec:
    """Target Iceberg table and typed hourly forecast metrics for a Bronze source."""

    table_name: str
    metrics: tuple[tuple[str, DataType, str], ...]

    @property
    def metric_types(self) -> tuple[tuple[str, DataType], ...]:
        """Return `(column_name, Spark DataType)` pairs for DataFrame projection."""
        return tuple((name, dtype) for name, dtype, _ in self.metrics)

    @property
    def columns_ddl(self) -> tuple[tuple[str, str], ...]:
        """Return ordered `(column_name, Spark SQL type)` pairs matching the Silver schema."""
        base_cols = (
            ("province_id", "STRING"),
            ("province_name", "STRING"),
            ("region", "STRING"),
            ("latitude", "DOUBLE"),
            ("longitude", "DOUBLE"),
            ("issued_date", "DATE"),
            ("issued_at_utc", "TIMESTAMP"),
            ("forecast_at", "TIMESTAMP_NTZ"),
            ("forecast_at_utc", "TIMESTAMP"),
            ("forecast_date", "DATE"),
            ("forecast_hour", "INT"),
            ("lead_hours", "INT"),
        )
        metric_cols = tuple((name, sql_type) for name, _, sql_type in self.metrics)
        return (*base_cols, *metric_cols)


FORECAST_SOURCE_SPECS: dict[str, ForecastSourceSpec] = {
    "weather_forecast": ForecastSourceSpec(
        table_name="weather_forecast_hourly",
        metrics=(
            ("temperature_2m", DoubleType(), "DOUBLE"),
            ("relative_humidity_2m", DoubleType(), "DOUBLE"),
            ("precipitation_probability", DoubleType(), "DOUBLE"),
            ("precipitation", DoubleType(), "DOUBLE"),
            ("wind_speed_10m", DoubleType(), "DOUBLE"),
            ("weather_code", IntegerType(), "INT"),
            ("apparent_temperature", DoubleType(), "DOUBLE"),
            ("dew_point_2m", DoubleType(), "DOUBLE"),
            ("wind_direction_10m", DoubleType(), "DOUBLE"),
            ("surface_pressure", DoubleType(), "DOUBLE"),
            ("cloud_cover", DoubleType(), "DOUBLE"),
        ),
    ),
    "aqi_forecast": ForecastSourceSpec(
        table_name="aqi_forecast_hourly",
        metrics=(
            ("pm2_5", DoubleType(), "DOUBLE"),
            ("pm10", DoubleType(), "DOUBLE"),
            ("us_aqi", DoubleType(), "DOUBLE"),
            ("european_aqi", DoubleType(), "DOUBLE"),
            ("uv_index", DoubleType(), "DOUBLE"),
        ),
    ),
}


@dataclass
class SparkForecastTransformResult:
    """Statistics for a single `(source, issued_date)` Silver forecast Iceberg merge."""

    source: str
    issued_date: date
    table_name: str
    raw_rows: int
    silver_rows: int
    duplicates_removed: int


@dataclass
class SparkForecastProcessingSummary:
    """Aggregated summary across forecast sources processed."""

    results: list[SparkForecastTransformResult] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)


def build_forecast_bronze_glob(
    base_uri: str,
    bronze_prefix: str,
    source: str,
    issued_date: date,
) -> str:
    """Build Bronze JSON glob path `{base}/{bronze}/{source}/issue_date=YYYY-MM-DD/*.json`."""
    return join_uri(
        base_uri,
        bronze_prefix,
        source,
        f"issue_date={issued_date.isoformat()}",
        "*.json",
    )


def transform_forecast_to_silver(
    spark: SparkSession,
    source: str,
    issued_date: date,
    bronze_glob: str,
    tz_name: str = "Asia/Ho_Chi_Minh",
    catalog: str = DEFAULT_ICEBERG_CATALOG,
    namespace: str = DEFAULT_SILVER_NAMESPACE,
) -> SparkForecastTransformResult:
    """Flatten Bronze forecast JSON, deduplicate, and merge into Silver Iceberg."""
    if source not in FORECAST_SOURCE_SPECS:
        raise ValueError(f"Unsupported forecast source: {source}")
    spec = FORECAST_SOURCE_SPECS[source]

    raw_df = spark.read.option("multiLine", "true").json(bronze_glob)
    hourly_fields = get_hourly_field_names(raw_df)
    if "time" not in hourly_fields:
        raise ValueError(f"Missing payload.hourly.time in Bronze forecast JSON at {bronze_glob}")

    exploded_df = raw_df.select(
        "*",
        F.posexplode(F.col("payload.hourly.time")).alias("_pos", "_time_str"),
    )
    issued_date_expr = F.to_date(F.col("issued_date"))
    forecast_at_expr = F.col("_time_str").cast(TimestampNTZType())
    lead_hours_expr = (
        (
            forecast_at_expr.cast(TimestampType()).cast("long")
            - issued_date_expr.cast(TimestampType()).cast("long")
        )
        / F.lit(3600)
    ).cast(IntegerType())
    metric_cols = build_hourly_metric_cols(hourly_fields, spec.metric_types)

    typed_df = exploded_df.select(
        F.upper(F.trim(F.col("province_id").cast("string"))).alias("province_id"),
        F.trim(F.col("province_name").cast("string")).alias("province_name"),
        F.trim(F.col("region").cast("string")).alias("region"),
        F.col("payload.latitude").cast(DoubleType()).alias("latitude"),
        F.col("payload.longitude").cast(DoubleType()).alias("longitude"),
        issued_date_expr.alias("issued_date"),
        F.to_timestamp(F.col("issued_at_utc")).alias("issued_at_utc"),
        forecast_at_expr.alias("forecast_at"),
        F.to_utc_timestamp(forecast_at_expr, tz_name).alias("forecast_at_utc"),
        F.to_date(forecast_at_expr).alias("forecast_date"),
        F.hour(forecast_at_expr).cast(IntegerType()).alias("forecast_hour"),
        lead_hours_expr.alias("lead_hours"),
        *metric_cols,
    )

    filtered_df = typed_df.filter(
        F.col("province_id").isNotNull()
        & (F.col("province_id") != "")
        & F.col("forecast_at").isNotNull()
        & (F.col("issued_date") == F.lit(issued_date))
    ).cache()

    try:
        raw_rows = filtered_df.count()
        dedup_df = deduplicate_by_window(
            filtered_df,
            partition_cols=("province_id", "issued_date", "forecast_at"),
            order_col="issued_at_utc",
        ).cache()
        try:
            silver_rows = dedup_df.count()
            if silver_rows == 0:
                raise ValueError(f"No Silver forecast rows produced for {source} on {issued_date}")

            full_table = ensure_iceberg_table(
                spark=spark,
                catalog=catalog,
                namespace=namespace,
                table_name=spec.table_name,
                columns_ddl=spec.columns_ddl,
                partition_expr="days(issued_date)",
            )
            merge_into_iceberg_table(
                spark=spark,
                df=dedup_df,
                full_table=full_table,
                join_keys=("province_id", "issued_date", "forecast_at"),
                temp_view_name=f"_silver_fc_src_{source}_{issued_date:%Y%m%d}",
            )
        finally:
            dedup_df.unpersist()
    finally:
        filtered_df.unpersist()

    return SparkForecastTransformResult(
        source=source,
        issued_date=issued_date,
        table_name=full_table,
        raw_rows=raw_rows,
        silver_rows=silver_rows,
        duplicates_removed=raw_rows - silver_rows,
    )


def process_forecast_to_silver(
    issued_date: date,
    sources: list[str],
    spark: SparkSession,
    base_uri: str,
    bronze_prefix: str = "bronze",
    tz_name: str = "Asia/Ho_Chi_Minh",
    catalog: str = DEFAULT_ICEBERG_CATALOG,
    namespace: str = DEFAULT_SILVER_NAMESPACE,
) -> SparkForecastProcessingSummary:
    """Process forecast sources for `issued_date` from Bronze JSON to Silver Iceberg."""
    summary = SparkForecastProcessingSummary()
    for source in sources:
        bronze_glob = build_forecast_bronze_glob(base_uri, bronze_prefix, source, issued_date)
        try:
            result = transform_forecast_to_silver(
                spark=spark,
                source=source,
                issued_date=issued_date,
                bronze_glob=bronze_glob,
                tz_name=tz_name,
                catalog=catalog,
                namespace=namespace,
            )
            summary.results.append(result)
            logger.info(
                "Merged %s %s -> %s (raw=%d, silver=%d, deduped=%d)",
                source,
                issued_date.isoformat(),
                result.table_name,
                result.raw_rows,
                result.silver_rows,
                result.duplicates_removed,
            )
        except (PySparkException, ValueError, OSError) as exc:
            msg = f"{source}/{issued_date.isoformat()}: {exc}"
            logger.error("Failed processing forecast %s", msg)
            summary.errors.append(msg)
    return summary


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Transform Bronze Open-Meteo forecast JSON to Silver Apache Iceberg using PySpark."
        )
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
    """CLI entrypoint returning 0 on full success and 1 on validation or Spark errors."""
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
    base_uri = f"s3a://{config.minio.bucket}"
    bronze_prefix = config.lakehouse.prefixes.get("bronze", "bronze")

    spark = create_spark_session(
        app_name="vietnam-air-weather-forecast-to-silver",
        iceberg_rest_uri=get_iceberg_rest_uri(),
        minio_config=config.minio,
    )
    try:
        summary = process_forecast_to_silver(
            issued_date=issued_date,
            sources=sources,
            spark=spark,
            base_uri=base_uri,
            bronze_prefix=bronze_prefix,
            tz_name=config.open_meteo.timezone,
        )
    finally:
        spark.stop()

    logger.info(
        "Spark forecast Silver processing complete: tables=%d errors=%d",
        len(summary.results),
        len(summary.errors),
    )
    return 0 if not summary.errors else 1


if __name__ == "__main__":
    raise SystemExit(main())
