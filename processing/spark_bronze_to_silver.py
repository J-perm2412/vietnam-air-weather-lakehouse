"""Bronze JSON to Silver Apache Iceberg transformation pipeline powered by PySpark."""

from __future__ import annotations

import argparse
import logging
from dataclasses import dataclass, field
from datetime import date, timedelta

from pyspark.errors import PySparkException
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DataType, DoubleType, IntegerType, TimestampNTZType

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

VALID_SOURCES = ("weather", "air_quality")


@dataclass(frozen=True)
class SourceSpec:
    """Target Iceberg table and typed hourly metric definitions for a Bronze source."""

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
            ("observed_at", "TIMESTAMP_NTZ"),
            ("observed_at_utc", "TIMESTAMP"),
            ("observed_date", "DATE"),
            ("observed_hour", "INT"),
        )
        metric_cols = tuple((name, sql_type) for name, _, sql_type in self.metrics)
        return (*base_cols, *metric_cols, ("ingested_at_utc", "TIMESTAMP"))


SOURCE_SPECS: dict[str, SourceSpec] = {
    "weather": SourceSpec(
        table_name="weather_hourly",
        metrics=(
            ("temperature_2m", DoubleType(), "DOUBLE"),
            ("relative_humidity_2m", DoubleType(), "DOUBLE"),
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
    "air_quality": SourceSpec(
        table_name="aqi_hourly",
        metrics=(
            ("pm2_5", DoubleType(), "DOUBLE"),
            ("pm10", DoubleType(), "DOUBLE"),
            ("carbon_monoxide", DoubleType(), "DOUBLE"),
            ("nitrogen_dioxide", DoubleType(), "DOUBLE"),
            ("sulphur_dioxide", DoubleType(), "DOUBLE"),
            ("ozone", DoubleType(), "DOUBLE"),
            ("us_aqi", DoubleType(), "DOUBLE"),
            ("european_aqi", DoubleType(), "DOUBLE"),
            ("uv_index", DoubleType(), "DOUBLE"),
            ("dust", DoubleType(), "DOUBLE"),
        ),
    ),
}


@dataclass
class SparkTransformResult:
    """Statistics for a single `(source, target_date)` Silver Iceberg merge."""

    source: str
    target_date: date
    table_name: str
    raw_rows: int
    silver_rows: int
    duplicates_removed: int


@dataclass
class SparkProcessingSummary:
    """Aggregated summary across all `(source, target_date)` pairs processed."""

    results: list[SparkTransformResult] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)


def build_bronze_glob(base_uri: str, bronze_prefix: str, source: str, target_date: date) -> str:
    """Build Hive-partitioned Bronze JSON glob path for a given source and date."""
    return join_uri(
        base_uri,
        bronze_prefix,
        source,
        f"year={target_date.year:04d}",
        f"month={target_date.month:02d}",
        f"day={target_date.day:02d}",
        "*.json",
    )


def transform_day_to_silver(
    spark: SparkSession,
    source: str,
    target_date: date,
    bronze_glob: str,
    tz_name: str = "Asia/Ho_Chi_Minh",
    catalog: str = DEFAULT_ICEBERG_CATALOG,
    namespace: str = DEFAULT_SILVER_NAMESPACE,
) -> SparkTransformResult:
    """Flatten Bronze JSON, deduplicate on `(province_id, observed_at)`, and merge to Iceberg."""
    if source not in SOURCE_SPECS:
        raise ValueError(f"Unsupported source: {source}")
    spec = SOURCE_SPECS[source]

    raw_df = spark.read.option("multiLine", "true").json(bronze_glob)
    hourly_fields = get_hourly_field_names(raw_df)
    if "time" not in hourly_fields:
        raise ValueError(f"Missing payload.hourly.time in Bronze JSON at {bronze_glob}")

    exploded_df = raw_df.select(
        "*",
        F.posexplode(F.col("payload.hourly.time")).alias("_pos", "_time_str"),
    )
    observed_at_expr = F.col("_time_str").cast(TimestampNTZType())
    metric_cols = build_hourly_metric_cols(hourly_fields, spec.metric_types)

    typed_df = exploded_df.select(
        F.upper(F.trim(F.col("province_id").cast("string"))).alias("province_id"),
        F.trim(F.col("province_name").cast("string")).alias("province_name"),
        F.trim(F.col("region").cast("string")).alias("region"),
        F.col("payload.latitude").cast(DoubleType()).alias("latitude"),
        F.col("payload.longitude").cast(DoubleType()).alias("longitude"),
        observed_at_expr.alias("observed_at"),
        F.to_utc_timestamp(observed_at_expr, tz_name).alias("observed_at_utc"),
        F.to_date(observed_at_expr).alias("observed_date"),
        F.hour(observed_at_expr).cast(IntegerType()).alias("observed_hour"),
        *metric_cols,
        F.to_timestamp(F.col("ingested_at_utc")).alias("ingested_at_utc"),
    )

    filtered_df = typed_df.filter(
        F.col("province_id").isNotNull()
        & (F.col("province_id") != "")
        & F.col("observed_at").isNotNull()
        & (F.col("observed_date") == F.lit(target_date))
    ).cache()

    try:
        raw_rows = filtered_df.count()
        dedup_df = deduplicate_by_window(
            filtered_df,
            partition_cols=("province_id", "observed_at"),
            order_col="ingested_at_utc",
        ).cache()
        try:
            silver_rows = dedup_df.count()
            if silver_rows == 0:
                raise ValueError(f"No Silver rows produced for {source} on {target_date}")

            full_table = ensure_iceberg_table(
                spark=spark,
                catalog=catalog,
                namespace=namespace,
                table_name=spec.table_name,
                columns_ddl=spec.columns_ddl,
                partition_expr="days(observed_date)",
            )
            merge_into_iceberg_table(
                spark=spark,
                df=dedup_df,
                full_table=full_table,
                join_keys=("province_id", "observed_at"),
                temp_view_name=f"_silver_src_{source}_{target_date:%Y%m%d}",
            )
        finally:
            dedup_df.unpersist()
    finally:
        filtered_df.unpersist()

    return SparkTransformResult(
        source=source,
        target_date=target_date,
        table_name=full_table,
        raw_rows=raw_rows,
        silver_rows=silver_rows,
        duplicates_removed=raw_rows - silver_rows,
    )


def process_bronze_to_silver(
    start_date: date,
    end_date: date,
    sources: list[str],
    spark: SparkSession,
    base_uri: str,
    bronze_prefix: str = "bronze",
    tz_name: str = "Asia/Ho_Chi_Minh",
    catalog: str = DEFAULT_ICEBERG_CATALOG,
    namespace: str = DEFAULT_SILVER_NAMESPACE,
) -> SparkProcessingSummary:
    """Process a date range and source list from Bronze JSON to Silver Iceberg tables."""
    if start_date > end_date:
        raise ValueError(f"start_date ({start_date}) must be <= end_date ({end_date})")

    summary = SparkProcessingSummary()
    current = start_date
    while current <= end_date:
        for source in sources:
            bronze_glob = build_bronze_glob(base_uri, bronze_prefix, source, current)
            try:
                result = transform_day_to_silver(
                    spark=spark,
                    source=source,
                    target_date=current,
                    bronze_glob=bronze_glob,
                    tz_name=tz_name,
                    catalog=catalog,
                    namespace=namespace,
                )
                summary.results.append(result)
                logger.info(
                    "Merged %s %s -> %s (raw=%d, silver=%d, deduped=%d)",
                    source,
                    current.isoformat(),
                    result.table_name,
                    result.raw_rows,
                    result.silver_rows,
                    result.duplicates_removed,
                )
            except (PySparkException, ValueError, OSError) as exc:
                msg = f"{source}/{current.isoformat()}: {exc}"
                logger.error("Failed processing %s", msg)
                summary.errors.append(msg)
        current += timedelta(days=1)

    return summary


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Transform Bronze Open-Meteo JSON to Silver Apache Iceberg using PySpark."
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
    default_yesterday = get_vn_today(config.open_meteo.timezone) - timedelta(days=1)
    start_date: date = args.start_date or default_yesterday
    end_date: date = args.end_date or start_date

    if start_date > end_date:
        logger.error("Invalid date range: start_date (%s) > end_date (%s)", start_date, end_date)
        return 1

    sources = list(VALID_SOURCES) if args.source == "all" else [args.source]
    base_uri = f"s3a://{config.minio.bucket}"
    bronze_prefix = config.lakehouse.prefixes.get("bronze", "bronze")

    spark = create_spark_session(
        app_name="vietnam-air-weather-bronze-to-silver",
        iceberg_rest_uri=get_iceberg_rest_uri(),
        minio_config=config.minio,
    )
    try:
        summary = process_bronze_to_silver(
            start_date=start_date,
            end_date=end_date,
            sources=sources,
            spark=spark,
            base_uri=base_uri,
            bronze_prefix=bronze_prefix,
            tz_name=config.open_meteo.timezone,
        )
    finally:
        spark.stop()

    logger.info(
        "Spark Silver processing complete: tables=%d errors=%d",
        len(summary.results),
        len(summary.errors),
    )
    return 0 if not summary.errors else 1


if __name__ == "__main__":
    raise SystemExit(main())
