"""PySpark session factory and shared Apache Iceberg Silver transformation helpers."""

from __future__ import annotations

import os

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DataType, StructType

from ingestion.config import MinioConfig

DEFAULT_ICEBERG_REST_URI = "http://localhost:8181"
DEFAULT_ICEBERG_CATALOG = "lakehouse"
DEFAULT_SILVER_NAMESPACE = "silver"


def get_iceberg_rest_uri() -> str:
    """Return the Iceberg REST catalog URI from environment or local default."""
    return os.getenv("ICEBERG_REST_URI", DEFAULT_ICEBERG_REST_URI)


def join_uri(base_uri: str, *parts: str) -> str:
    """Join URI or path segments without duplicating slashes."""
    clean_base = base_uri.rstrip("/")
    clean_parts = [part.strip("/") for part in parts if part.strip("/")]
    return "/".join([clean_base, *clean_parts])


def create_spark_session(
    app_name: str,
    iceberg_rest_uri: str,
    minio_config: MinioConfig,
    master: str = "local[2]",
    driver_memory: str = "1g",
) -> SparkSession:
    """Create a SparkSession configured for Apache Iceberg REST catalog and MinIO S3A."""
    is_https = minio_config.endpoint.strip().lower().startswith("https://")
    ssl_enabled = "true" if is_https else "false"
    warehouse_uri = f"s3://{minio_config.bucket}/warehouse/"

    return (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.driver.memory", driver_memory)
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lakehouse.type", "rest")
        .config("spark.sql.catalog.lakehouse.uri", iceberg_rest_uri)
        .config("spark.sql.catalog.lakehouse.warehouse", warehouse_uri)
        .config(
            "spark.sql.catalog.lakehouse.io-impl",
            "org.apache.iceberg.aws.s3.S3FileIO",
        )
        .config("spark.sql.catalog.lakehouse.s3.endpoint", minio_config.endpoint)
        .config("spark.sql.catalog.lakehouse.s3.path-style-access", "true")
        .config("spark.sql.catalog.lakehouse.s3.access-key-id", minio_config.access_key)
        .config("spark.sql.catalog.lakehouse.s3.secret-access-key", minio_config.secret_key)
        .config("spark.sql.catalog.lakehouse.client.region", minio_config.region)
        .config("spark.hadoop.fs.s3a.endpoint", minio_config.endpoint)
        .config("spark.hadoop.fs.s3a.access.key", minio_config.access_key)
        .config("spark.hadoop.fs.s3a.secret.key", minio_config.secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", ssl_enabled)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.iceberg.handle-timestamp-without-timezone", "true")
        .getOrCreate()
    )


def get_hourly_field_names(df: DataFrame) -> set[str]:
    """Return field names inside `payload.hourly` struct, or an empty set if absent."""
    if "payload" not in df.columns:
        return set()
    payload_type = df.schema["payload"].dataType
    if not isinstance(payload_type, StructType):
        return set()
    if "hourly" not in payload_type.fieldNames():
        return set()
    hourly_type = payload_type["hourly"].dataType
    if not isinstance(hourly_type, StructType):
        return set()
    return set(hourly_type.fieldNames())


def build_hourly_metric_cols(
    hourly_fields: set[str],
    metric_specs: tuple[tuple[str, DataType], ...],
    pos_col_name: str = "_pos",
) -> list[Column]:
    """Project hourly array values via 1-based `element_at`, defaulting missing fields to NULL."""
    pos_col = F.col(pos_col_name)
    cols: list[Column] = []
    for field_name, data_type in metric_specs:
        if field_name in hourly_fields:
            arr_col = F.col(f"payload.hourly.{field_name}")
            expr = (
                F.when(
                    arr_col.isNotNull() & (F.size(arr_col) > pos_col),
                    F.element_at(arr_col, pos_col + 1),
                )
                .cast(data_type)
                .alias(field_name)
            )
        else:
            expr = F.lit(None).cast(data_type).alias(field_name)
        cols.append(expr)
    return cols


def deduplicate_by_window(
    df: DataFrame,
    partition_cols: tuple[str, ...],
    order_col: str,
) -> DataFrame:
    """Keep the latest row per `partition_cols` ordered by `order_col DESC NULLS LAST`."""
    window = Window.partitionBy(*partition_cols).orderBy(F.col(order_col).desc_nulls_last())
    return (
        df.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def ensure_iceberg_table(
    spark: SparkSession,
    catalog: str,
    namespace: str,
    table_name: str,
    columns_ddl: tuple[tuple[str, str], ...],
    partition_expr: str,
) -> str:
    """Create the Iceberg namespace and partitioned format-v2 table if they do not exist."""
    full_namespace = f"{catalog}.{namespace}"
    full_table = f"{full_namespace}.{table_name}"
    cols_sql = ",\n    ".join(f"{col_name} {col_type}" for col_name, col_type in columns_ddl)
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {full_namespace}")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {full_table} (
            {cols_sql}
        )
        USING iceberg
        PARTITIONED BY ({partition_expr})
        TBLPROPERTIES (
            'format-version' = '2',
            'write.spark.accept-any-schema' = 'true'
        )
        """
    )
    return full_table


def merge_into_iceberg_table(
    spark: SparkSession,
    df: DataFrame,
    full_table: str,
    join_keys: tuple[str, ...],
    temp_view_name: str,
) -> None:
    """Execute an idempotent Iceberg `MERGE INTO` from `df` into `full_table`."""
    df.createOrReplaceTempView(temp_view_name)
    on_clause = " AND ".join(f"target.{key} = source.{key}" for key in join_keys)
    try:
        spark.sql(
            f"""
            MERGE INTO {full_table} AS target
            USING {temp_view_name} AS source
            ON {on_clause}
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        )
    finally:
        spark.catalog.dropTempView(temp_view_name)
