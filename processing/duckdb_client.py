"""DuckDB connection and MinIO S3 (`httpfs`) secret helpers."""

from __future__ import annotations

from urllib.parse import urlparse

import duckdb

from ingestion.config import MinioConfig


def parse_s3_endpoint(endpoint: str) -> tuple[str, bool]:
    """Parse an HTTP(S) MinIO endpoint URL into `(host_port, use_ssl)` for DuckDB secrets."""
    stripped = endpoint.strip().rstrip("/")
    if "://" not in stripped:
        return stripped, False
    parsed = urlparse(stripped)
    use_ssl = parsed.scheme.lower() == "https"
    host_port = parsed.netloc or parsed.path
    return host_port, use_ssl


def _escape_sql_literal(value: str) -> str:
    return value.replace("'", "''")


def create_duckdb_connection(
    minio_config: MinioConfig | None = None,
    timezone_name: str = "Asia/Ho_Chi_Minh",
) -> duckdb.DuckDBPyConnection:
    """Create an in-memory DuckDB connection configured with timezone and optional MinIO S3."""
    con = duckdb.connect(":memory:")
    con.execute(f"SET TimeZone = '{_escape_sql_literal(timezone_name)}';")

    if minio_config is not None:
        host_port, use_ssl = parse_s3_endpoint(minio_config.endpoint)
        try:
            con.execute("LOAD httpfs;")
        except duckdb.Error:
            con.execute("INSTALL httpfs; LOAD httpfs;")
        con.execute(
            f"""
            CREATE OR REPLACE SECRET minio_secret (
                TYPE s3,
                KEY_ID '{_escape_sql_literal(minio_config.access_key)}',
                SECRET '{_escape_sql_literal(minio_config.secret_key)}',
                ENDPOINT '{_escape_sql_literal(host_port)}',
                URL_STYLE 'path',
                USE_SSL {'true' if use_ssl else 'false'},
                REGION '{_escape_sql_literal(minio_config.region)}'
            );
            """
        )

    return con
