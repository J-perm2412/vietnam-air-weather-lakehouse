"""MinIO S3-compatible object storage helper for Bronze objects."""

from __future__ import annotations

import json
from datetime import date
from typing import Any

import boto3

from ingestion.config import MinioConfig


def build_bronze_key(prefix: str, source: str, target_date: str, province_id: str) -> str:
    """Build Hive-partitioned Bronze key `{prefix}/{source}/year=YYYY/month=MM/day=DD/{id}.json`."""
    parsed = date.fromisoformat(target_date)
    clean_prefix = prefix.strip("/")
    return (
        f"{clean_prefix}/{source}/year={parsed.year:04d}/"
        f"month={parsed.month:02d}/day={parsed.day:02d}/{province_id}.json"
    )


def build_forecast_bronze_key(
    prefix: str,
    source: str,
    issued_date: str,
    province_id: str,
) -> str:
    """Build forecast Bronze key `{prefix}/{source}/issue_date=YYYY-MM-DD/{province_id}.json`."""
    parsed = date.fromisoformat(issued_date)
    clean_prefix = prefix.strip("/")
    return f"{clean_prefix}/{source}/issue_date={parsed.isoformat()}/{province_id}.json"


class MinioStorage:
    """Thin wrapper over boto3 S3 client for uploading and listing Bronze JSON files."""

    def __init__(self, config: MinioConfig, s3_client: Any | None = None) -> None:
        self.config = config
        self.s3_client = s3_client or boto3.client(
            "s3",
            endpoint_url=config.endpoint,
            aws_access_key_id=config.access_key,
            aws_secret_access_key=config.secret_key,
            region_name=config.region,
        )

    def put_json(self, key: str, data: dict[str, Any]) -> str:
        """Serialize dict to UTF-8 JSON and upload to MinIO, returning its `s3://` URI."""
        body = json.dumps(data, ensure_ascii=False).encode("utf-8")
        self.s3_client.put_object(
            Bucket=self.config.bucket,
            Key=key,
            Body=body,
            ContentType="application/json",
        )
        return f"s3://{self.config.bucket}/{key}"

    def list_keys(self, prefix: str) -> list[str]:
        """List all object keys matching `prefix` across paginated responses."""
        keys: list[str] = []
        continuation_token: str | None = None

        while True:
            kwargs: dict[str, Any] = {"Bucket": self.config.bucket, "Prefix": prefix}
            if continuation_token:
                kwargs["ContinuationToken"] = continuation_token
            response = self.s3_client.list_objects_v2(**kwargs)
            for item in response.get("Contents", []):
                keys.append(item["Key"])
            if not response.get("IsTruncated"):
                break
            continuation_token = response.get("NextContinuationToken")
        return keys
