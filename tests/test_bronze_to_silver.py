"""Offline unit tests for DuckDB Bronze-to-Silver flattening, dedup, and idempotency."""

from __future__ import annotations

import json
from datetime import date, datetime
from pathlib import Path

from processing.bronze_to_silver import (
    main,
    process_bronze_to_silver,
)
from processing.duckdb_client import create_duckdb_connection, parse_s3_endpoint


def _write_bronze_json(
    base_dir: Path,
    source: str,
    target_date: str,
    filename: str,
    province_id: str,
    province_name: str,
    region: str,
    ingested_at_utc: str,
    hourly: dict,
) -> None:
    d = date.fromisoformat(target_date)
    out_dir = (
        base_dir
        / "bronze"
        / source
        / f"year={d.year:04d}"
        / f"month={d.month:02d}"
        / f"day={d.day:02d}"
    )
    out_dir.mkdir(parents=True, exist_ok=True)
    envelope = {
        "source": source,
        "province_id": province_id,
        "province_name": province_name,
        "region": region,
        "target_date": target_date,
        "ingested_at_utc": ingested_at_utc,
        "api_endpoint": "https://example.open-meteo.com",
        "payload": {
            "latitude": 21.0285,
            "longitude": 105.8542,
            "utc_offset_seconds": 25200,
            "timezone": "Asia/Ho_Chi_Minh",
            "hourly_units": {"time": "iso8601"},
            "hourly": hourly,
        },
    }
    (out_dir / filename).write_text(json.dumps(envelope), encoding="utf-8")


def test_parse_s3_endpoint() -> None:
    assert parse_s3_endpoint("http://localhost:9000") == ("localhost:9000", False)
    assert parse_s3_endpoint("https://s3.example.com/") == ("s3.example.com", True)


def test_weather_bronze_to_silver_flattens_and_casts(tmp_path: Path) -> None:
    _write_bronze_json(
        tmp_path,
        "weather",
        "2026-12-03",
        "HN.json",
        "hn ",
        "Ha Noi",
        "North",
        "2026-12-04T01:00:00+00:00",
        {
            "time": ["2026-12-03T00:00", "2026-12-03T01:00"],
            "temperature_2m": [22.5, None],
            "relative_humidity_2m": [88.0, 90.0],
            "precipitation": [0.0, 0.2],
            "wind_speed_10m": [5.4, 6.1],
            "weather_code": [2, None],
        },
    )
    _write_bronze_json(
        tmp_path,
        "weather",
        "2026-12-03",
        "HCM.json",
        "HCM",
        "Ho Chi Minh City",
        "South",
        "2026-12-04T01:00:00+00:00",
        {
            "time": ["2026-12-03T00:00", "2026-12-03T01:00"],
            "temperature_2m": [27.0, 26.5],
            "relative_humidity_2m": [80.0, 82.0],
            "precipitation": [0.0, 0.0],
            "wind_speed_10m": [4.0, 3.8],
            "weather_code": [1, 1],
        },
    )

    con = create_duckdb_connection(minio_config=None)
    try:
        summary = process_bronze_to_silver(
            start_date=date(2026, 12, 3),
            end_date=date(2026, 12, 3),
            sources=["weather"],
            con=con,
            base_uri=tmp_path.as_posix(),
        )
        assert not summary.errors
        assert len(summary.results) == 1
        res = summary.results[0]
        assert res.raw_rows == 4
        assert res.silver_rows == 4
        assert res.duplicates_removed == 0

        parquet_glob = (tmp_path / "silver" / "weather_hourly" / "**" / "*.parquet").as_posix()
        rows = con.execute(
            f"SELECT * FROM read_parquet('{parquet_glob}', hive_partitioning=true) "
            "ORDER BY province_id, observed_at"
        ).fetchall()
        cols = [d[0] for d in con.description]
    finally:
        con.close()

    assert len(cols) == 20
    assert cols == [
        "province_id",
        "province_name",
        "region",
        "latitude",
        "longitude",
        "observed_at",
        "observed_at_utc",
        "observed_date",
        "observed_hour",
        "temperature_2m",
        "relative_humidity_2m",
        "precipitation",
        "wind_speed_10m",
        "weather_code",
        "apparent_temperature",
        "dew_point_2m",
        "wind_direction_10m",
        "surface_pressure",
        "cloud_cover",
        "ingested_at_utc",
    ]
    assert len(rows) == 4
    # Row 2 & 3 are HN (sorted alphabetically after HCM)
    hn_row_0 = rows[2]
    hn_row_1 = rows[3]
    assert hn_row_0[0] == "HN"
    assert isinstance(hn_row_0[5], datetime)
    assert hn_row_0[7] == date(2026, 12, 3)
    assert hn_row_0[8] == 0
    assert hn_row_0[9] == 22.5
    assert hn_row_0[14] is None
    assert hn_row_1[9] is None
    assert hn_row_1[13] is None


def test_aqi_bronze_to_silver_flattens_and_casts(tmp_path: Path) -> None:
    for pid, pname, reg, pm25, aqi in [
        ("HN", "Ha Noi", "North", [28.4, 30.1], [85.0, 89.0]),
        ("HCM", "Ho Chi Minh City", "South", [18.0, None], [63.0, None]),
    ]:
        _write_bronze_json(
            tmp_path,
            "air_quality",
            "2026-12-03",
            f"{pid}.json",
            pid,
            pname,
            reg,
            "2026-12-04T01:00:00+00:00",
            {
                "time": ["2026-12-03T00:00", "2026-12-03T01:00"],
                "pm2_5": pm25,
                "pm10": [35.0, 36.0],
                "carbon_monoxide": [500.0, 510.0],
                "nitrogen_dioxide": [22.0, 23.0],
                "sulphur_dioxide": [11.0, 12.0],
                "ozone": [40.0, 41.0],
                "us_aqi": aqi,
                "european_aqi": [45.0, 46.0],
            },
        )

    con = create_duckdb_connection(minio_config=None)
    try:
        summary = process_bronze_to_silver(
            start_date=date(2026, 12, 3),
            end_date=date(2026, 12, 3),
            sources=["air_quality"],
            con=con,
            base_uri=tmp_path.as_posix(),
        )
        assert not summary.errors
        parquet_glob = (tmp_path / "silver" / "aqi_hourly" / "**" / "*.parquet").as_posix()
        rows = con.execute(
            f"SELECT * FROM read_parquet('{parquet_glob}', hive_partitioning=true) "
            "ORDER BY province_id, observed_at"
        ).fetchall()
        cols = [d[0] for d in con.description]
    finally:
        con.close()

    assert len(cols) == 20
    assert cols == [
        "province_id",
        "province_name",
        "region",
        "latitude",
        "longitude",
        "observed_at",
        "observed_at_utc",
        "observed_date",
        "observed_hour",
        "pm2_5",
        "pm10",
        "carbon_monoxide",
        "nitrogen_dioxide",
        "sulphur_dioxide",
        "ozone",
        "us_aqi",
        "european_aqi",
        "uv_index",
        "dust",
        "ingested_at_utc",
    ]
    assert len(rows) == 4
    assert rows[0][0] == "HCM"
    assert rows[0][9] == 18.0
    assert rows[1][15] is None
    assert rows[2][0] == "HN"
    assert rows[2][9] == 28.4
    assert rows[2][15] == 85.0


def test_deduplication_keeps_latest_ingested_at_utc(tmp_path: Path) -> None:
    _write_bronze_json(
        tmp_path,
        "weather",
        "2026-12-03",
        "HN_old.json",
        "HN",
        "Ha Noi",
        "North",
        "2026-12-04T01:00:00+00:00",
        {
            "time": ["2026-12-03T00:00", "2026-12-03T01:00"],
            "temperature_2m": [10.0, 11.0],
            "relative_humidity_2m": [80.0, 80.0],
            "precipitation": [0.0, 0.0],
            "wind_speed_10m": [4.0, 4.0],
            "weather_code": [1, 1],
        },
    )
    _write_bronze_json(
        tmp_path,
        "weather",
        "2026-12-03",
        "HN_new.json",
        "HN",
        "Ha Noi",
        "North",
        "2026-12-04T02:00:00+00:00",
        {
            "time": ["2026-12-03T00:00", "2026-12-03T01:00"],
            "temperature_2m": [22.5, 23.0],
            "relative_humidity_2m": [88.0, 89.0],
            "precipitation": [0.0, 0.0],
            "wind_speed_10m": [5.0, 5.0],
            "weather_code": [2, 2],
        },
    )

    con = create_duckdb_connection(minio_config=None)
    try:
        summary = process_bronze_to_silver(
            start_date=date(2026, 12, 3),
            end_date=date(2026, 12, 3),
            sources=["weather"],
            con=con,
            base_uri=tmp_path.as_posix(),
        )
        assert not summary.errors
        res = summary.results[0]
        assert res.raw_rows == 4
        assert res.silver_rows == 2
        assert res.duplicates_removed == 2

        temps = con.execute(
            f"SELECT temperature_2m FROM read_parquet('{res.output_uri}') ORDER BY observed_at"
        ).fetchall()
    finally:
        con.close()

    assert temps == [(22.5,), (23.0,)]


def test_idempotency_rerun_overwrites_without_duplicates(tmp_path: Path) -> None:
    _write_bronze_json(
        tmp_path,
        "weather",
        "2026-12-03",
        "HN.json",
        "HN",
        "Ha Noi",
        "North",
        "2026-12-04T01:00:00+00:00",
        {
            "time": ["2026-12-03T00:00", "2026-12-03T01:00"],
            "temperature_2m": [22.5, 22.0],
            "relative_humidity_2m": [88.0, 89.0],
            "precipitation": [0.0, 0.0],
            "wind_speed_10m": [5.0, 5.0],
            "weather_code": [2, 2],
        },
    )

    con = create_duckdb_connection(minio_config=None)
    try:
        process_bronze_to_silver(
            start_date=date(2026, 12, 3),
            end_date=date(2026, 12, 3),
            sources=["weather"],
            con=con,
            base_uri=tmp_path.as_posix(),
        )
        process_bronze_to_silver(
            start_date=date(2026, 12, 3),
            end_date=date(2026, 12, 3),
            sources=["weather"],
            con=con,
            base_uri=tmp_path.as_posix(),
        )
        partition_dir = tmp_path / "silver" / "weather_hourly" / "observed_date=2026-12-03"
        parquet_files = list(partition_dir.glob("*.parquet"))
        row_count = con.execute(
            f"SELECT COUNT(*) FROM read_parquet('{(partition_dir / 'data.parquet').as_posix()}')"
        ).fetchone()[0]
    finally:
        con.close()

    assert len(parquet_files) == 1
    assert parquet_files[0].name == "data.parquet"
    assert row_count == 2


def test_bronze_to_silver_schema_evolution_mixed_files(tmp_path: Path) -> None:
    _write_bronze_json(
        tmp_path,
        "weather",
        "2026-12-03",
        "HN.json",
        "HN",
        "Ha Noi",
        "North",
        "2026-12-04T01:00:00+00:00",
        {
            "time": ["2026-12-03T00:00", "2026-12-03T01:00"],
            "temperature_2m": [20.0, 21.0],
            "relative_humidity_2m": [85.0, 86.0],
            "precipitation": [0.0, 0.0],
            "wind_speed_10m": [4.0, 4.5],
            "weather_code": [1, 2],
        },
    )
    _write_bronze_json(
        tmp_path,
        "weather",
        "2026-12-03",
        "HCM.json",
        "HCM",
        "Ho Chi Minh City",
        "South",
        "2026-12-04T01:00:00+00:00",
        {
            "time": ["2026-12-03T00:00", "2026-12-03T01:00"],
            "temperature_2m": [28.0, 29.0],
            "relative_humidity_2m": [78.0, 76.0],
            "precipitation": [0.0, 0.0],
            "wind_speed_10m": [6.0, 6.5],
            "weather_code": [0, 1],
            "apparent_temperature": [31.5, 32.0],
            "dew_point_2m": [23.8, 24.0],
            "wind_direction_10m": [135.0, 140.0],
            "surface_pressure": [1011.2, 1011.0],
            "cloud_cover": [25.0, 30.0],
        },
    )

    con = create_duckdb_connection(minio_config=None)
    try:
        summary = process_bronze_to_silver(
            start_date=date(2026, 12, 3),
            end_date=date(2026, 12, 3),
            sources=["weather"],
            con=con,
            base_uri=tmp_path.as_posix(),
        )
        assert not summary.errors
        res = summary.results[0]
        assert res.silver_rows == 4
        rows = con.execute(
            f"SELECT province_id, apparent_temperature, wind_direction_10m "
            f"FROM read_parquet('{res.output_uri}') ORDER BY province_id, observed_at"
        ).fetchall()
    finally:
        con.close()

    assert rows == [
        ("HCM", 31.5, 135.0),
        ("HCM", 32.0, 140.0),
        ("HN", None, None),
        ("HN", None, None),
    ]


def test_cli_invalid_date_range_returns_nonzero() -> None:
    assert main(["--start-date", "2026-12-05", "--end-date", "2026-12-01"]) == 1
