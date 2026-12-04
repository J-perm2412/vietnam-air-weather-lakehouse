"""Gold layer DuckDB loader and aggregation helpers for the Streamlit dashboard."""

from __future__ import annotations

import duckdb
import pandas as pd

from ingestion.config import load_app_config
from processing.duckdb_client import create_duckdb_connection

GOLD_TABLES = (
    "dim_provinces",
    "dim_date",
    "fct_air_weather_hourly",
    "mart_daily_city_ranking",
)


def load_gold_tables(
    con: duckdb.DuckDBPyConnection,
    base_uri: str,
    gold_prefix: str = "gold",
) -> dict[str, pd.DataFrame]:
    """Read all Gold Star Schema Parquet tables via an active DuckDB connection."""
    clean_base = base_uri.rstrip("/")
    clean_prefix = gold_prefix.strip("/")
    tables: dict[str, pd.DataFrame] = {}

    for table in GOLD_TABLES:
        uri = f"{clean_base}/{clean_prefix}/{table}.parquet"
        tables[table] = con.execute(f"SELECT * FROM read_parquet('{uri}')").df()

    if "observed_date" in tables["dim_date"].columns:
        tables["dim_date"]["observed_date"] = pd.to_datetime(
            tables["dim_date"]["observed_date"]
        ).dt.date
    if "observed_date" in tables["mart_daily_city_ranking"].columns:
        tables["mart_daily_city_ranking"]["observed_date"] = pd.to_datetime(
            tables["mart_daily_city_ranking"]["observed_date"]
        ).dt.date
    if "observed_date" in tables["fct_air_weather_hourly"].columns:
        tables["fct_air_weather_hourly"]["observed_date"] = pd.to_datetime(
            tables["fct_air_weather_hourly"]["observed_date"]
        ).dt.date

    return tables


def load_gold_from_minio() -> dict[str, pd.DataFrame]:
    """Load Gold Parquet tables directly from the configured MinIO lakehouse bucket."""
    cfg = load_app_config()
    base_uri = f"s3://{cfg.minio.bucket}"
    gold_prefix = cfg.lakehouse.prefixes.get("gold", "gold")
    con = create_duckdb_connection(cfg.minio, cfg.open_meteo.timezone)
    try:
        return load_gold_tables(con, base_uri=base_uri, gold_prefix=gold_prefix)
    finally:
        con.close()


def summarize_provinces(
    daily_df: pd.DataFrame,
    provinces_df: pd.DataFrame,
) -> pd.DataFrame:
    """Aggregate daily ranking metrics per province and attach map coordinates."""
    if daily_df.empty:
        return pd.DataFrame()

    grouped = (
        daily_df.groupby(["province_id", "province_name", "region"], as_index=False)
        .agg(
            avg_pm2_5=("avg_pm2_5", "mean"),
            max_pm2_5=("max_pm2_5", "max"),
            avg_us_aqi=("avg_us_aqi", "mean"),
            avg_temperature_2m=("avg_temperature_2m", "mean"),
            avg_wind_speed_10m=("avg_wind_speed_10m", "mean"),
            total_precipitation=("total_precipitation", "sum"),
            corr_wind_pm2_5=("corr_wind_pm2_5", "mean"),
        )
        .round(2)
    )

    coords = provinces_df[["province_id", "city_center", "latitude", "longitude"]].drop_duplicates(
        subset=["province_id"]
    )
    merged = grouped.merge(coords, on="province_id", how="left")
    return merged.sort_values("avg_pm2_5", ascending=False).reset_index(drop=True)


def get_top_and_cleanest_cities(
    province_summary: pd.DataFrame,
    top_n: int = 10,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Return `(most_polluted, cleanest)` slices sorted by average PM2.5."""
    if province_summary.empty:
        return province_summary.copy(), province_summary.copy()

    most_polluted = (
        province_summary.sort_values("avg_pm2_5", ascending=False)
        .head(top_n)
        .reset_index(drop=True)
    )
    cleanest = (
        province_summary.sort_values("avg_pm2_5", ascending=True)
        .head(top_n)
        .reset_index(drop=True)
    )
    return most_polluted, cleanest


def get_hourly_pm25_profile(
    hourly_df: pd.DataFrame,
    provinces_df: pd.DataFrame,
) -> pd.DataFrame:
    """Compute mean PM2.5 and US AQI by `(observed_hour, region)` for diurnal analysis."""
    if hourly_df.empty:
        return pd.DataFrame()

    regions = provinces_df[["province_id", "region"]].drop_duplicates(subset=["province_id"])
    enriched = hourly_df.merge(regions, on="province_id", how="left")
    profile = (
        enriched.groupby(["observed_hour", "region"], as_index=False)
        .agg(
            avg_pm2_5=("pm2_5", "mean"),
            avg_us_aqi=("us_aqi", "mean"),
        )
        .round(2)
    )
    return profile.sort_values(["region", "observed_hour"]).reset_index(drop=True)


def get_aqi_category_distribution(hourly_df: pd.DataFrame) -> pd.DataFrame:
    """Count hourly observations and percentage shares per US EPA AQI category."""
    if hourly_df.empty or "aqi_category_en" not in hourly_df.columns:
        return pd.DataFrame()

    valid = hourly_df.dropna(subset=["aqi_category_en"])
    if valid.empty:
        return pd.DataFrame()

    counts = (
        valid.groupby(["aqi_category_en", "aqi_category_vi"], as_index=False)
        .size()
        .rename(columns={"size": "hours_count"})
    )
    total = counts["hours_count"].sum()
    counts["share_pct"] = (counts["hours_count"] / total * 100.0).round(1)
    return counts.sort_values("hours_count", ascending=False).reset_index(drop=True)


def compute_weather_correlations(hourly_df: pd.DataFrame) -> dict[str, float | None]:
    """Compute overall Pearson correlations between wind/precipitation and PM2.5."""
    correlations: dict[str, float | None] = {"wind_vs_pm25": None, "precip_vs_pm25": None}
    if hourly_df.empty:
        return correlations

    wind_pair = hourly_df[["wind_speed_10m", "pm2_5"]].dropna()
    if len(wind_pair) >= 2 and wind_pair["wind_speed_10m"].nunique() > 1:
        correlations["wind_vs_pm25"] = round(
            float(wind_pair["wind_speed_10m"].corr(wind_pair["pm2_5"])), 3
        )

    precip_pair = hourly_df[["precipitation", "pm2_5"]].dropna()
    if len(precip_pair) >= 2 and precip_pair["precipitation"].nunique() > 1:
        correlations["precip_vs_pm25"] = round(
            float(precip_pair["precipitation"].corr(precip_pair["pm2_5"])), 3
        )

    return correlations
