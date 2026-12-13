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

FORECAST_GOLD_TABLES = (
    "fct_weather_forecast_hourly",
    "mart_forecast_7d_summary",
    "mart_forecast_accuracy",
)

WMO_WEATHER_EMOJIS: dict[int, str] = {
    0: "☀️",
    1: "⛅",
    2: "⛅",
    3: "⛅",
    45: "🌫️",
    48: "🌫️",
    51: "🌦️",
    53: "🌦️",
    55: "🌦️",
    56: "🌦️",
    57: "🌦️",
    61: "🌧️",
    63: "🌧️",
    65: "🌧️",
    66: "🌧️",
    67: "🌧️",
    80: "🌧️",
    81: "🌧️",
    82: "🌧️",
    95: "⛈️",
    96: "⛈️",
    99: "⛈️",
}

WMO_WEATHER_LABELS: dict[int, str] = {
    0: "Quang đãng",
    1: "Ít / Nhiều mây",
    2: "Ít / Nhiều mây",
    3: "Ít / Nhiều mây",
    45: "Sương mù",
    48: "Sương mù",
    51: "Mưa phùn",
    53: "Mưa phùn",
    55: "Mưa phùn",
    56: "Mưa phùn",
    57: "Mưa phùn",
    61: "Mưa",
    63: "Mưa",
    65: "Mưa",
    66: "Mưa",
    67: "Mưa",
    80: "Mưa rào",
    81: "Mưa rào",
    82: "Mưa rào",
    95: "Giông",
    96: "Giông",
    99: "Giông",
}

RADAR_METRIC_LABELS: dict[str, str] = {
    "pm2_5": "PM2.5",
    "pm10": "PM10",
    "nitrogen_dioxide": "NO2",
    "sulphur_dioxide": "SO2",
    "ozone": "O3",
    "carbon_monoxide": "CO",
    "relative_humidity_2m": "Độ ẩm (%)",
    "wind_speed_10m": "Tốc độ gió",
}

COMPASS_ORDER: tuple[str, ...] = ("N", "NE", "E", "SE", "S", "SW", "W", "NW")


def degrees_to_compass(deg: float | None) -> str | None:
    """Convert wind bearing in degrees (0-360) into an 8-point compass direction."""
    if deg is None or pd.isna(deg):
        return None
    idx = int(((float(deg) % 360.0) + 22.5) // 45.0) % 8
    return COMPASS_ORDER[idx]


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

    for table in FORECAST_GOLD_TABLES:
        uri = f"{clean_base}/{clean_prefix}/{table}.parquet"
        try:
            tables[table] = con.execute(f"SELECT * FROM read_parquet('{uri}')").df()
        except duckdb.Error:
            tables[table] = pd.DataFrame()

    date_columns = {
        "dim_date": ("observed_date",),
        "mart_daily_city_ranking": ("observed_date",),
        "fct_air_weather_hourly": ("observed_date",),
        "fct_weather_forecast_hourly": ("issued_date", "forecast_date"),
        "mart_forecast_7d_summary": ("issued_date", "forecast_date"),
        "mart_forecast_accuracy": ("issued_date", "forecast_date"),
    }
    for table_name, cols in date_columns.items():
        df = tables.get(table_name)
        if df is None or df.empty:
            continue
        for col in cols:
            if col in df.columns:
                df[col] = pd.to_datetime(df[col]).dt.date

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

    agg_spec: dict[str, tuple[str, str]] = {
        "avg_pm2_5": ("avg_pm2_5", "mean"),
        "max_pm2_5": ("max_pm2_5", "max"),
        "avg_us_aqi": ("avg_us_aqi", "mean"),
        "avg_temperature_2m": ("avg_temperature_2m", "mean"),
        "avg_wind_speed_10m": ("avg_wind_speed_10m", "mean"),
        "total_precipitation": ("total_precipitation", "sum"),
        "corr_wind_pm2_5": ("corr_wind_pm2_5", "mean"),
    }
    optional_aggs: dict[str, tuple[str, str]] = {
        "avg_apparent_temperature": ("avg_apparent_temperature", "mean"),
        "avg_outdoor_score": ("avg_outdoor_score", "mean"),
        "max_uv_index": ("max_uv_index", "max"),
        "avg_pm25_to_pm10_ratio": ("avg_pm25_to_pm10_ratio", "mean"),
        "muggy_hours": ("muggy_hours", "sum"),
    }
    for out_col, (src_col, func) in optional_aggs.items():
        if src_col in daily_df.columns:
            agg_spec[out_col] = (src_col, func)

    grouped = (
        daily_df.groupby(["province_id", "province_name", "region"], as_index=False)
        .agg(**agg_spec)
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


def _pearson_corr(df: pd.DataFrame, col_a: str, col_b: str) -> float | None:
    """Compute Pearson correlation between two DataFrame columns if sufficient variance."""
    if col_a not in df.columns or col_b not in df.columns:
        return None
    pair = df[[col_a, col_b]].dropna()
    if len(pair) < 2 or pair[col_a].nunique() <= 1 or pair[col_b].nunique() <= 1:
        return None
    val = pair[col_a].corr(pair[col_b])
    return None if pd.isna(val) else round(float(val), 3)


def compute_weather_correlations(hourly_df: pd.DataFrame) -> dict[str, float | None]:
    """Compute Pearson correlations across meteorological and air quality pairs."""
    correlations: dict[str, float | None] = {
        "wind_vs_pm25": None,
        "precip_vs_pm25": None,
        "pressure_vs_pm25": None,
        "uv_vs_ozone": None,
    }
    if hourly_df.empty:
        return correlations

    correlations["wind_vs_pm25"] = _pearson_corr(hourly_df, "wind_speed_10m", "pm2_5")
    correlations["precip_vs_pm25"] = _pearson_corr(hourly_df, "precipitation", "pm2_5")
    correlations["pressure_vs_pm25"] = _pearson_corr(hourly_df, "surface_pressure", "pm2_5")
    correlations["uv_vs_ozone"] = _pearson_corr(hourly_df, "uv_index", "ozone")
    return correlations


def build_pollution_wind_rose(
    hourly_df: pd.DataFrame,
    province_id: str | None = None,
) -> pd.DataFrame:
    """Aggregate hourly observations by 8-point wind direction for Wind Rose plotting."""
    if hourly_df.empty:
        return pd.DataFrame()

    work = hourly_df.copy()
    if province_id and province_id != "ALL" and "province_id" in work.columns:
        work = work[work["province_id"] == province_id]
    if work.empty:
        return pd.DataFrame()

    if "wind_compass_dir" in work.columns and work["wind_compass_dir"].notna().any():
        work["wind_dir"] = work["wind_compass_dir"]
    elif "wind_direction_10m" in work.columns:
        work["wind_dir"] = work["wind_direction_10m"].apply(degrees_to_compass)
    else:
        return pd.DataFrame()

    work = work.dropna(subset=["wind_dir"])
    if work.empty:
        return pd.DataFrame()

    grouped = (
        work.groupby("wind_dir", as_index=False)
        .agg(
            hours_count=("wind_dir", "size"),
            avg_pm2_5=("pm2_5", "mean"),
            avg_wind_speed_10m=("wind_speed_10m", "mean"),
        )
        .rename(columns={"wind_dir": "wind_compass_dir"})
        .round(2)
    )
    order_map = {direction: idx for idx, direction in enumerate(COMPASS_ORDER)}
    grouped["_order"] = grouped["wind_compass_dir"].map(lambda d: order_map.get(d, 99))
    grouped = grouped.sort_values("_order").drop(columns=["_order"]).reset_index(drop=True)
    return grouped


def summarize_comfort_and_muggy(
    hourly_df: pd.DataFrame,
    provinces_df: pd.DataFrame,
) -> pd.DataFrame:
    """Aggregate heat index gap, dew point, muggy hours, and outdoor score per region."""
    if hourly_df.empty or "province_id" not in hourly_df.columns:
        return pd.DataFrame()

    regions = provinces_df[["province_id", "region"]].drop_duplicates(subset=["province_id"])
    enriched = hourly_df.merge(regions, on="province_id", how="inner")
    if enriched.empty:
        return pd.DataFrame()

    agg_spec: dict[str, tuple[str, object]] = {
        "avg_temp": ("temperature_2m", "mean"),
    }
    if "apparent_temperature" in enriched.columns:
        agg_spec["avg_apparent_temp"] = ("apparent_temperature", "mean")
    if "dew_point_2m" in enriched.columns:
        agg_spec["avg_dew_point"] = ("dew_point_2m", "mean")
    if "is_muggy_humid" in enriched.columns:
        enriched["_muggy_int"] = enriched["is_muggy_humid"].fillna(False).astype(int)
        agg_spec["muggy_hours"] = ("_muggy_int", "sum")
    if "outdoor_activity_score" in enriched.columns:
        agg_spec["avg_outdoor_score"] = ("outdoor_activity_score", "mean")
    if "pm25_to_pm10_ratio" in enriched.columns:
        agg_spec["avg_pm25_pm10_ratio"] = ("pm25_to_pm10_ratio", "mean")

    summary = enriched.groupby("region", as_index=False).agg(**agg_spec)
    if "avg_apparent_temp" in summary.columns:
        summary["heat_gap"] = (summary["avg_apparent_temp"] - summary["avg_temp"]).round(2)
    else:
        summary["avg_apparent_temp"] = float("nan")
        summary["heat_gap"] = float("nan")

    for col in ("avg_dew_point", "avg_outdoor_score", "avg_pm25_pm10_ratio"):
        if col not in summary.columns:
            summary[col] = float("nan")
    if "muggy_hours" not in summary.columns:
        summary["muggy_hours"] = 0

    for col in (
        "avg_temp",
        "avg_apparent_temp",
        "heat_gap",
        "avg_dew_point",
        "avg_outdoor_score",
    ):
        summary[col] = summary[col].round(2)
    summary["avg_pm25_pm10_ratio"] = summary["avg_pm25_pm10_ratio"].round(3)
    return summary.sort_values("avg_temp", ascending=False).reset_index(drop=True)


def map_wmo_weather_code(code: float | None) -> str:
    """Map an Open-Meteo WMO weather code into a human-readable Vietnamese weather state."""
    if code is None or pd.isna(code):
        return "Khác"
    return WMO_WEATHER_LABELS.get(int(code), "Khác")


def build_province_hour_heatmap(
    hourly_df: pd.DataFrame,
    provinces_df: pd.DataFrame,
    metric: str = "pm2_5",
) -> pd.DataFrame:
    """Build a `(province_name x observed_hour)` pivot table sorted by descending row average."""
    if hourly_df.empty or metric not in hourly_df.columns:
        return pd.DataFrame()

    names = provinces_df[["province_id", "province_name"]].drop_duplicates(subset=["province_id"])
    enriched = hourly_df.merge(names, on="province_id", how="inner")
    if enriched.empty:
        return pd.DataFrame()

    pivot = enriched.pivot_table(
        index="province_name",
        columns="observed_hour",
        values=metric,
        aggfunc="mean",
    ).round(2)
    row_means = pivot.mean(axis=1)
    sorted_idx = row_means.sort_values(ascending=False).index
    return pivot.loc[sorted_idx]


def build_city_radar_data(
    hourly_df: pd.DataFrame,
    provinces_df: pd.DataFrame,
    province_ids: list[str],
) -> pd.DataFrame:
    """Compute per-city averages and 0-100 normalized radar scores across 8 metrics."""
    if hourly_df.empty or not province_ids:
        return pd.DataFrame()

    metrics = [m for m in RADAR_METRIC_LABELS if m in hourly_df.columns]
    if not metrics:
        return pd.DataFrame()

    all_prov_means = hourly_df.groupby("province_id")[metrics].mean()
    max_per_metric = all_prov_means.max(axis=0)

    selected = all_prov_means.loc[all_prov_means.index.isin(province_ids)]
    if selected.empty:
        return pd.DataFrame()

    name_map = (
        provinces_df[["province_id", "province_name"]]
        .drop_duplicates(subset=["province_id"])
        .set_index("province_id")["province_name"]
        .to_dict()
    )

    rows: list[dict[str, object]] = []
    for pid in province_ids:
        if pid not in selected.index:
            continue
        pname = name_map.get(pid, pid)
        for metric in metrics:
            raw_val = selected.loc[pid, metric]
            max_val = max_per_metric[metric]
            if pd.isna(raw_val):
                raw_clean = 0.0
                score = 0.0
            elif pd.isna(max_val) or float(max_val) <= 0.0:
                raw_clean = round(float(raw_val), 2)
                score = 0.0
            else:
                raw_clean = round(float(raw_val), 2)
                score = round(float(raw_val) / float(max_val) * 100.0, 1)

            rows.append(
                {
                    "province_id": pid,
                    "province_name": pname,
                    "metric": metric,
                    "metric_label": RADAR_METRIC_LABELS[metric],
                    "raw_value": raw_clean,
                    "normalized_score": score,
                }
            )
    return pd.DataFrame(rows)


def summarize_weather_conditions(hourly_df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate hourly observations and average air/weather metrics per WMO weather state."""
    if hourly_df.empty or "weather_code" not in hourly_df.columns:
        return pd.DataFrame()

    work = hourly_df.copy()
    work["weather_label"] = work["weather_code"].apply(map_wmo_weather_code)

    grouped = (
        work.groupby("weather_label", as_index=False)
        .agg(
            hours_count=("weather_label", "size"),
            avg_pm2_5=("pm2_5", "mean"),
            avg_us_aqi=("us_aqi", "mean"),
            avg_temperature_2m=("temperature_2m", "mean"),
            avg_relative_humidity_2m=("relative_humidity_2m", "mean"),
        )
        .round(2)
    )
    total = grouped["hours_count"].sum()
    grouped["share_pct"] = (grouped["hours_count"] / total * 100.0).round(1)
    return grouped.sort_values("hours_count", ascending=False).reset_index(drop=True)


def summarize_regional_temperature(
    hourly_df: pd.DataFrame,
    provinces_df: pd.DataFrame,
) -> pd.DataFrame:
    """Compute min/avg/max temperature, humidity, and total precipitation per region."""
    if hourly_df.empty:
        return pd.DataFrame()

    regions = provinces_df[["province_id", "region"]].drop_duplicates(subset=["province_id"])
    enriched = hourly_df.merge(regions, on="province_id", how="inner")
    if enriched.empty:
        return pd.DataFrame()

    summary = (
        enriched.groupby("region", as_index=False)
        .agg(
            min_temp=("temperature_2m", "min"),
            avg_temp=("temperature_2m", "mean"),
            max_temp=("temperature_2m", "max"),
            avg_humidity=("relative_humidity_2m", "mean"),
            total_precip=("precipitation", "sum"),
        )
        .round(2)
    )
    return summary.sort_values("avg_temp", ascending=False).reset_index(drop=True)


def map_wmo_weather_emoji(code: float | None) -> str:
    """Map an Open-Meteo WMO weather code into a weather emoji."""
    if code is None or pd.isna(code):
        return "🌤️"
    return WMO_WEATHER_EMOJIS.get(int(code), "🌤️")


def get_province_7d_forecast(summary_df: pd.DataFrame, province_id: str) -> pd.DataFrame:
    """Return latest-issued 7-day forecast rows for one province with WMO label/emoji."""
    if summary_df.empty or "province_id" not in summary_df.columns:
        return pd.DataFrame()

    prov = summary_df[summary_df["province_id"] == province_id].copy()
    if prov.empty:
        return prov

    if "issued_date" in prov.columns and prov["issued_date"].notna().any():
        prov = prov[prov["issued_date"] == prov["issued_date"].max()].copy()

    prov["weather_label"] = prov["dominant_weather_code"].apply(map_wmo_weather_code)
    prov["weather_emoji"] = prov["dominant_weather_code"].apply(map_wmo_weather_emoji)
    return prov.sort_values("forecast_date").reset_index(drop=True)


def build_actual_vs_forecast_series(
    hourly_actual_df: pd.DataFrame,
    hourly_forecast_df: pd.DataFrame,
    province_id: str,
    metric: str = "temperature_2m",
    actual_days: int = 3,
) -> pd.DataFrame:
    """Combine recent actual hourly readings with 7-day hourly forecasts for one province."""
    parts: list[pd.DataFrame] = []

    if (
        not hourly_actual_df.empty
        and "province_id" in hourly_actual_df.columns
        and metric in hourly_actual_df.columns
    ):
        act = hourly_actual_df[hourly_actual_df["province_id"] == province_id].copy()
        if not act.empty:
            act["timestamp"] = pd.to_datetime(act["observed_at"])
            max_act_ts = act["timestamp"].max()
            cutoff = max_act_ts - pd.Timedelta(days=actual_days)
            act = act[act["timestamp"] >= cutoff]
            parts.append(
                pd.DataFrame(
                    {
                        "timestamp": act["timestamp"],
                        "value": act[metric],
                        "series_type": "Thực đo",
                    }
                )
            )

    if (
        not hourly_forecast_df.empty
        and "province_id" in hourly_forecast_df.columns
        and metric in hourly_forecast_df.columns
    ):
        fc = hourly_forecast_df[hourly_forecast_df["province_id"] == province_id].copy()
        if not fc.empty:
            fc["timestamp"] = pd.to_datetime(fc["forecast_at"])
            parts.append(
                pd.DataFrame(
                    {
                        "timestamp": fc["timestamp"],
                        "value": fc[metric],
                        "series_type": "Dự báo",
                    }
                )
            )

    if not parts:
        return pd.DataFrame(columns=["timestamp", "value", "series_type"])

    combined = pd.concat(parts, ignore_index=True).dropna(subset=["value"])
    return combined.sort_values(["series_type", "timestamp"]).reset_index(drop=True)
