"""Interactive Streamlit dashboard for Vietnam Air Quality & Weather Gold Lakehouse."""

from __future__ import annotations

import pandas as pd
import plotly.express as px
import streamlit as st

from dashboard.data_loader import (
    compute_weather_correlations,
    get_aqi_category_distribution,
    get_hourly_pm25_profile,
    get_top_and_cleanest_cities,
    load_gold_from_minio,
    summarize_provinces,
)

st.set_page_config(
    page_title="Vietnam Air Quality & Weather Lakehouse",
    page_icon="🌤️",
    layout="wide",
)


@st.cache_data(ttl=300)
def get_cached_gold_data() -> dict[str, pd.DataFrame]:
    """Cache Gold Parquet tables from MinIO for 5 minutes."""
    return load_gold_from_minio()


def main() -> None:
    """Render the Streamlit Lakehouse analytics dashboard."""
    st.title("Vietnam Air Quality & Weather Data Lakehouse (Gold Layer)")
    st.caption(
        "Nguồn: Open-Meteo APIs (34 tỉnh/thành theo NQ 202/2025/QH15) "
        "→ MinIO Bronze → DuckDB Silver → dbt-duckdb Gold"
    )

    try:
        tables = get_cached_gold_data()
    except Exception as exc:  # noqa: BLE001
        st.error(
            "Không thể kết nối MinIO để đọc tầng Gold. "
            f"Hãy chắc chắn `docker compose up -d` đã chạy và `dbt build` đã hoàn tất.\n\n{exc}"
        )
        st.stop()

    provinces_df = tables["dim_provinces"]
    daily_df = tables["mart_daily_city_ranking"]
    hourly_df = tables["fct_air_weather_hourly"]

    if daily_df.empty or hourly_df.empty:
        st.warning("Tầng Gold chưa có dữ liệu. Hãy chạy pipeline ingestion + dbt build trước.")
        st.stop()

    min_date = min(daily_df["observed_date"])
    max_date = max(daily_df["observed_date"])
    all_regions = sorted(provinces_df["region"].unique().tolist())

    with st.sidebar:
        st.header("Bộ lọc dữ liệu")
        if st.button("Làm mới cache dữ liệu"):
            st.cache_data.clear()
            st.rerun()

        date_selection = st.date_input(
            "Khoảng ngày quan sát",
            value=(min_date, max_date),
            min_value=min_date,
            max_value=max_date,
        )
        if isinstance(date_selection, tuple) and len(date_selection) == 2:
            start_date, end_date = date_selection
        else:
            start_date = end_date = date_selection

        selected_regions = st.multiselect("Vùng miền", options=all_regions, default=all_regions)
        available_provinces = sorted(
            provinces_df[provinces_df["region"].isin(selected_regions)]["province_id"].tolist()
        )
        selected_provinces = st.multiselect(
            "Tỉnh / Thành phố (tùy chọn)",
            options=available_provinces,
            default=available_provinces,
        )

    filtered_daily = daily_df[
        (daily_df["observed_date"] >= start_date)
        & (daily_df["observed_date"] <= end_date)
        & (daily_df["region"].isin(selected_regions))
        & (daily_df["province_id"].isin(selected_provinces))
    ].copy()

    filtered_provinces = provinces_df[provinces_df["province_id"].isin(selected_provinces)].copy()
    filtered_hourly = hourly_df[
        (hourly_df["observed_date"] >= start_date)
        & (hourly_df["observed_date"] <= end_date)
        & (hourly_df["province_id"].isin(selected_provinces))
    ].copy()

    if filtered_daily.empty:
        st.info("Không có bản ghi nào khớp với bộ lọc hiện tại.")
        st.stop()

    province_summary = summarize_provinces(filtered_daily, filtered_provinces)
    most_polluted, cleanest = get_top_and_cleanest_cities(province_summary, top_n=10)
    hourly_profile = get_hourly_pm25_profile(filtered_hourly, filtered_provinces)
    aqi_dist = get_aqi_category_distribution(filtered_hourly)
    correlations = compute_weather_correlations(filtered_hourly)

    kpi1, kpi2, kpi3, kpi4 = st.columns(4)
    kpi1.metric("PM2.5 trung bình", f"{province_summary['avg_pm2_5'].mean():.2f} µg/m³")
    kpi2.metric("US AQI trung bình", f"{province_summary['avg_us_aqi'].mean():.1f}")
    top_city = most_polluted.iloc[0]
    kpi3.metric(
        "Ô nhiễm nhất",
        f"{top_city['province_name']}",
        f"{top_city['avg_pm2_5']:.1f} µg/m³",
    )
    kpi4.metric(
        "Nhiệt độ TB / Bản ghi",
        f"{province_summary['avg_temperature_2m'].mean():.1f} °C",
        f"{len(filtered_hourly):,} giờ",
    )

    st.divider()

    st.subheader("1. Bản đồ Chất lượng Không khí (US AQI & PM2.5) Việt Nam")
    fig_map = px.scatter_map(
        province_summary,
        lat="latitude",
        lon="longitude",
        color="avg_us_aqi",
        size="avg_pm2_5",
        hover_name="province_name",
        hover_data={
            "region": True,
            "avg_pm2_5": ":.2f",
            "avg_us_aqi": ":.1f",
            "avg_temperature_2m": ":.1f",
            "avg_wind_speed_10m": ":.2f",
            "latitude": False,
            "longitude": False,
        },
        color_continuous_scale="YlOrRd",
        size_max=28,
        zoom=4.6,
        center={"lat": 16.0, "lon": 106.5},
        map_style="open-street-map",
        labels={"avg_us_aqi": "US AQI TB", "avg_pm2_5": "PM2.5 TB"},
    )
    fig_map.update_layout(margin={"r": 0, "t": 10, "l": 0, "b": 0}, height=480)
    st.plotly_chart(fig_map, width="stretch")

    st.subheader("2. Top 10 Tỉnh/Thành Ô nhiễm nhất & Sạch nhất (PM2.5)")
    col_left, col_right = st.columns(2)
    with col_left:
        fig_dirty = px.bar(
            most_polluted.sort_values("avg_pm2_5", ascending=True),
            x="avg_pm2_5",
            y="province_name",
            color="region",
            orientation="h",
            title="Top 10 PM2.5 cao nhất (µg/m³)",
            labels={"avg_pm2_5": "PM2.5 TB (µg/m³)", "province_name": "Tỉnh/Thành"},
        )
        st.plotly_chart(fig_dirty, width="stretch")

    with col_right:
        fig_clean = px.bar(
            cleanest.sort_values("avg_pm2_5", ascending=False),
            x="avg_pm2_5",
            y="province_name",
            color="region",
            orientation="h",
            title="Top 10 PM2.5 thấp nhất (µg/m³)",
            labels={"avg_pm2_5": "PM2.5 TB (µg/m³)", "province_name": "Tỉnh/Thành"},
        )
        st.plotly_chart(fig_clean, width="stretch")

    st.subheader("3. Biến thiên PM2.5 theo Khung giờ trong ngày & Xu hướng theo ngày")
    col_h, col_d = st.columns(2)
    with col_h:
        fig_hourly = px.line(
            hourly_profile,
            x="observed_hour",
            y="avg_pm2_5",
            color="region",
            markers=True,
            title="Diễn biến PM2.5 trung bình theo giờ (0h–23h)",
            labels={"observed_hour": "Giờ (ICT)", "avg_pm2_5": "PM2.5 TB (µg/m³)"},
        )
        st.plotly_chart(fig_hourly, width="stretch")

    with col_d:
        daily_region = (
            filtered_daily.groupby(["observed_date", "region"], as_index=False)["avg_pm2_5"]
            .mean()
            .round(2)
        )
        fig_daily = px.line(
            daily_region,
            x="observed_date",
            y="avg_pm2_5",
            color="region",
            markers=True,
            title="Xu hướng PM2.5 trung bình theo ngày",
            labels={"observed_date": "Ngày", "avg_pm2_5": "PM2.5 TB (µg/m³)"},
        )
        st.plotly_chart(fig_daily, width="stretch")

    st.subheader("4. Phân bố mức độ AQI & So sánh Vùng miền")
    hourly_with_region = filtered_hourly.merge(
        filtered_provinces[["province_id", "province_name", "region"]],
        on="province_id",
        how="left",
    )
    col_aqi, col_box = st.columns(2)
    with col_aqi:
        if not aqi_dist.empty:
            fig_aqi = px.pie(
                aqi_dist,
                names="aqi_category_en",
                values="hours_count",
                hole=0.45,
                title="Tỷ trọng khung giờ theo phân loại US EPA AQI",
            )
            st.plotly_chart(fig_aqi, width="stretch")
    with col_box:
        fig_box = px.box(
            hourly_with_region.dropna(subset=["pm2_5"]),
            x="region",
            y="pm2_5",
            color="region",
            title="Phân phối PM2.5 theo 4 vùng miền (µg/m³)",
            labels={"region": "Vùng miền", "pm2_5": "PM2.5 (µg/m³)"},
        )
        st.plotly_chart(fig_box, width="stretch")

    st.subheader("5. Tương quan Tốc độ gió / Lượng mưa với Bụi mịn PM2.5")
    c1, c2 = st.columns(2)
    wind_corr = correlations["wind_vs_pm25"]
    precip_corr = correlations["precip_vs_pm25"]
    c1.metric(
        "Hệ số tương quan Pearson (Gió vs PM2.5)",
        f"{wind_corr:+.3f}" if wind_corr is not None else "N/A",
    )
    c2.metric(
        "Hệ số tương quan Pearson (Mưa vs PM2.5)",
        f"{precip_corr:+.3f}" if precip_corr is not None else "N/A",
    )

    fig_corr = px.scatter(
        hourly_with_region.dropna(subset=["wind_speed_10m", "pm2_5"]),
        x="wind_speed_10m",
        y="pm2_5",
        color="region",
        hover_data=["province_name", "observed_at", "precipitation"],
        opacity=0.6,
        title="Tốc độ gió (km/h) vs Nồng độ PM2.5 (µg/m³) theo giờ",
        labels={"wind_speed_10m": "Tốc độ gió (km/h)", "pm2_5": "PM2.5 (µg/m³)"},
    )
    st.plotly_chart(fig_corr, width="stretch")

    with st.expander("Xem bảng dữ liệu Gold (`mart_daily_city_ranking`) & Tải CSV"):
        st.dataframe(filtered_daily, width="stretch")
        csv_bytes = filtered_daily.to_csv(index=False).encode("utf-8")
        st.download_button(
            label="Tải xuống CSV",
            data=csv_bytes,
            file_name="mart_daily_city_ranking.csv",
            mime="text/csv",
        )


if __name__ == "__main__":
    main()
