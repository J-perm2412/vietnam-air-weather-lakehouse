"""Interactive Streamlit dashboard for Vietnam Air Quality & Weather Gold Lakehouse."""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

_PROJECT_ROOT = str(Path(__file__).resolve().parents[1])
if _PROJECT_ROOT not in sys.path:
    sys.path.insert(0, _PROJECT_ROOT)

from dashboard.data_loader import (
    build_actual_vs_forecast_series,
    build_city_radar_data,
    build_pollution_wind_rose,
    build_province_hour_heatmap,
    compute_weather_correlations,
    get_aqi_category_distribution,
    get_hourly_pm25_profile,
    get_province_7d_forecast,
    get_top_and_cleanest_cities,
    load_gold_from_minio,
    summarize_comfort_and_muggy,
    summarize_provinces,
    summarize_regional_temperature,
    summarize_weather_conditions,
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


def _render_overview_tab(
    province_summary: pd.DataFrame,
    most_polluted: pd.DataFrame,
    cleanest: pd.DataFrame,
    aqi_dist: pd.DataFrame,
    hourly_with_region: pd.DataFrame,
) -> None:
    st.subheader("Bản đồ Chất lượng Không khí (US AQI & PM2.5) Việt Nam")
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

    st.subheader("Top 10 Tỉnh/Thành Ô nhiễm nhất & Sạch nhất (PM2.5)")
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

    st.subheader("Phân bố mức độ AQI & So sánh Vùng miền")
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
        box_df = hourly_with_region.dropna(subset=["pm2_5"])
        if not box_df.empty:
            fig_box = px.box(
                box_df,
                x="region",
                y="pm2_5",
                color="region",
                title="Phân phối PM2.5 theo 4 vùng miền (µg/m³)",
                labels={"region": "Vùng miền", "pm2_5": "PM2.5 (µg/m³)"},
            )
            st.plotly_chart(fig_box, width="stretch")


def _render_peak_hours_tab(
    filtered_hourly: pd.DataFrame,
    filtered_provinces: pd.DataFrame,
    filtered_daily: pd.DataFrame,
    hourly_profile: pd.DataFrame,
) -> None:
    st.subheader("Heatmap Ô nhiễm theo Tỉnh × Khung giờ (0h–23h)")
    metric_choice = st.radio(
        "Chỉ số hiển thị trên Heatmap",
        options=["pm2_5", "us_aqi"],
        format_func=lambda m: "PM2.5 (µg/m³)" if m == "pm2_5" else "US AQI",
        horizontal=True,
    )
    heatmap_df = build_province_hour_heatmap(filtered_hourly, filtered_provinces, metric=metric_choice)
    if not heatmap_df.empty:
        fig_heat = px.imshow(
            heatmap_df,
            color_continuous_scale="YlOrRd",
            aspect="auto",
            labels={
                "x": "Giờ trong ngày (ICT)",
                "y": "Tỉnh / Thành phố",
                "color": "PM2.5 (µg/m³)" if metric_choice == "pm2_5" else "US AQI",
            },
            title="Cường độ ô nhiễm theo khung giờ (sắp xếp từ tỉnh cao nhất xuống thấp nhất)",
        )
        fig_heat.update_layout(height=max(420, min(900, 24 * len(heatmap_df))))
        st.plotly_chart(fig_heat, width="stretch")

    st.subheader("Diễn biến theo Khung giờ & Xu hướng theo Ngày")
    col_h, col_d = st.columns(2)
    with col_h:
        hourly_clean = hourly_profile.dropna(subset=["avg_pm2_5"])
        if not hourly_clean.empty:
            fig_hourly = px.line(
                hourly_clean,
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
            .dropna(subset=["avg_pm2_5"])
        )
        if not daily_region.empty:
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


def _render_city_comparison_tab(
    filtered_hourly: pd.DataFrame,
    filtered_provinces: pd.DataFrame,
    province_summary: pd.DataFrame,
) -> None:
    st.subheader("So sánh đối đầu 2–4 Tỉnh / Thành phố")
    prov_options = province_summary["province_id"].tolist()
    name_lookup = (
        filtered_provinces.set_index("province_id")["province_name"].to_dict()
        if not filtered_provinces.empty
        else {}
    )
    preferred = [pid for pid in ["HN", "HCM", "DN", "LD"] if pid in prov_options]
    if len(preferred) < 2:
        preferred = prov_options[: min(3, len(prov_options))]

    col_sel1, col_sel2 = st.columns([2, 1])
    with col_sel1:
        compare_ids = st.multiselect(
            "Chọn 2–4 tỉnh/thành để so sánh",
            options=prov_options,
            default=preferred,
            max_selections=4,
            format_func=lambda pid: f"{name_lookup.get(pid, pid)} ({pid})",
        )
    with col_sel2:
        metric_labels = {
            "pm2_5": "PM2.5 (µg/m³)",
            "us_aqi": "US AQI",
            "temperature_2m": "Nhiệt độ (°C)",
            "apparent_temperature": "Nhiệt độ cảm nhận (°C)",
            "uv_index": "Chỉ số UV",
            "outdoor_activity_score": "Điểm ngoài trời (0–100)",
            "pm25_rolling_24h": "PM2.5 TB trượt 24h (µg/m³)",
        }
        available_trend_metrics = [
            m
            for m in metric_labels
            if m in filtered_hourly.columns and filtered_hourly[m].notna().any()
        ]
        if not available_trend_metrics:
            available_trend_metrics = ["pm2_5", "us_aqi", "temperature_2m"]
        trend_metric = st.selectbox(
            "Chỉ số đường xu hướng theo giờ",
            options=available_trend_metrics,
            format_func=lambda m: metric_labels[m],
        )

    if len(compare_ids) < 2:
        st.info("Hãy chọn ít nhất 2 tỉnh/thành phố để hiển thị biểu đồ so sánh.")
        return

    radar_df = build_city_radar_data(filtered_hourly, filtered_provinces, compare_ids)
    col_radar, col_trend = st.columns(2)
    with col_radar:
        if not radar_df.empty:
            fig_radar = go.Figure()
            for pid in compare_ids:
                sub = radar_df[radar_df["province_id"] == pid]
                if sub.empty:
                    continue
                pname = str(sub["province_name"].iloc[0])
                theta = sub["metric_label"].tolist()
                r_vals = sub["normalized_score"].tolist()
                raw_vals = sub["raw_value"].tolist()
                fig_radar.add_trace(
                    go.Scatterpolar(
                        r=[*r_vals, r_vals[0]],
                        theta=[*theta, theta[0]],
                        customdata=[*raw_vals, raw_vals[0]],
                        fill="toself",
                        opacity=0.6,
                        name=pname,
                        hovertemplate=(
                            f"<b>{pname}</b><br>%{{theta}}: "
                            "%{customdata:.2f} (Chuẩn hóa: %{r:.1f}/100)<extra></extra>"
                        ),
                    )
                )
            fig_radar.update_layout(
                polar={"radialaxis": {"visible": True, "range": [0, 100]}},
                title="Hồ sơ đa chỉ số (Chuẩn hóa 0–100 theo mức cao nhất)",
                height=460,
            )
            st.plotly_chart(fig_radar, width="stretch")

    with col_trend:
        city_hourly = (
            filtered_hourly[filtered_hourly["province_id"].isin(compare_ids)]
            .merge(
                filtered_provinces[["province_id", "province_name"]],
                on="province_id",
                how="left",
            )
            .dropna(subset=[trend_metric])
            .sort_values("observed_at")
        )
        if not city_hourly.empty:
            fig_city_line = px.line(
                city_hourly,
                x="observed_at",
                y=trend_metric,
                color="province_name",
                title="So sánh diễn biến theo giờ giữa các tỉnh đã chọn",
                labels={"observed_at": "Thời gian (ICT)", "province_name": "Tỉnh/Thành"},
            )
            fig_city_line.update_layout(height=460)
            st.plotly_chart(fig_city_line, width="stretch")

    compare_cols = [
        "province_id",
        "province_name",
        "region",
        "avg_pm2_5",
        "max_pm2_5",
        "avg_us_aqi",
        "avg_temperature_2m",
        "avg_apparent_temperature",
        "avg_outdoor_score",
        "avg_wind_speed_10m",
        "total_precipitation",
    ]
    compare_table = province_summary[province_summary["province_id"].isin(compare_ids)][
        [col for col in compare_cols if col in province_summary.columns]
    ]
    st.dataframe(compare_table, width="stretch")


def _render_weather_tab(
    filtered_hourly: pd.DataFrame,
    filtered_provinces: pd.DataFrame,
    hourly_with_region: pd.DataFrame,
    correlations: dict[str, float | None],
) -> None:
    st.subheader("Phân tích Trạng thái Thời tiết (WMO Weather Code) & Bụi mịn")
    weather_summary = summarize_weather_conditions(filtered_hourly)
    col_w1, col_w2 = st.columns(2)
    with col_w1:
        if not weather_summary.empty:
            fig_w_freq = px.bar(
                weather_summary.sort_values("hours_count", ascending=True),
                x="hours_count",
                y="weather_label",
                orientation="h",
                text="share_pct",
                title="Tần suất xuất hiện các kiểu thời tiết (giờ)",
                labels={"hours_count": "Số giờ", "weather_label": "Trạng thái thời tiết"},
            )
            fig_w_freq.update_traces(texttemplate="%{text}%", textposition="outside")
            st.plotly_chart(fig_w_freq, width="stretch")

    with col_w2:
        if not weather_summary.empty:
            fig_w_pm = px.bar(
                weather_summary.sort_values("avg_pm2_5", ascending=True),
                x="avg_pm2_5",
                y="weather_label",
                orientation="h",
                color="avg_pm2_5",
                color_continuous_scale="YlOrRd",
                title="PM2.5 trung bình theo từng kiểu thời tiết (µg/m³)",
                labels={"avg_pm2_5": "PM2.5 TB (µg/m³)", "weather_label": "Trạng thái thời tiết"},
            )
            st.plotly_chart(fig_w_pm, width="stretch")

    st.subheader("Biên độ Nhiệt độ & Độ ẩm theo 4 Vùng miền")
    regional_temp = summarize_regional_temperature(filtered_hourly, filtered_provinces)
    if not regional_temp.empty:
        col_t1, col_t2 = st.columns(2)
        with col_t1:
            temp_melted = regional_temp.melt(
                id_vars="region",
                value_vars=["min_temp", "avg_temp", "max_temp"],
                var_name="Chỉ số",
                value_name="Nhiệt độ (°C)",
            )
            fig_temp = px.bar(
                temp_melted,
                x="region",
                y="Nhiệt độ (°C)",
                color="Chỉ số",
                barmode="group",
                title="Nhiệt độ Min / Trung bình / Max theo vùng miền (°C)",
                labels={"region": "Vùng miền"},
            )
            st.plotly_chart(fig_temp, width="stretch")

        with col_t2:
            st.dataframe(regional_temp, width="stretch")

    st.subheader("Hoa gió Ô nhiễm (Pollution Wind Rose)")
    wind_prov_options = ["ALL", *sorted(filtered_provinces["province_id"].unique().tolist())]
    wind_name_map = filtered_provinces.set_index("province_id")["province_name"].to_dict()
    selected_wind_pid = st.selectbox(
        "Chọn phạm vi phân tích hướng gió & bụi mịn",
        options=wind_prov_options,
        format_func=lambda pid: "Toàn quốc" if pid == "ALL" else f"{wind_name_map.get(pid, pid)}",
    )
    wind_rose_df = build_pollution_wind_rose(filtered_hourly, province_id=selected_wind_pid)
    if not wind_rose_df.empty:
        col_wr1, col_wr2 = st.columns([3, 2])
        with col_wr1:
            fig_rose = px.bar_polar(
                wind_rose_df,
                r="hours_count",
                theta="wind_compass_dir",
                color="avg_pm2_5",
                color_continuous_scale="YlOrRd",
                title="Tần suất hướng gió (số giờ) & Nồng độ PM2.5 trung bình",
                labels={
                    "hours_count": "Số giờ",
                    "wind_compass_dir": "Hướng gió",
                    "avg_pm2_5": "PM2.5 TB (µg/m³)",
                },
            )
            st.plotly_chart(fig_rose, width="stretch")
        with col_wr2:
            st.dataframe(wind_rose_df, width="stretch")
    else:
        st.info(
            "Chưa có dữ liệu hướng gió (`wind_direction_10m`). "
            "Hãy chạy lại ingestion & dbt build để kích hoạt Hoa gió Ô nhiễm."
        )

    st.subheader("Nhiệt độ thực vs Cảm nhận, Nồm ẩm & Nguồn gốc bụi (PM2.5/PM10)")
    comfort_df = summarize_comfort_and_muggy(filtered_hourly, filtered_provinces)
    if not comfort_df.empty and comfort_df["avg_apparent_temp"].notna().any():
        col_cm1, col_cm2 = st.columns(2)
        with col_cm1:
            comfort_melted = comfort_df.melt(
                id_vars="region",
                value_vars=["avg_temp", "avg_apparent_temp"],
                var_name="Loại nhiệt độ",
                value_name="Nhiệt độ (°C)",
            )
            comfort_melted["Loại nhiệt độ"] = comfort_melted["Loại nhiệt độ"].map(
                {"avg_temp": "Nhiệt độ thực", "avg_apparent_temp": "Nhiệt độ cảm nhận"}
            )
            fig_comfort = px.bar(
                comfort_melted,
                x="region",
                y="Nhiệt độ (°C)",
                color="Loại nhiệt độ",
                barmode="group",
                title="So sánh Nhiệt độ thực & Cảm nhận trung bình theo vùng",
                labels={"region": "Vùng miền"},
            )
            st.plotly_chart(fig_comfort, width="stretch")
        with col_cm2:
            st.dataframe(comfort_df, width="stretch")
    else:
        st.info("Chưa có đủ dữ liệu `apparent_temperature` / `dew_point_2m` trong tầng Gold.")

    st.subheader("Tương quan Khí tượng với Bụi mịn PM2.5 & Ozone")
    c1, c2, c3, c4 = st.columns(4)
    wind_corr = correlations["wind_vs_pm25"]
    precip_corr = correlations["precip_vs_pm25"]
    pressure_corr = correlations.get("pressure_vs_pm25")
    uv_ozone_corr = correlations.get("uv_vs_ozone")
    c1.metric(
        "Gió vs PM2.5",
        f"{wind_corr:+.3f}" if wind_corr is not None else "N/A",
    )
    c2.metric(
        "Mưa vs PM2.5",
        f"{precip_corr:+.3f}" if precip_corr is not None else "N/A",
    )
    c3.metric(
        "Áp suất vs PM2.5",
        f"{pressure_corr:+.3f}" if pressure_corr is not None else "N/A",
    )
    c4.metric(
        "UV vs Ozone (O₃)",
        f"{uv_ozone_corr:+.3f}" if uv_ozone_corr is not None else "N/A",
    )

    scatter_df = hourly_with_region.dropna(subset=["wind_speed_10m", "pm2_5"])
    if not scatter_df.empty:
        fig_corr = px.scatter(
            scatter_df,
            x="wind_speed_10m",
            y="pm2_5",
            color="region",
            hover_data=["province_name", "observed_at", "precipitation"],
            opacity=0.6,
            title="Tốc độ gió (km/h) vs Nồng độ PM2.5 (µg/m³) theo giờ",
            labels={"wind_speed_10m": "Tốc độ gió (km/h)", "pm2_5": "PM2.5 (µg/m³)"},
        )
        st.plotly_chart(fig_corr, width="stretch")


def _render_forecast_tab(
    provinces_df: pd.DataFrame,
    hourly_actual_df: pd.DataFrame,
    hourly_forecast_df: pd.DataFrame,
    forecast_7d_df: pd.DataFrame,
    accuracy_df: pd.DataFrame,
) -> None:
    if forecast_7d_df.empty or hourly_forecast_df.empty:
        st.info(
            "Chưa có dữ liệu dự báo tầng Gold. Hãy chạy:\n\n"
            "`python -m ingestion.load_forecast` → "
            "`python -m processing.forecast_to_silver` → `dbt build`"
        )
        return

    issued_date = forecast_7d_df["issued_date"].max()
    if "issued_date" in forecast_7d_df.columns and pd.notna(issued_date):
        forecast_7d_df = forecast_7d_df[forecast_7d_df["issued_date"] == issued_date].copy()
    if "issued_date" in hourly_forecast_df.columns and pd.notna(issued_date):
        hourly_forecast_df = hourly_forecast_df[
            hourly_forecast_df["issued_date"] == issued_date
        ].copy()
    st.subheader(f"Dự báo Thời tiết 7 ngày & AQI 5 ngày tới (Phát hành: {issued_date})")

    prov_ids = sorted(forecast_7d_df["province_id"].unique().tolist())
    name_map = provinces_df.set_index("province_id")["province_name"].to_dict()
    default_idx = prov_ids.index("HN") if "HN" in prov_ids else 0
    selected_pid = st.selectbox(
        "Chọn Tỉnh / Thành phố xem chi tiết dự báo",
        options=prov_ids,
        index=default_idx,
        format_func=lambda pid: f"{name_map.get(pid, pid)} ({pid})",
    )

    prov_7d = get_province_7d_forecast(forecast_7d_df, selected_pid)
    if not prov_7d.empty:
        cols = st.columns(len(prov_7d))
        for col, (_, row) in zip(cols, prov_7d.iterrows(), strict=True):
            with col:
                day_label = pd.Timestamp(row["forecast_date"]).strftime("%d/%m")
                st.markdown(f"**{day_label}** {row['weather_emoji']}")
                st.caption(str(row["weather_label"]))
                st.metric(
                    "Nhiệt độ",
                    f"{row['max_temperature_2m']:.0f}°C",
                    f"Min {row['min_temperature_2m']:.0f}°C",
                    delta_color="off",
                )
                prob = row["max_precipitation_probability"]
                prob_str = f"{prob:.0f}%" if pd.notna(prob) else "N/A"
                st.caption(f"💧 Mưa: {prob_str} ({row['total_precipitation']:.1f}mm)")
                if "max_uv_index" in row.index and pd.notna(row["max_uv_index"]):
                    st.caption(f"☀️ UV max: {row['max_uv_index']:.1f}")
                alert = row.get("weather_alert")
                if pd.notna(alert) and str(alert) != "Normal":
                    st.warning(str(alert))

    prov_fc_hourly = hourly_forecast_df[
        hourly_forecast_df["province_id"] == selected_pid
    ].sort_values("forecast_at")

    col_c1, col_c2 = st.columns(2)
    with col_c1:
        temp_series = build_actual_vs_forecast_series(
            hourly_actual_df,
            hourly_forecast_df,
            selected_pid,
            metric="temperature_2m",
            actual_days=3,
        )
        if not temp_series.empty:
            fig_temp_fc = px.line(
                temp_series,
                x="timestamp",
                y="value",
                color="series_type",
                line_dash="series_type",
                title=f"Nhiệt độ Thực đo vs Dự báo — {name_map.get(selected_pid, selected_pid)}",
                labels={"timestamp": "Thời gian", "value": "Nhiệt độ (°C)", "series_type": "Nguồn"},
            )
            st.plotly_chart(fig_temp_fc, width="stretch")

    with col_c2:
        if not prov_fc_hourly.empty:
            fig_rain = px.bar(
                prov_fc_hourly,
                x="forecast_at",
                y="precipitation_probability",
                color="precipitation",
                color_continuous_scale="Blues",
                title="Xác suất mưa (%) & Lượng mưa (mm) theo giờ (7 ngày)",
                labels={
                    "forecast_at": "Thời gian dự báo",
                    "precipitation_probability": "Xác suất mưa (%)",
                    "precipitation": "Mưa (mm)",
                },
            )
            st.plotly_chart(fig_rain, width="stretch")

    aqi_fc_only = prov_fc_hourly.dropna(subset=["pm2_5", "us_aqi"])
    if not aqi_fc_only.empty:
        col_a1, col_a2 = st.columns(2)
        with col_a1:
            fig_pm_fc = px.line(
                aqi_fc_only,
                x="forecast_at",
                y="pm2_5",
                markers=False,
                title="Dự báo bụi mịn PM2.5 (5 ngày tới)",
                labels={"forecast_at": "Thời gian", "pm2_5": "PM2.5 (µg/m³)"},
            )
            st.plotly_chart(fig_pm_fc, width="stretch")
        with col_a2:
            fig_aqi_fc = px.line(
                aqi_fc_only,
                x="forecast_at",
                y="us_aqi",
                title="Dự báo chỉ số US AQI (5 ngày tới)",
                labels={"forecast_at": "Thời gian", "us_aqi": "US AQI"},
            )
            st.plotly_chart(fig_aqi_fc, width="stretch")

    st.subheader("Bản đồ Dự báo 34 Tỉnh / Thành phố")
    forecast_dates = sorted(forecast_7d_df["forecast_date"].unique().tolist())
    default_day_idx = 1 if len(forecast_dates) > 1 else 0
    c_m1, c_m2 = st.columns(2)
    with c_m1:
        selected_fc_day = st.selectbox(
            "Chọn ngày dự báo trên bản đồ",
            options=forecast_dates,
            index=default_day_idx,
        )
    with c_m2:
        fc_map_labels = {
            "max_temperature_2m": "Nhiệt độ Max (°C)",
            "max_apparent_temperature": "Nhiệt độ cảm nhận Max (°C)",
            "max_precipitation_probability": "Xác suất mưa Max (%)",
            "avg_us_aqi": "US AQI trung bình",
            "max_uv_index": "Chỉ số UV Max",
        }
        available_fc_map_metrics = [
            m
            for m in fc_map_labels
            if m in forecast_7d_df.columns and forecast_7d_df[m].notna().any()
        ]
        if not available_fc_map_metrics:
            available_fc_map_metrics = [
                "max_temperature_2m",
                "max_precipitation_probability",
                "avg_us_aqi",
            ]
        map_metric = st.selectbox(
            "Chỉ số hiển thị",
            options=available_fc_map_metrics,
            format_func=lambda m: fc_map_labels[m],
        )

    day_map_df = (
        forecast_7d_df[forecast_7d_df["forecast_date"] == selected_fc_day]
        .merge(
            provinces_df[["province_id", "latitude", "longitude"]].drop_duplicates("province_id"),
            on="province_id",
            how="left",
        )
        .dropna(subset=[map_metric, "max_temperature_2m", "latitude", "longitude"])
        .copy()
    )
    if not day_map_df.empty:
        day_map_df["marker_size"] = day_map_df["max_temperature_2m"].clip(lower=1.0)
        fig_fc_map = px.scatter_map(
            day_map_df,
            lat="latitude",
            lon="longitude",
            color=map_metric,
            size="marker_size",
            hover_name="province_name",
            hover_data={
                "region": True,
                "min_temperature_2m": ":.1f",
                "max_temperature_2m": ":.1f",
                "max_precipitation_probability": ":.0f",
                "total_precipitation": ":.1f",
                "weather_alert": True,
                "marker_size": False,
                "latitude": False,
                "longitude": False,
            },
            color_continuous_scale="Turbo" if map_metric == "max_temperature_2m" else "YlGnBu",
            size_max=26,
            zoom=4.6,
            center={"lat": 16.0, "lon": 106.5},
            map_style="open-street-map",
        )
        fig_fc_map.update_layout(margin={"r": 0, "t": 10, "l": 0, "b": 0}, height=460)
        st.plotly_chart(fig_fc_map, width="stretch")

    with st.expander("Đánh giá Độ chính xác Dự báo vs Thực đo (`mart_forecast_accuracy`)"):
        if accuracy_df.empty:
            st.info(
                "Chưa có ngày nào trùng khớp giữa dữ liệu dự báo và thực đo. "
                "Bảng MAE / RMSE sẽ tự động xuất hiện sau khi các ngày dự báo có dữ liệu thực đo."
            )
        else:
            m1, m2, m3 = st.columns(3)
            m1.metric("Temp MAE trung bình", f"{accuracy_df['temp_mae'].mean():.2f} °C")
            m2.metric("Temp RMSE trung bình", f"{accuracy_df['temp_rmse'].mean():.2f} °C")
            m3.metric("PM2.5 MAE trung bình", f"{accuracy_df['pm25_mae'].mean():.2f} µg/m³")
            st.dataframe(accuracy_df, width="stretch")


def main() -> None:
    """Render the 5-Tab Streamlit Lakehouse analytics & forecast dashboard."""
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
        if isinstance(date_selection, tuple):
            if len(date_selection) == 2:
                start_date, end_date = date_selection
            elif len(date_selection) == 1:
                start_date = end_date = date_selection[0]
            else:
                start_date, end_date = min_date, max_date
        else:
            start_date = end_date = date_selection

        selected_regions = st.multiselect("Vùng miền", options=all_regions, default=all_regions)
        available_provinces = sorted(
            provinces_df[provinces_df["region"].isin(selected_regions)]["province_id"].tolist()
        )
        sidebar_name_map = provinces_df.set_index("province_id")["province_name"].to_dict()
        selected_provinces = st.multiselect(
            "Tỉnh / Thành phố (tùy chọn)",
            options=available_provinces,
            default=available_provinces,
            format_func=lambda pid: f"{sidebar_name_map.get(pid, pid)} ({pid})",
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
    hourly_with_region = filtered_hourly.merge(
        filtered_provinces[["province_id", "province_name", "region"]],
        on="province_id",
        how="left",
    )

    has_outdoor_score = (
        "avg_outdoor_score" in province_summary.columns
        and province_summary["avg_outdoor_score"].notna().any()
    )
    if has_outdoor_score:
        kpi1, kpi2, kpi3, kpi4, kpi5 = st.columns(5)
    else:
        kpi1, kpi2, kpi3, kpi4 = st.columns(4)
        kpi5 = None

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
    if kpi5 is not None:
        kpi5.metric(
            "Điểm ngoài trời TB",
            f"{province_summary['avg_outdoor_score'].mean():.1f}/100",
        )

    tab1, tab2, tab3, tab4, tab5 = st.tabs(
        [
            "🗺️ Tổng quan & Bản đồ",
            "🕒 Giờ cao điểm & Xu hướng",
            "⚔️ So sánh Tỉnh/Thành",
            "🌦️ Thời tiết & Tương quan",
            "🔮 Dự báo 7 ngày",
        ]
    )

    with tab1:
        _render_overview_tab(
            province_summary, most_polluted, cleanest, aqi_dist, hourly_with_region
        )
    with tab2:
        _render_peak_hours_tab(
            filtered_hourly, filtered_provinces, filtered_daily, hourly_profile
        )
    with tab3:
        _render_city_comparison_tab(filtered_hourly, filtered_provinces, province_summary)
    with tab4:
        _render_weather_tab(
            filtered_hourly, filtered_provinces, hourly_with_region, correlations
        )
    with tab5:
        _render_forecast_tab(
            provinces_df,
            hourly_df,
            tables.get("fct_weather_forecast_hourly", pd.DataFrame()),
            tables.get("mart_forecast_7d_summary", pd.DataFrame()),
            tables.get("mart_forecast_accuracy", pd.DataFrame()),
        )

    with st.expander("Xem bảng dữ liệu Gold (`mart_daily_city_ranking`) & Tải CSV"):
        st.dataframe(filtered_daily, width="stretch")
        csv_bytes = filtered_daily.to_csv(index=False).encode("utf-8-sig")
        st.download_button(
            label="Tải xuống CSV",
            data=csv_bytes,
            file_name="mart_daily_city_ranking.csv",
            mime="text/csv",
        )


if __name__ == "__main__":
    main()
