import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from pathlib import Path

st.set_page_config(
    page_title="Telecom & External Context BI Dashboard",
    page_icon="📡",
    layout="wide",
)

st.title("📡 Мониторинг качества сотовой сети и внешнего контекста (Москва)")
st.caption("Medallion Architecture: Bronze → Quarantine (23 DQ rules) → Silver → Gold | Команда №18")


@st.cache_data
def load_marts():
    kpi_path = Path("data/gold/mart_cell_kpi_hourly.parquet")
    towers_path = Path("data/gold/mart_tower_aggregates.parquet")
    dq_path = Path("data/gold/mart_dq_incidents.parquet")
    quar_path = Path("data/quarantine/telecom_quarantine.parquet")

    kpi = pd.read_parquet(kpi_path) if kpi_path.exists() else pd.DataFrame()
    towers = pd.read_parquet(towers_path) if towers_path.exists() else pd.DataFrame()
    dq = pd.read_parquet(dq_path) if dq_path.exists() else pd.DataFrame()
    quar = pd.read_parquet(quar_path) if quar_path.exists() else pd.DataFrame()
    return kpi, towers, dq, quar


kpi_df, towers_df, dq_df, quar_df = load_marts()

if kpi_df.empty:
    st.error("Витрины Gold не найдены в `data/gold/`. Сначала запустите `python -m src.run_pipeline`.")
    st.stop()

st.sidebar.header("Фильтры")
tower_ids = sorted(kpi_df["tower_id"].unique().tolist()) if "tower_id" in kpi_df.columns else []
if tower_ids:
    selected_towers = st.sidebar.multiselect("Базовые станции (tower_id)", options=tower_ids, default=tower_ids)
    filtered_kpi = kpi_df[kpi_df["tower_id"].isin(selected_towers)].copy()
else:
    filtered_kpi = kpi_df.copy()

# Верхние карточки KPI
col1, col2, col3, col4, col5 = st.columns(5)
col1.metric("Наблюдений (часов)", f"{len(filtered_kpi):,}")

dl_col = next((c for c in ["download_speed", "avg_download_speed"] if c in filtered_kpi.columns), None)
lat_col = next((c for c in ["latency", "avg_latency"] if c in filtered_kpi.columns), None)
cong_col = next((c for c in ["congestion", "is_congested", "congestion_rate"] if c in filtered_kpi.columns), None)

col2.metric("Средняя скорость DL", f"{filtered_kpi[dl_col].mean():.1f} Мбит/с" if dl_col else "N/A")
col3.metric("Средняя задержка (Latency)", f"{filtered_kpi[lat_col].mean():.1f} мс" if lat_col else "N/A")
col4.metric("Доля часов перегрузки", f"{filtered_kpi[cong_col].mean() * 100:.1f}%" if cong_col else "N/A")

inc_col = next((c for c in ["incidents_count", "incident_count", "failed_rows", "rejected_rows", "violations"] if c in dq_df.columns), None)
failed_rules = int((dq_df[inc_col] > 0).sum()) if (not dq_df.empty and inc_col) else 0
col5.metric("Правил DQ с инцидентами", f"{failed_rules} / {len(dq_df)}")

st.divider()

# Блок 1: Динамика скорости и задержки с внешним контекстом
st.subheader("1. Почасовая динамика KPI сети и внешний контекст (погода / новости / MOEX)")

time_col = next((c for c in ["hour_ts", "timestamp", "datetime"] if c in filtered_kpi.columns), None)
bad_w_col = next((c for c in ["is_bad_weather", "bad_weather_flag"] if c in filtered_kpi.columns), None)

if time_col and dl_col and lat_col:
    agg_dict = {dl_col: "mean", lat_col: "mean"}
    if bad_w_col:
        agg_dict[bad_w_col] = "max"

    hourly_agg = filtered_kpi.groupby(time_col, as_index=False).agg(agg_dict).sort_values(time_col)

    fig_ts = go.Figure()
    fig_ts.add_trace(
        go.Scatter(
            x=hourly_agg[time_col],
            y=hourly_agg[dl_col],
            name="Download Speed (Мбит/с)",
            line=dict(color="#1f77b4", width=2),
        )
    )
    fig_ts.add_trace(
        go.Scatter(
            x=hourly_agg[time_col],
            y=hourly_agg[lat_col],
            name="Latency (мс)",
            line=dict(color="#ff7f0e", width=1.8),
            yaxis="y2",
        )
    )

    if bad_w_col:
        bad_w = hourly_agg[hourly_agg[bad_w_col] == 1]
        if not bad_w.empty:
            fig_ts.add_trace(
                go.Scatter(
                    x=bad_w[time_col],
                    y=bad_w[lat_col],
                    mode="markers",
                    name="Плохая погода (Open-Meteo)",
                    marker=dict(color="#d62728", size=6, symbol="diamond"),
                    yaxis="y2",
                )
            )

    fig_ts.update_layout(
        height=380,
        margin=dict(l=20, r=20, t=30, b=20),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
        yaxis=dict(title="Скорость загрузки (Мбит/с)"),
        yaxis2=dict(title="Задержка (мс)", overlaying="y", side="right"),
    )
    st.plotly_chart(fig_ts, use_container_width=True)

# Блок 2: Профиль базовых станций и влияние погоды
c_left, c_right = st.columns(2)

with c_left:
    st.subheader("2. Профиль базовых станций (mart_tower_aggregates)")
    if not towers_df.empty and "tower_id" in towers_df.columns:
        rate_cols = [c for c in towers_df.columns if "congestion" in c or "rate" in c][:3]
        if not rate_cols:
            rate_cols = [c for c in towers_df.select_dtypes(include="number").columns if c != "tower_id"][:3]
        fig_towers = px.bar(
            towers_df,
            x="tower_id",
            y=rate_cols,
            barmode="group",
            labels={"value": "Значение метрики", "tower_id": "Вышка (tower_id)", "variable": "Показатель"},
            height=340,
        )
        fig_towers.update_layout(margin=dict(l=10, r=10, t=20, b=10))
        st.plotly_chart(fig_towers, use_container_width=True)

with c_right:
    st.subheader("3. Задержка сети по погодным категориям")
    w_cat_col = next((c for c in ["ext_weather_category", "weather_category", "weather_conditions"] if c in filtered_kpi.columns), None)
    if w_cat_col and lat_col:
        fig_box = px.box(
            filtered_kpi,
            x=w_cat_col,
            y=lat_col,
            color=w_cat_col,
            labels={w_cat_col: "Категория погоды", lat_col: "Задержка Latency (мс)"},
            height=340,
        )
        fig_box.update_layout(showlegend=False, margin=dict(l=10, r=10, t=20, b=10))
        st.plotly_chart(fig_box, use_container_width=True)

st.divider()

# Блок 3: Качество данных и карантин
st.subheader("4. Операционный контроль качества данных (gold.mart_dq_incidents & Quarantine)")

if not dq_df.empty:
    sort_cols = [c for c in [inc_col, "source_name", "rule_id"] if c and c in dq_df.columns]
    df_sorted = dq_df.sort_values(by=sort_cols, ascending=[False] + [True] * (len(sort_cols) - 1)) if sort_cols else dq_df
    st.dataframe(df_sorted, use_container_width=True, hide_index=True)

if not quar_df.empty:
    st.warning(f"В карантине телеметрии изолировано записей: {len(quar_df)}")
    st.dataframe(quar_df.head(10), use_container_width=True, hide_index=True)
