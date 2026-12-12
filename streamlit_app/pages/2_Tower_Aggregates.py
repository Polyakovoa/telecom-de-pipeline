from pathlib import Path

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

st.set_page_config(page_title="Агрегаты по вышкам", layout="wide")
st.title("Витрина mart_tower_aggregates")

DATA_PATH = Path("data/gold/mart_tower_aggregates.parquet")


@st.cache_data
def load_mart(path: str) -> pd.DataFrame:
    return pd.read_parquet(path)


if not DATA_PATH.exists():
    st.error(
        f"Файл {DATA_PATH} не найден. Сначала соберите витрины: "
        "`python3 src/marts/mart_cell_kpi_hourly.py && python3 src/marts/mart_tower_aggregates.py`"
    )
    st.stop()

df = load_mart(str(DATA_PATH))
df["tower_id"] = df["tower_id"].astype(str)

# --- Сводные метрики ---
c1, c2, c3, c4 = st.columns(4)
c1.metric("Вышек", len(df))
c2.metric("Средняя доступность", f"{df['availability_share'].mean():.1%}")
c3.metric("Средняя нагрузка, абон.", f"{df['users_mean'].mean():.0f}")
c4.metric("Пиковая нагрузка, абон.", int(df["users_max"].max()))

# --- Bar charts: нагрузка по вышкам ---
st.subheader("Нагрузка по вышкам")

col_l, col_r = st.columns(2)

with col_l:
    fig_mean = go.Figure(
        go.Bar(
            x=df["tower_id"], y=df["users_mean"],
            name="средняя", marker_color="#1f77b4",
            text=df["users_mean"].round(0), textposition="outside",
        )
    )
    fig_mean.add_trace(
        go.Bar(
            x=df["tower_id"], y=df["users_p95"],
            name="p95", marker_color="#ff7f0e",
            text=df["users_p95"].round(0), textposition="outside",
        )
    )
    fig_mean.update_layout(
        barmode="group", height=380,
        title="Средняя и p95 нагрузка (абоненты)",
        xaxis_title="tower_id", yaxis_title="абоненты",
    )
    st.plotly_chart(fig_mean, use_container_width=True)

with col_r:
    fig_mm = go.Figure(
        go.Bar(
            x=df["tower_id"], y=df["users_max"],
            name="максимум", marker_color="#d62728",
            text=df["users_max"], textposition="outside",
        )
    )
    fig_mm.add_trace(
        go.Bar(
            x=df["tower_id"], y=df["users_min"],
            name="минимум", marker_color="#2ca02c",
            text=df["users_min"], textposition="outside",
        )
    )
    fig_mm.update_layout(
        barmode="group", height=380,
        title="Максимальная и минимальная нагрузка (абоненты)",
        xaxis_title="tower_id", yaxis_title="абоненты",
    )
    st.plotly_chart(fig_mm, use_container_width=True)

fig_deg = go.Figure(
    go.Bar(
        x=df["tower_id"], y=df["degradation_share"] * 100,
        name="деградация", marker_color="#d62728",
        text=(df["degradation_share"] * 100).round(1), textposition="outside",
    )
)
fig_deg.add_trace(
    go.Bar(
        x=df["tower_id"], y=df["congestion_share"] * 100,
        name="перегрузка", marker_color="#ff7f0e",
        text=(df["congestion_share"] * 100).round(1), textposition="outside",
    )
)
fig_deg.update_layout(
    barmode="group", height=360,
    title="Доля часов деградации и перегрузки, %",
    xaxis_title="tower_id", yaxis_title="% часов",
)
st.plotly_chart(fig_deg, use_container_width=True)

# --- Корреляции KPI с внешними факторами (скалярные, за весь период) ---
st.subheader("Корреляции KPI с внешними факторами")

corr_cols = [c for c in df.columns if c.startswith("corr_")]
CORR_LABELS = {
    "corr_users_latency": "абоненты × latency",
    "corr_users_precipitation": "абоненты × осадки",
    "corr_latency_temperature": "latency × температура",
    "corr_latency_wind_speed": "latency × ветер",
    "corr_users_news_events": "абоненты × события GDELT",
    "corr_latency_news_tone": "latency × тональность новостей",
    "corr_users_moex_close": "абоненты × MOEX close",
}

heat = go.Figure(
    go.Heatmap(
        z=df[corr_cols].values,
        x=[CORR_LABELS.get(c, c) for c in corr_cols],
        y=df["tower_id"],
        zmin=-1, zmax=1, colorscale="RdBu", reversescale=True,
        text=df[corr_cols].values, texttemplate="%{text:.2f}",
    )
)
heat.update_layout(
    height=340,
    title="Матрица корреляций Пирсона по вышкам (весь период)",
    yaxis_title="tower_id", yaxis_autorange="reversed",
)
st.plotly_chart(heat, use_container_width=True)

sel_corr = st.selectbox(
    "Показатель корреляции для сравнения вышек",
    corr_cols,
    format_func=lambda c: CORR_LABELS.get(c, c),
)
fig_corr = go.Figure(
    go.Bar(
        x=df["tower_id"], y=df[sel_corr],
        marker_color="#1f77b4",
        text=df[sel_corr].round(3), textposition="outside",
    )
)
fig_corr.update_layout(
    height=320, title=f"{CORR_LABELS.get(sel_corr, sel_corr)} по вышкам",
    xaxis_title="tower_id", yaxis_title="корреляция", yaxis_range=[-1, 1],
)
st.plotly_chart(fig_corr, use_container_width=True)

# --- Таблица ---
st.subheader("Таблица витрины")
st.dataframe(df, use_container_width=True, hide_index=True)
st.download_button(
    "Скачать CSV",
    df.to_csv(index=False).encode("utf-8"),
    file_name="mart_tower_aggregates.csv",
    mime="text/csv",
)
