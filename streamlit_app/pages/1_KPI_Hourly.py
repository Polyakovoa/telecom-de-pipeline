from pathlib import Path

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from plotly.subplots import make_subplots

st.set_page_config(page_title="KPI по вышкам (почасовые)", layout="wide")
st.title("Витрина mart_cell_kpi_hourly")

DATA_PATH = Path("data/gold/mart_cell_kpi_hourly.parquet")


@st.cache_data
def load_mart(path: str) -> pd.DataFrame:
    df = pd.read_parquet(path)
    return df.sort_values(["tower_id", "hour_ts"]).reset_index(drop=True)


if not DATA_PATH.exists():
    st.error(
        f"Файл {DATA_PATH} не найден. Сначала соберите витрину: "
        "`python3 src/marts/mart_cell_kpi_hourly.py`"
    )
    st.stop()

df = load_mart(str(DATA_PATH))

# --- Фильтры ---
with st.sidebar:
    st.header("Фильтры")
    towers = sorted(df["tower_id"].unique())
    sel_towers = st.multiselect("Вышки", towers, default=towers)
    t_min, t_max = df["hour_ts"].min().to_pydatetime(), df["hour_ts"].max().to_pydatetime()
    sel_range = st.slider("Период", min_value=t_min, max_value=t_max, value=(t_min, t_max))

mask = (
    df["tower_id"].isin(sel_towers)
    & (df["hour_ts"] >= sel_range[0])
    & (df["hour_ts"] <= sel_range[1])
)
view = df.loc[mask]

if view.empty:
    st.warning("Нет данных под выбранные фильтры.")
    st.stop()

# --- Метрики сверху ---
c1, c2, c3, c4 = st.columns(4)
c1.metric("Часов × вышек", f"{len(view):,}")
c2.metric("Доля часов деградации", f"{view['degradation_flag'].mean():.1%}")
c3.metric("Средняя latency, мс", f"{view['latency'].mean():.1f}")
c4.metric("Всплесков новостей (mentions_spike)", int(view["mentions_spike"].sum()))

# --- Погодные флаги из строковых категорий (общегородской ряд, 1 точка на час) ---
weather_src = (
    view.drop_duplicates("hour_ts")[
        ["hour_ts", "ext_weather_category", "is_bad_weather", "temperature_2m",
         "pressure_msl", "wind_speed_10m", "wind_gusts_10m", "precipitation", "cloud_cover"]
    ]
    .sort_values("hour_ts")
)
weather_hourly = weather_src.assign(
    wind_speed_delta_1h=weather_src["wind_speed_10m"].diff(1),
    wind_gusts_delta_1h=weather_src["wind_gusts_10m"].diff(1),
)
weather_hourly = weather_hourly.join(
    pd.get_dummies(weather_hourly["ext_weather_category"], prefix="weather", dtype="int8")
)

# --- График: дельты KPI на фоне MOEX / погоды ---
st.subheader("Дельты KPI и внешний фон (MOEX / погода)")

BACKGROUND_OPTIONS = {
    "MOEX close": ("moex_close", True),
    "MOEX open": ("moex_open", True),
    "MOEX high": ("moex_high", True),
    "MOEX low": ("moex_low", True),
    "MOEX оборот, руб": ("moex_value", True),
    "Температура, °C": ("temperature_2m", False),
    "Давление, гПа": ("pressure_msl", False),
    "Скорость ветра, км/ч": ("wind_speed_10m", False),
    "Δ скорости ветра, км/ч": ("wind_speed_delta_1h", False),
    "Δ порывов ветра, км/ч": ("wind_gusts_delta_1h", False),
}

col_l, col_r = st.columns(2)
delta_options = [c for c in view.columns if c.endswith("_delta_1h")]
with col_l:
    delta_col = st.selectbox("Дельта KPI", delta_options, index=delta_options.index("users_connected_delta_1h"))
with col_r:
    bg_label = st.selectbox("Фоновый показатель", list(BACKGROUND_OPTIONS))

bg_col, is_moex = BACKGROUND_OPTIONS[bg_label]

if is_moex:
    bg_hourly = (
        view.drop_duplicates("hour_ts")[["hour_ts", bg_col]].sort_values("hour_ts").ffill()
    )
else:
    bg_hourly = weather_hourly[["hour_ts", bg_col]]

kpi_hourly = view.groupby("hour_ts", as_index=False)[delta_col].mean().sort_values("hour_ts")

fig = make_subplots(specs=[[{"secondary_y": True}]])
fig.add_trace(
    go.Scatter(
        x=kpi_hourly["hour_ts"], y=kpi_hourly[delta_col],
        name=f"{delta_col} (среднее по вышкам)", line=dict(color="#1f77b4"),
    ),
    secondary_y=False,
)
fig.add_trace(
    go.Scatter(
        x=bg_hourly["hour_ts"], y=bg_hourly[bg_col],
        name=bg_label, line=dict(color="#ff7f0e"),
    ),
    secondary_y=True,
)
# маркеры неблагоприятной погоды
bad = weather_hourly[weather_hourly["is_bad_weather"] == 1]
if not bad.empty:
    fig.add_trace(
        go.Scatter(
            x=bad["hour_ts"], y=[0] * len(bad), mode="markers",
            marker=dict(symbol="circle-dot", size=9, color="#d62728"),
            name="неблагоприятная погода",
        ),
        secondary_y=False,
    )
fig.update_yaxes(title_text=delta_col, secondary_y=False)
fig.update_yaxes(title_text=bg_label, secondary_y=True)
fig.update_layout(hovermode="x unified", height=420, legend=dict(orientation="h"))
st.plotly_chart(fig, use_container_width=True)

# --- Scatter: связь дельты и фонового показателя ---
st.subheader(f"Корреляция дельты и «{bg_label}»")
merged = kpi_hourly.merge(bg_hourly, on="hour_ts").dropna()
if len(merged) > 2:
    corr = merged[delta_col].corr(merged[bg_col])
    sc = go.Figure(
        go.Scatter(
            x=merged[bg_col], y=merged[delta_col], mode="markers",
            marker=dict(opacity=0.5), name="час",
        )
    )
    sc.update_layout(
        xaxis_title=bg_label, yaxis_title=delta_col, height=380,
        title=f"Корреляция Пирсона: {corr:.3f}",
    )
    st.plotly_chart(sc, use_container_width=True)
else:
    st.info("Недостаточно точек для расчёта корреляции.")

# --- Корреляции: погода ↔ биржа ---
st.subheader("Корреляции: погода ↔ биржа")

WEATHER_METRICS = {
    "Температура, °C": "temperature_2m",
    "Давление, гПа": "pressure_msl",
    "Скорость ветра, км/ч": "wind_speed_10m",
    "Порывы ветра, км/ч": "wind_gusts_10m",
    "Осадки, мм": "precipitation",
    "Облачность, %": "cloud_cover",
}
MOEX_METRICS = {
    "MOEX close": "moex_close",
    "MOEX open": "moex_open",
    "MOEX high": "moex_high",
    "MOEX low": "moex_low",
    "MOEX оборот, руб": "moex_value",
}

# общегородские почасовые ряды: погода как есть, MOEX — с ffill по неторговым часам
context_hourly = weather_hourly[["hour_ts"] + list(WEATHER_METRICS.values())].merge(
    view.drop_duplicates("hour_ts")[["hour_ts"] + list(MOEX_METRICS.values())]
    .sort_values("hour_ts").ffill(),
    on="hour_ts",
)

corr_df = pd.DataFrame(
    {ml: [context_hourly[wc].corr(context_hourly[mc]) for wc in WEATHER_METRICS.values()]
     for ml, mc in MOEX_METRICS.items()},
    index=list(WEATHER_METRICS.keys()),
).round(3)

heat = go.Figure(
    go.Heatmap(
        z=corr_df.values, x=corr_df.columns, y=corr_df.index,
        zmin=-1, zmax=1, colorscale="RdBu", reversescale=True,
        text=corr_df.values, texttemplate="%{text:.2f}",
    )
)
heat.update_layout(height=380, title="Матрица корреляций Пирсона (почасовые ряды)")
st.plotly_chart(heat, use_container_width=True)

c1, c2 = st.columns(2)
with c1:
    wx_label = st.selectbox("Погодный показатель", list(WEATHER_METRICS))
with c2:
    mx_label = st.selectbox("Показатель MOEX", list(MOEX_METRICS), index=0)

pair = context_hourly[[WEATHER_METRICS[wx_label], MOEX_METRICS[mx_label]]].dropna()
if len(pair) > 2:
    pair_corr = pair.iloc[:, 0].corr(pair.iloc[:, 1])
    ps = go.Figure(
        go.Scatter(
            x=pair.iloc[:, 0], y=pair.iloc[:, 1], mode="markers",
            marker=dict(opacity=0.5), name="час",
        )
    )
    ps.update_layout(
        xaxis_title=wx_label, yaxis_title=mx_label, height=380,
        title=f"{wx_label} vs {mx_label} — корреляция Пирсона: {pair_corr:.3f}",
    )
    st.plotly_chart(ps, use_container_width=True)
else:
    st.info("Недостаточно точек для расчёта корреляции.")

# --- Таблица ---
st.subheader("Таблица витрины")
show_cols = st.multiselect(
    "Колонки",
    options=list(view.columns),
    default=[
        "hour_ts", "tower_id", "users_connected", "latency", "congestion",
        "users_connected_delta_1h", "latency_delta_1h", "latency_vs_ma24h",
        "degradation_flag", "news_count", "avg_tone_news", "moex_close",
        "ext_weather_category", "is_bad_weather", "temperature_2m",
        "pressure_msl", "wind_speed_10m",
        "corr_users_latency_roll24h",
    ],
)
st.dataframe(view[show_cols], use_container_width=True, hide_index=True)
st.download_button(
    "Скачать CSV",
    view[show_cols].to_csv(index=False).encode("utf-8"),
    file_name="mart_cell_kpi_hourly.csv",
    mime="text/csv",
)
