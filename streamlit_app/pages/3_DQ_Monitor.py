from pathlib import Path

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

st.set_page_config(page_title="Мониторинг качества данных (DQ)", layout="wide")
st.title("Мониторинг качества данных (Quality Gate & Quarantine)")

DQ_MART_PATH = Path("data/gold/mart_dq_incidents.parquet")
QUARANTINE_DIR = Path("data/quarantine")


@st.cache_data
def load_dq_mart(path: str) -> pd.DataFrame:
    return pd.read_parquet(path)


@st.cache_data
def load_quarantine_records(q_dir: str) -> pd.DataFrame:
    parts = []
    for p in sorted(Path(q_dir).glob("*_quarantine.parquet")):
        df_part = pd.read_parquet(p)
        if not df_part.empty:
            parts.append(df_part)
    return pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()


if not DQ_MART_PATH.exists():
    st.error(
        f"Файл {DQ_MART_PATH} не найден. Сначала запустите конвейер: "
        "`python -m src.run_pipeline`"
    )
    st.stop()

df_dq = load_dq_mart(str(DQ_MART_PATH))
df_q = load_quarantine_records(str(QUARANTINE_DIR))

# --- Фильтры ---
with st.sidebar:
    st.header("Фильтры DQ")
    sources = sorted(df_dq["source"].unique())
    sel_sources = st.multiselect("Источники", sources, default=sources)
    categories = sorted(df_dq["category"].unique())
    sel_cats = st.multiselect("Категории DQ", categories, default=categories)
    status_filter = st.radio(
        "Статус правила",
        ["Все правила", "Только с инцидентами (INCIDENT)", "Только пройденные (PASSED)"],
    )

mask = df_dq["source"].isin(sel_sources) & df_dq["category"].isin(sel_cats)
if status_filter == "Только с инцидентами (INCIDENT)":
    mask &= df_dq["check_status"] == "INCIDENT"
elif status_filter == "Только пройденные (PASSED)":
    mask &= df_dq["check_status"] == "PASSED"
view = df_dq.loc[mask]

# --- Метрики сверху ---
total_rules = len(view)
incidents_rules = int((view["check_status"] == "INCIDENT").sum())
total_failed_rows = int(view["failed_rows"].sum())
avg_pass_rate = view["pass_rate_pct"].mean() if total_rules else 100.0

c1, c2, c3, c4 = st.columns(4)
c1.metric("Активных правил DQ", total_rules)
c2.metric("Правил с инцидентами", incidents_rules)
c3.metric("Всего отклонений по правилам", f"{total_failed_rows:,}")
c4.metric("Средний Pass Rate", f"{avg_pass_rate:.2f}%")

# --- Графики по категориям и источникам ---
col_l, col_r = st.columns(2)

with col_l:
    cat_agg = (
        view.groupby("category", as_index=False)
        .agg(rules=("rule_id", "count"), failed=("failed_rows", "sum"))
        .sort_values("category")
    )
    fig_cat = go.Figure(
        go.Bar(
            x=cat_agg["category"],
            y=cat_agg["failed"],
            marker_color="#d62728",
            text=cat_agg["failed"],
            textposition="outside",
        )
    )
    fig_cat.update_layout(
        height=340,
        title="Количество отклонений по 6 категориям DQ",
        xaxis_title="Категория",
        yaxis_title="Отклонённых строк",
    )
    st.plotly_chart(fig_cat, use_container_width=True)

with col_r:
    src_agg = (
        view.groupby("source", as_index=False)
        .agg(pass_rate=("pass_rate_pct", "mean"))
        .sort_values("source")
    )
    fig_src = go.Figure(
        go.Bar(
            x=src_agg["source"],
            y=src_agg["pass_rate"],
            marker_color="#2ca02c",
            text=src_agg["pass_rate"].round(2),
            textposition="outside",
        )
    )
    fig_src.update_layout(
        height=340,
        title="Средний Pass Rate по источникам, %",
        xaxis_title="Источник",
        yaxis_title="Pass Rate, %",
        yaxis_range=[0, 105],
    )
    st.plotly_chart(fig_src, use_container_width=True)

# --- Сводная таблица правил ---
st.subheader("Сводный журнал проверок (mart_dq_incidents)")
st.dataframe(view, use_container_width=True, hide_index=True)
st.download_button(
    "Скачать DQ Scorecard (CSV)",
    view.to_csv(index=False).encode("utf-8"),
    file_name="mart_dq_incidents.csv",
    mime="text/csv",
)

# --- Аудит карантина ---
st.subheader("Изолированные записи в карантине (Quarantine)")
if df_q.empty:
    st.success("Карантин пуст — все входные записи успешно прошли Quality Gate.")
else:
    q_filtered = df_q[df_q["source"].isin(sel_sources)]
    st.info(f"Записей в карантине по выбранным источникам: {len(q_filtered):,}")
    st.dataframe(q_filtered, use_container_width=True, hide_index=True)