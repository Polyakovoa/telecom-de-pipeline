import streamlit as st

st.set_page_config(page_title="Telecom KPI Monitor", layout="wide")

st.title("Telecom & External Context — мониторинг")
st.markdown(
    """
Аналитические витрины Gold-слоя пайплайна: почасовые KPI базовых станций Москвы
с внешним контекстом (погода, новости GDELT, биржа MOEX) и мониторинг качества данных.

**Страницы:**
- **KPI по вышкам (почасовые)** — витрина `mart_cell_kpi_hourly`: таблица и динамика
  дельт KPI на фоне значений MOEX и погоды.
- **Агрегаты по вышкам** — витрина `mart_tower_aggregates`: нагрузка, доступность
  и корреляции KPI с внешними факторами по каждой вышке.
- **Мониторинг качества данных (DQ)** — витрина `mart_dq_incidents`: сводка по 23 правилам
  и 6 категориям Quality Gate, а также аудит карантина.
"""
)
st.page_link("pages/1_KPI_Hourly.py", label="KPI по вышкам (почасовые)", icon="📡")
st.page_link("pages/2_Tower_Aggregates.py", label="Агрегаты по вышкам", icon="🗼")
st.page_link("pages/3_DQ_Monitor.py", label="Мониторинг качества данных (DQ)", icon="🛡️")