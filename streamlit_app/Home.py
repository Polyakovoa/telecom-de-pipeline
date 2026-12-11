import streamlit as st

st.set_page_config(page_title="Telecom KPI Monitor", layout="wide")

st.title("Telecom & External Context — мониторинг")
st.markdown(
    """
Аналитические витрины Gold-слоя пайплайна: почасовые KPI базовых станций Москвы
с внешним контекстом (погода, новости GDELT, биржа MOEX).

**Страницы:**
- **KPI по вышкам (почасовые)** — витрина `mart_cell_kpi_hourly`: таблица и динамика
  дельт KPI на фоне значений MOEX.
- **Агрегаты по вышкам** — витрина `mart_tower_aggregates`: нагрузка, доступность
  и корреляции KPI с внешними факторами по каждой вышке.
"""
)
st.page_link("pages/1_KPI_Hourly.py", label="KPI по вышкам (почасовые)", icon="📡")
st.page_link("pages/2_Tower_Aggregates.py", label="Агрегаты по вышкам", icon="🗼")
