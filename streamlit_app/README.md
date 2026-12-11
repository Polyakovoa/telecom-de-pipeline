# Витрина KPI + Streamlit-дашборд

Мини-инструкция по расчёту витрины `mart_cell_kpi_hourly` и запуску дашборда.

## 1. Подготовка

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

Требуется собранный Silver-слой (`data/silver/enriched_telecom.parquet`) —
формируется трансформациями из `src/transformations/`.

## 2. Расчёт витрин (Silver → Gold)

```bash
python3 src/marts/mart_cell_kpi_hourly.py     # почасовые KPI + дельты + корреляции
python3 src/marts/mart_tower_aggregates.py    # агрегаты по вышкам (читает первую витрину)
```

Читает `data/silver/enriched_telecom.parquet`, пишет
`data/gold/mart_cell_kpi_hourly.parquet` (3605 строк, гранулярность
`tower_id × hour_ts`).

Необязательные аргументы:

```bash
python3 src/marts/mart_cell_kpi_hourly.py [silver_path] [out_path]
```

Состав витрины:
- базовые KPI (`users_connected`, `download_speed`, `upload_speed`, `latency`, `congestion`);
- дельты по `(tower_id, hour_ts)`: `*_delta_1h`, `*_delta_24h`, `*_vs_ma24h`;
- флаг деградации `degradation_flag` (`congestion == 1` или `latency_vs_ma24h > 50 мс`);
- новостной контекст GDELT (`news_count`, `events_count`, `avg_tone_news`, `mentions_sum`, `tone_delta_1h`, …);
- скользящие корреляции (окно 24 ч): `corr_users_latency_roll24h`, `corr_news_latency_roll24h`;
- контекст погоды и MOEX из Silver.

## 3. Запуск дашборда

```bash
.venv/bin/streamlit run streamlit_app/Home.py
```

Откроется на http://localhost:8501.

Страница **«KPI по вышкам (почасовые)»**:
- фильтры по вышкам, периоду и торговым часам MOEX;
- график дельт KPI на фоне MOEX / погоды с маркерами неблагоприятной погоды;
- scatter-корреляция выбранной дельты и фонового показателя (Pearson/Spearman/Kendall);
- тепловая карта корреляций «погода ↔ биржа / телеметрия»;
- таблица витрины с выбором колонок и выгрузкой в CSV.

Страница **«Агрегаты по вышкам»**:
- bar-чарты нагрузки: средняя/p95, максимум/минимум, доли часов деградации и перегрузки;
- тепловая карта скалярных корреляций KPI вышек с внешними факторами + bar-чарт по выбранной корреляции;
- таблица витрины с выгрузкой в CSV.

Если parquet-файла нет, страница подскажет команду из шага 2.
