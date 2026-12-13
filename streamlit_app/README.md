# Витрины Gold + Streamlit-дашборд

Мини-инструкция по расчёту витрин слоя Gold и запуску BI-дашборда.

## 1. Подготовка

```bash
python -m venv .venv
source .venv/bin/activate        # Windows Git Bash: source .venv/Scripts/activate
pip install -r requirements.txt
```

Требуется собранный Silver-слой (`data/silver/enriched_telecom.parquet`) и сводка проверок качества (`data/quarantine/dq_run_summary.parquet`), которые формируются сквозным запуском конвейера (`python -m src.run_pipeline`).

## 2. Расчёт витрин (Silver → Gold)

```bash
python -m src.marts.mart_cell_kpi_hourly     # почасовые KPI + дельты + скользящие корреляции
python -m src.marts.mart_tower_aggregates    # агрегаты по вышкам (читает первую витрину)
python -m src.marts.mart_dq_incidents        # сводный реестр проверок качества данных (23 правила)
```

Витрины сохраняются в `data/gold/` и (при запуске без флага `--no-db`) в схему `gold` PostgreSQL:
- `mart_cell_kpi_hourly.parquet` (3 605 строк, гранулярность `tower_id × hour_ts`):
  - базовые KPI (`users_connected`, `download_speed`, `upload_speed`, `latency`, `congestion`);
  - дельты по `(tower_id, hour_ts)`: `*_delta_1h`, `*_delta_24h`, `*_vs_ma24h`;
  - флаг деградации `degradation_flag` (`congestion == 1` или `latency_vs_ma24h > 50 мс`);
  - новостной контекст GDELT (`news_count`, `events_count`, `avg_tone_news`, `mentions_sum`, `tone_delta_1h`, …);
  - скользящие корреляции (окно 24 ч): `corr_users_latency_roll24h`, `corr_news_latency_roll24h`;
  - контекст погоды и MOEX из Silver.
- `mart_tower_aggregates.parquet` (5 строк, гранулярность `tower_id`):
  - профиль нагрузки (`mean`, `p95`, `min`, `max`), коэффициент доступности `availability_share` и скалярные корреляции KPI с внешними факторами.
- `mart_dq_incidents.parquet` (23 строки, гранулярность `rule_id`):
  - сводка по всем правилам Quality Gate и счётчики отклонений.

## 3. Запуск дашборда

```bash
streamlit run streamlit_app/Home.py
```

Дашборд откроется на `http://localhost:8501` и включает три страницы:

- **«KPI по вышкам (почасовые)»**:
  - фильтры по вышкам, периоду и торговым часам MOEX;
  - график дельт KPI на фоне MOEX / погоды с маркерами неблагоприятной погоды;
  - тепловая карта корреляций «погода ↔ биржа / телеметрия» (Pearson/Spearman/Kendall);
  - таблица витрины с выбором колонок и выгрузкой в CSV.
- **«Агрегаты по вышкам»**:
  - bar-чарты нагрузки: средняя/p95, максимум/минимум, доли часов деградации и перегрузки;
  - тепловая карта скалярных корреляций KPI вышек с внешними факторами + bar-чарт по выбранной корреляции;
  - таблица витрины с выгрузкой в CSV.
- **«Мониторинг качества данных (DQ)»**:
  - фильтры по источникам, 6 категориям DQ и статусу проверки (`PASSED` / `INCIDENT`);
  - графики отклонений по категориям и среднего Pass Rate по источникам;
  - журнал проверок `mart_dq_incidents` с выгрузкой в CSV и таблица изолированных записей из карантина (`data/quarantine/*_quarantine.parquet`).

Если parquet-файлы витрин ещё не собраны, страница подскажет команду для их генерации.