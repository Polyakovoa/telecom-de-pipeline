# Telecom & External Context Data Pipeline (Moscow)

Пайплайн обработки синтетических телеком-данных (базовые станции и соты в Москве) с обогащением внешними контекстными источниками (погода, новостной фон GDELT, биржевые котировки MOEX), контролем качества данных (Data Quality) и построением аналитических витрин.

## Архитектура данных (Medallion)

1. **Bronze (`data/raw/`)** — неизменяемые исходные данные:
   - `data/raw/telecom/Telecom_Network_Data_Data_Engineer.csv` — синтетическая телеметрия базовых станций и сот (KPI радиосети, нагрузка, деградации).
   - `data/raw/external/weather.csv` и `weather_moscow_2025-01-01_2025-01-31.json` — почасовые метеосводки по Москве.
   - `data/raw/external/news.csv`, `news_events.csv` и `gdelt_*.json` — новостной поток и события GDELT (тональность, упоминания, категории).
   - `data/raw/external/moex.csv`, `moex_IMOEX_candles_*.json`, `moex_IMOEX2_candles_*.json` — свечи и котировки Московской биржи (индексы IMOEX / IMOEX2).
   - `data/raw/external/fetch_summary.json` — метаданные и сводка сбора внешних источников.
2. **Silver (`data/silver/`)** — очищенные, дедуплицированные и нормализованные таблицы:
   - Приведение временных меток к единому часовому поясу (`Europe/Moscow`) и согласование гранулярности (часовые бакеты).
   - Проверка первичных ключей, приведение типов и валидация допустимых диапазонов KPI.
   - Невалидные записи отводятся в карантин (`data/quarantine/`) с фиксацией причины отклонения.
3. **Gold (`data/gold/`)** — аналитические витрины:
   - `mart_cell_kpi_hourly`: почасовые KPI по ячейкам/сотам с привязкой к погодным условиям, новостному фону и рыночной динамике.
   - `mart_tower_aggregates`: агрегаты нагрузки, доступности и деградаций по вышкам связи.
   - `mart_dq_incidents`: журнал инцидентов и метрик качества данных (Data Quality).

## Структура репозитория

- `data/raw/telecom/` — слой Bronze: исходная телеметрия сети связи
- `data/raw/external/` — слой Bronze: погода, новости и события GDELT, котировки MOEX
- `data/silver/` — слой Silver: очищенные и нормализованные данные (gitignored)
- `data/gold/` — слой Gold: итоговые аналитические витрины (gitignored)
- `src/ingestion/` — скрипты загрузки и парсинга сырых данных
- `src/quality/` — правила проверки качества данных (DQ checks) и маршрутизация в карантин
- `src/transformations/` — очистка, нормализация времени и обогащение (Bronze -> Silver)
- `src/marts/` — построение аналитических витрин (Silver -> Gold)
- `sql/` — DDL-скрипты таблиц и аналитические SQL-запросы
- `dags/` — DAG-и оркестрации пайплайна
- `notebooks/` — EDA, разведочный анализ корреляций и визуализация
- `docs/` — схема потоков данных (Data Lineage) и документация моделей

## Быстрый старт

1. Клонировать репозиторий и создать виртуальное окружение:
   - `git clone [https://github.com/Polyakovoa/telecom-de-pipeline.git](https://github.com/Polyakovoa/telecom-de-pipeline.git)`
   - `cd telecom-de-pipeline`
   - `python -m venv .venv`
   - `source .venv/bin/activate` (для Git Bash / Linux / macOS)
   - `pip install -r requirements.txt`
2. Исходные датасеты уже размещены в `data/raw/telecom/` и `data/raw/external/` и готовы к запуску пайплайна.
