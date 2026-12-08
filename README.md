# Telecom & External Context Data Pipeline (Moscow)

Пайплайн обработки синтетических телеком-данных (базовые станции и соты в Москве) с обогащением внешними контекстными источниками (погода, новостной фон GDELT, биржевые котировки MOEX), контролем качества данных (Data Quality) и построением аналитических витрин.

## 👥 Команда №18

- **Поляков Олег Андреевич** *(тимлид)* — архитектура пайплайна, проектирование слоев Medallion, оркестрация и интеграция компонентов.
- **Хлыстиков Валерий Валерьевич** — сбор и подготовка внешних данных (Weather, GDELT News/Events, MOEX).
- **Руденко Максим Игоревич** — слой трансформации (Bronze → Silver), нормализация временных рядов, приведение часовых поясов и обогащение телеметрии.
- **Вебер Юлия Григорьевна** — модуль качества данных (Data Quality checks), правила валидации KPI и маршрутизация аномалий в карантин.
- **Сугоняев Артур Максимович** — проектирование витрин (Silver → Gold), SQL/аналитика, EDA и визуализация инсайтов.

## 🏗 Архитектура данных (Medallion)

1. **Bronze (`data/raw/`)** — неизменяемые исходные данные:
   - `data/raw/telecom/Telecom_Network_Data_Data_Engineer.csv` — синтетическая телеметрия базовых станций и сот (KPI радиосети, нагрузка, деградации).
   - `data/raw/external/weather.csv` и `weather_moscow_2025-01-01_2025-01-31.json` — почасовые метеосводки по Москве.
   - `data/raw/external/news.csv`, `news_events.csv` и `gdelt_*.json` — новостной поток и события GDELT (тональность, упоминания, категории).
   - `data/raw/external/moex.csv`, `moex_IMOEX_candles_*.json`, `moex_IMOEX2_candles_*.json` — свечи и котировки Московской биржи (индексы IMOEX / IMOEX2).
   - `data/raw/external/fetch_summary.json` — метаданные и сводка сбора внешних источников.
2. **Data Quality & Quarantine (`data/quarantine/`)** — проверка целостности, типов, дубликатов и допустимых диапазонов KPI; невалидные записи отводятся в карантин с фиксацией причины отклонения.
3. **Silver (`data/silver/`)** — очищенные, дедуплицированные и нормализованные таблицы:
   - Приведение временных меток к единому часовому поясу (`Europe/Moscow`) и согласование гранулярности (часовые бакеты).
   - Объединение телеком-метрик с внешним контекстом (погода, новостной фон, рыночная динамика).
4. **Gold (`data/gold/`)** — аналитические витрины:
   - `mart_cell_kpi_hourly` — почасовые KPI по ячейкам/сотам с привязкой к погодным условиям, новостному фону и биржевым индексам.
   - `mart_tower_aggregates` — агрегаты нагрузки, доступности и деградаций по вышкам связи.
   - `mart_dq_incidents` — журнал инцидентов и метрик качества данных (Data Quality).

~~~mermaid
graph TD
    subgraph Sources ["Источники данных"]
        T[Telecom Telemetry CSV]
        W[Weather API / CSV & JSON]
        N[GDELT News & Events / CSV & JSON]
        M[MOEX Candles / CSV & JSON]
    end

    subgraph Bronze ["Bronze Layer (data/raw/)"]
        BR_T[(raw/telecom)]
        BR_E[(raw/external)]
    end

    subgraph Quality ["Data Quality & Cleansing"]
        DQ{DQ Validation}
        Q[(Quarantine / data/quarantine/)]
    end

    subgraph Silver ["Silver Layer (data/silver/)"]
        S_T[Cleaned Telecom Hourly]
        S_E[Normalized External Context]
        S_EN[Enriched Telecom + Context]
    end

    subgraph Gold ["Gold Layer / Marts (data/gold/)"]
        G1[(mart_cell_kpi_hourly)]
        G2[(mart_tower_aggregates)]
        G3[(mart_dq_incidents)]
    end

    ORCH[Orchestration / DAGs]

    T --> BR_T
    W & N & M --> BR_E

    BR_T & BR_E --> DQ
    DQ -->|Invalid / Anomalies| Q
    DQ -->|Incident Metrics| G3
    DQ -->|Valid Records| S_T & S_E

    S_T & S_E -->|Time Alignment & Join| S_EN

    S_EN --> G1
    S_EN --> G2

    ORCH -.->|Schedules & Monitors| DQ
    ORCH -.->|Schedules & Monitors| S_EN
    ORCH -.->|Schedules & Monitors| G1
~~~

## 📂 Структура репозитория

~~~text
telecom-de-pipeline/
├── data/
│   ├── raw/                 # Слой Bronze: исходные CSV и JSON (хранятся в Git)
│   │   ├── telecom/         # Телеметрия сети связи
│   │   └── external/        # Погода, новости и события GDELT, котировки MOEX
│   ├── silver/              # Слой Silver: очищенные и нормализованные данные (gitignored)
│   ├── gold/                # Слой Gold: итоговые аналитические витрины (gitignored)
│   └── quarantine/          # Карантин невалидных записей (gitignored)
├── src/
│   ├── ingestion/           # Скрипты загрузки и парсинга сырых данных
│   ├── quality/             # Правила проверки качества данных (DQ checks) и маршрутизация в карантин
│   ├── transformations/     # Очистка, нормализация времени и обогащение (Bronze -> Silver)
│   └── marts/               # Построение аналитических витрин (Silver -> Gold)
├── sql/                     # DDL-скрипты таблиц и аналитические SQL-запросы
├── dags/                    # DAG-и оркестрации пайплайна
├── notebooks/               # EDA, разведочный анализ корреляций и визуализация
└── docs/                    # Схема потоков данных (Data Lineage) и документация моделей
~~~

## 🚀 Быстрый старт

cat << 'EOF' > README.md
# Telecom & External Context Data Pipeline (Moscow)

Пайплайн обработки синтетических телеком-данных (базовые станции и соты в Москве) с обогащением внешними контекстными источниками (погода, новостной фон GDELT, биржевые котировки MOEX), контролем качества данных (Data Quality) и построением аналитических витрин.

## 👥 Команда №18

- **Поляков Олег Андреевич** *(тимлид)* — архитектура пайплайна, проектирование слоев Medallion, оркестрация и интеграция компонентов.
- **Хлыстиков Валерий Валерьевич** — сбор и подготовка внешних данных (Weather, GDELT News/Events, MOEX).
- **Руденко Максим Игоревич** — слой трансформации (Bronze → Silver), нормализация временных рядов, приведение часовых поясов и обогащение телеметрии.
- **Вебер Юлия Григорьевна** — модуль качества данных (Data Quality checks), правила валидации KPI и маршрутизация аномалий в карантин.
- **Сугоняев Артур Максимович** — проектирование витрин (Silver → Gold), SQL/аналитика, EDA и визуализация инсайтов.

## 🏗 Архитектура данных (Medallion)

1. **Bronze (`data/raw/`)** — неизменяемые исходные данные:
   - `data/raw/telecom/Telecom_Network_Data_Data_Engineer.csv` — синтетическая телеметрия базовых станций и сот (KPI радиосети, нагрузка, деградации).
   - `data/raw/external/weather.csv` и `weather_moscow_2025-01-01_2025-01-31.json` — почасовые метеосводки по Москве.
   - `data/raw/external/news.csv`, `news_events.csv` и `gdelt_*.json` — новостной поток и события GDELT (тональность, упоминания, категории).
   - `data/raw/external/moex.csv`, `moex_IMOEX_candles_*.json`, `moex_IMOEX2_candles_*.json` — свечи и котировки Московской биржи (индексы IMOEX / IMOEX2).
   - `data/raw/external/fetch_summary.json` — метаданные и сводка сбора внешних источников.
2. **Data Quality & Quarantine (`data/quarantine/`)** — проверка целостности, типов, дубликатов и допустимых диапазонов KPI; невалидные записи отводятся в карантин с фиксацией причины отклонения.
3. **Silver (`data/silver/`)** — очищенные, дедуплицированные и нормализованные таблицы:
   - Приведение временных меток к единому часовому поясу (`Europe/Moscow`) и согласование гранулярности (часовые бакеты).
   - Объединение телеком-метрик с внешним контекстом (погода, новостной фон, рыночная динамика).
4. **Gold (`data/gold/`)** — аналитические витрины:
   - `mart_cell_kpi_hourly` — почасовые KPI по ячейкам/сотам с привязкой к погодным условиям, новостному фону и биржевым индексам.
   - `mart_tower_aggregates` — агрегаты нагрузки, доступности и деградаций по вышкам связи.
   - `mart_dq_incidents` — журнал инцидентов и метрик качества данных (Data Quality).

~~~mermaid
graph TD
    subgraph Sources ["Источники данных"]
        T[Telecom Telemetry CSV]
        W[Weather API / CSV & JSON]
        N[GDELT News & Events / CSV & JSON]
        M[MOEX Candles / CSV & JSON]
    end

    subgraph Bronze ["Bronze Layer (data/raw/)"]
        BR_T[(raw/telecom)]
        BR_E[(raw/external)]
    end

    subgraph Quality ["Data Quality & Cleansing"]
        DQ{DQ Validation}
        Q[(Quarantine / data/quarantine/)]
    end

    subgraph Silver ["Silver Layer (data/silver/)"]
        S_T[Cleaned Telecom Hourly]
        S_E[Normalized External Context]
        S_EN[Enriched Telecom + Context]
    end

    subgraph Gold ["Gold Layer / Marts (data/gold/)"]
        G1[(mart_cell_kpi_hourly)]
        G2[(mart_tower_aggregates)]
        G3[(mart_dq_incidents)]
    end

    ORCH[Orchestration / DAGs]

    T --> BR_T
    W & N & M --> BR_E

    BR_T & BR_E --> DQ
    DQ -->|Invalid / Anomalies| Q
    DQ -->|Incident Metrics| G3
    DQ -->|Valid Records| S_T & S_E

    S_T & S_E -->|Time Alignment & Join| S_EN

    S_EN --> G1
    S_EN --> G2

    ORCH -.->|Schedules & Monitors| DQ
    ORCH -.->|Schedules & Monitors| S_EN
    ORCH -.->|Schedules & Monitors| G1
~~~

## 📂 Структура репозитория

~~~text
telecom-de-pipeline/
├── data/
│   ├── raw/                 # Слой Bronze: исходные CSV и JSON (хранятся в Git)
│   │   ├── telecom/         # Телеметрия сети связи
│   │   └── external/        # Погода, новости и события GDELT, котировки MOEX
│   ├── silver/              # Слой Silver: очищенные и нормализованные данные (gitignored)
│   ├── gold/                # Слой Gold: итоговые аналитические витрины (gitignored)
│   └── quarantine/          # Карантин невалидных записей (gitignored)
├── src/
│   ├── ingestion/           # Скрипты загрузки и парсинга сырых данных
│   ├── quality/             # Правила проверки качества данных (DQ checks) и маршрутизация в карантин
│   ├── transformations/     # Очистка, нормализация времени и обогащение (Bronze -> Silver)
│   └── marts/               # Построение аналитических витрин (Silver -> Gold)
├── sql/                     # DDL-скрипты таблиц и аналитические SQL-запросы
├── dags/                    # DAG-и оркестрации пайплайна
├── notebooks/               # EDA, разведочный анализ корреляций и визуализация
└── docs/                    # Схема потоков данных (Data Lineage) и документация моделей
~~~

## 🚀 Быстрый старт

1. Клонировать репозиторий и создать виртуальное окружение:
~~~bash
git clone [https://github.com/Polyakovoa/telecom-de-pipeline.git](https://github.com/Polyakovoa/telecom-de-pipeline.git)
cd telecom-de-pipeline
python -m venv .venv
source .venv/bin/activate  # для Git Bash / Linux / macOS
pip install -r requirements.txt
~~~
2. Исходные датасеты уже размещены в `data/raw/telecom/` и `data/raw/external/` и готовы к запуску пайплайна.
