# Telecom & External Context Data Pipeline (Moscow)

Инженерный пайплайн сбора, валидации, очистки и обогащения телеметрических данных базовых станций сотовой связи (г. Москва) внешними контекстными факторами — метеоусловиями (**Open-Meteo**), новостным фоном и событиями (**GDELT 2.0**) и индикаторами финансового рынка (**MOEX ISS / IMOEX2**) — с последующим построением аналитических витрин в **PostgreSQL** и **Parquet** для мониторинга качества сети и выявления причин деградаций.

---

## 🎯 Описание проекта, цели и задачи

### Контекст и проблематика
В эксплуатации сотовых сетей колебания ключевых показателей эффективности (KPI) радиодоступа и нагрузки на базовые станции обусловлены не только внутренними техническими сбоями, но и внешними факторами: резкими изменениями погоды (осадки, перепады температур, порывы ветра), резонансными городскими и информационными событиями, а также всплесками деловой активности в торговые часы биржи. При разрозненном хранении телеметрии и внешних лент инженеры эксплуатации и аналитики лишены единого согласованного контура для корневого анализа инцидентов (*Root Cause Analysis*) и прогнозирования пиковых нагрузок.

### Цель проекта
Построить воспроизводимый, идемпотентный ETL/ELT-конвейер по архитектуре **Medallion (`Bronze -> Quarantine -> Silver -> Gold`)**, который объединяет сырую телеметрию базовых станций сотовой связи с четырьмя внешними контекстными потоками в единую непротиворечивую аналитическую модель, обеспечивая автоматический контроль качества данных по 23 правилам и готовность витрин для SQL-аналитики, BI-дашборда и ML-моделирования.

### Ключевые задачи
1. **Интеграция разнородных источников (Ingestion & Bronze):** организовать унифицированный приём пакетных выгрузок телеметрии базовых станций (`CSV`) и многоформатных внешних данных (`CSV` и `JSON` от Open-Meteo, GDELT 2.0 и Московской биржи) с фиксацией неизменяемого сырого слоя и метаданных батча (`batch_id`, `ingested_at`, `_source_row_num`).
2. **Контроль качества данных и карантин (Data Quality Gate):** внедрить автоматические проверки по 6 категориям DQ (схема, полнота, уникальность, диапазоны + доменные инварианты, ссылочная целостность и свежесть); изолировать аномальные записи в карантин (`quarantine.*` и `data/quarantine/`) с сохранением исходного JSON (`raw_payload`) и причин отклонения.
3. **Нормализация и временное выравнивание (Silver):** привести временные метки всех 5 источников к единому часовому поясу (`Europe/Moscow`) и общей почасовой гранулярности (`1h`), выполнить детерминированную дедупликацию и обогатить телеметрию внешними контекстными признаками.
4. **Построение аналитических витрин (Gold):** сформировать три целевые витрины в PostgreSQL и Parquet:
   * `gold.mart_cell_kpi_hourly` — почасовая витрина KPI базовых станций с дельтами (`1h`, `24h`, `vs_ma24h`), флагом деградации (`degradation_flag`) и скользящими 24-часовыми корреляциями;
   * `gold.mart_tower_aggregates` — сводный профиль по базовым станциям (нагрузка `mean/p95/max`, доля доступности, корреляции с погодой, новостями и торгами MOEX);
   * `gold.mart_dq_incidents` — операционный реестр всех 23 правил качества данных, счётчиков инцидентов и примеров брака.
5. **Оркестрация, тестирование и визуализация:** обеспечить воспроизводимый запуск через единый CLI-оркестратор (`src/run_pipeline.py`) и Apache Airflow DAG, покрыть критическую логику автотестами `pytest` и развернуть многостраничный BI-дашборд на Streamlit.

---

## 👥 Команда №18

* **Поляков Олег Андреевич** *(тимлид)* — архитектура пайплайна, проектирование слоёв Medallion, оркестрация и интеграция компонентов.
* **Хлыстиков Валерий Валерьевич** — сбор и подготовка внешних данных (Open-Meteo Weather, GDELT News/Events, MOEX).
* **Руденко Максим Игоревич** — слой трансформации (`Bronze -> Silver`), нормализация временных рядов, приведение часовых поясов и обогащение телеметрии.
* **Вебер Юлия Григорьевна** — модуль качества данных (Data Quality checks), правила валидации KPI и маршрутизация аномалий в карантин.
* **Сугоняев Артур Максимович** — проектирование витрин (`Silver -> Gold`), SQL/аналитика, EDA и визуализация инсайтов.

---
## 🎬 Презентация и видеодемонстрация проекта

* **Видеовыступление (демо работы конвейера, Airflow, карантина и BI-дашборда):** [Смотреть видео в Облаке Mail.ru](https://cloud.mail.ru/public/biev/P2MWdPSGd)
* **Слайды презентации:** [`Presentation Telecom & External Context Data Pipeline.pptx`](./Presentation%20Telecom%20%26%20External%20Context%20Data%20Pipeline.pptx)


## 🏗 Архитектура данных (Medallion)

```mermaid
graph TD
    subgraph Sources ["Источники данных"]
        T[Telecom Telemetry CSV]
        W[Open-Meteo Weather API]
        N[GDELT 2.0 Events & DOC API]
        M[MOEX ISS API / IMOEX2]
    end

    subgraph Ingestion ["Stage 0-1: Ingestion"]
        ING[fetch_external.py & Loaders]
    end

    subgraph Bronze ["Bronze Layer (data/raw/ + PostgreSQL bronze.*)"]
        BR_T[(bronze.telecom_raw)]
        BR_E[(bronze.weather / news / moex_raw)]
    end

    subgraph Quality ["Quality Gate (23 rules / 6 DQ categories)"]
        DQ{DQ Validation}
        Q[(Quarantine / quarantine_records)]
    end

    subgraph Silver ["Silver Layer (Parquet + PostgreSQL silver.*)"]
        S_T[telecom_clean & dim_towers]
        S_E[weather / news / moex_hourly]
        S_EN[enriched_telecom: 3605 x 49]
    end

    subgraph Gold ["Gold Layer / Marts (Parquet + PostgreSQL gold.*)"]
        G1[(mart_cell_kpi_hourly: 3605 x 61)]
        G2[(mart_tower_aggregates: 5 x 25)]
        G3[(mart_dq_incidents: 23 x 13)]
    end

    ORCH[Orchestration: CLI run_pipeline.py & Airflow DAG]

    T --> BR_T
    W & N & M --> ING --> BR_E

    BR_T & BR_E --> DQ
    DQ -->|Invalid / Anomalies| Q
    DQ -->|Incident Summary| G3
    DQ -->|Valid Records| S_T & S_E

    S_T & S_E -->|Time Alignment & LEFT JOIN| S_EN

    S_EN --> G1
    G1 --> G2

    ORCH -.->|Triggers| ING
    ORCH -.->|Schedules & Monitors| DQ
    ORCH -.->|Schedules & Monitors| S_EN
    ORCH -.->|Schedules & Monitors| G1
```

### 1. Источники и слой Bronze (`data/raw/` + `schema bronze`)
* `data/raw/telecom/Telecom_Network_Data_Data_Engineer.csv` (**3 605 строк**) — почасовая телеметрия по 5 базовым станциям (`tower_id` 1..5): число абонентов (`users_connected`), скорости загрузки/отдачи (`download_speed`, `upload_speed`), задержка (`latency`), локальная погода (`weather`) и флаг перегрузки (`congestion`).
* `data/raw/external/weather.csv` (**744 строки**) — почасовые метеосводки по Москве за январь 2025 г. (Open-Meteo Historical Weather API: температура, влажность, осадки, снег, давление, ветер, код WMO).
* `data/raw/external/news.csv` (**8 287 строк**) — новостной поток по Москве из GDELT 2.0 (URL, время публикации, домен, тональность `avg_tone`).
* `data/raw/external/news_events.csv` (**31 299 строк**) — реестр событий по Москве из GDELT 2.0 Events (коды CAMEO, индекс конфликтности/кооперации Гольдштейна `goldstein`, упоминания, источники).
* `data/raw/external/moex.csv` (**295 строк**) — часовые торговые свечи и обороты Московской биржи по индексу `IMOEX2` (MOEX ISS API).
* `data/raw/external/fetch_summary.json` — манифест метаданных и контроль полноты выгрузки внешних источников.

### 2. Quality Gate и слой Quarantine (`data/quarantine/` + `schema quarantine`)
Сквозной шлюз проверки контрактов перед загрузкой в Silver (**23 правила по 6 категориям**):
1. **Schema** — проверка наличия всех обязательных колонок (критическая остановка при нарушении контракта).
2. **Completeness** — контроль пропусков (`NULL`) в ключах и обязательных метриках.
3. **Uniqueness** — выявление дубликатов по составным ключам (`(timestamp, tower_id)`, `event_id`, `(url, seen_utc)`, `timestamp`).
4. **Validity & Domain Invariants** — контроль физических диапазонов KPI, метеопараметров, свечей MOEX и доменного инварианта перегрузки (`congestion == 1 -> latency >= 145.0 мс`).
5. **Referential Integrity** — проверка принадлежности `tower_id` справочнику активных станций `{1, 2, 3, 4, 5}` и попадания меток времени в окно внешних источников ($\pm 3$ ч).
6. **Freshness** — контроль попадания временных меток в целевое окно наблюдения.

Невалидные записи не отбрасываются молча и не искажают витрины, а изолируются в `quarantine.quarantine_records` с сохранением исходного JSON (`raw_payload`) и кодов сработавших правил.

### 3. Слой Silver (`data/silver/` + `schema silver`)
* `silver.telecom_clean` (**3 605 строк**) и `silver.dim_towers` (**5 строк**) — нормализация времени в `Europe/Moscow`, детерминированная дедупликация с разрешением поздних записей по `ingested_at`.
* `silver.weather_hourly` (**744 строки**) — почасовая метеосетка с категоризацией погоды (`ext_weather_category`) и флагом неблагоприятных условий (`is_bad_weather`).
* `silver.news_hourly` (**743 строки**) и `silver.news_events_hourly` (**743 строки**) — почасовые агрегаты инфополя со скользящим 24-часовым z-score (`closed='left'`) и флагом новостного всплеска (`mentions_spike`).
* `silver.moex_hourly` (**744 строки**) — развёртка 295 торговых свечей на полную календарную сетку 744 часов; цена закрытия `close` протянута через `ffill` с явным флагом `is_moex_trading_hour` (внеторговые `open/high/low/value/volume` сохранены как `NULL`).
* `silver.enriched_telecom` (**3 605 строк × 49 колонок**) — объединённая таблица телеметрии и внешнего контекста (`LEFT JOIN` по `hour_ts` и `tower_id`).

### 4. Слой Gold (`data/gold/` + `schema gold`)
* `gold.mart_cell_kpi_hourly` (**3 605 строк × 61 колонка**) — почасовые KPI базовых станций с дельтами (`*_delta_1h`, `*_delta_24h`, `*_vs_ma24h`), флагом деградации (`degradation_flag`) и скользящими 24-часовыми корреляциями (`corr_users_latency_roll24h`, `corr_news_latency_roll24h`).
* `gold.mart_tower_aggregates` (**5 строк × 25 колонок**) — сводный профиль каждой базовой станции (нагрузка `mean/p95/min/max`, доли часов перегрузки и деградации, коэффициент доступности `availability_share` и скалярные корреляции с внешними факторами).
* `gold.mart_dq_incidents` (**23 строки × 13 колонок**) — реестр всех 23 правил DQ с количеством инцидентов, долей брака, статусом (`PASSED` / `INCIDENT`) и номерами примеров бракованных строк.

---

## 📈 Ключевые аналитические выводы (по результатам BI-дашборда)

По итогам расчёта витрин Gold за период 01.01.2025 – 31.01.2025 (3 605 часовых срезов по 5 базовым станциям) выявлены следующие закономерности:

1. **Общий уровень SLA и доля перегрузок:** средняя скорость загрузки по сети составляет **52.1 Мбит/с**, средняя задержка — **105.1 мс**. Критические перегрузки (`latency >= 145 мс`) фиксируются в **5.6% часов** (203 из 3 605 наблюдений).
2. **Дисбаланс нагрузки между базовыми станциями:** наибольшее число часов перегрузки приходится на **вышку №4 (48 ч)** и **вышку №2 (45 ч)**, тогда как **вышка №3** испытывает минимальную нагрузку (**33 ч**, на 31% ниже лидера). Вышки №4 и №2 — приоритетные кандидаты на расширение ёмкости.
3. **Влияние погодного контекста (Open-Meteo):** в периоды снегопада (`Snow`) медианная задержка возрастает до **~115 мс** (против ~103 мс в ясную погоду `Clear`), а 75-й перцентиль достигает ~158 мс. При этом погодный фактор работает как катализатор деградации в часы пикового трафика, а не как единственная причина сбоев.
4. **Контроль качества данных (Quality Gate):** на очищенном потоке все **23 правила DQ** по 5 источникам (31 299 событий GDELT, 8 287 новостей, 744 погодных среза, 295 торговых свечей MOEX и 3 605 записей телеметрии) пройдены без инцидентов (`0 / 23`), а режим `--inject-dirty-sample` подтверждает изоляцию аномалий в слой `quarantine`.

---

## 📊 Скриншоты работы системы и BI-дашборда

### 1. Оркестрация в Apache Airflow (`telecom_context_pipeline`)
![Apache Airflow DAG](docs/screenshots/airflow_dag.png)
*Успешный прогон DAG `telecom_context_pipeline` в Apache Airflow (`ingestion_bronze` → `quality_gate` → `silver_transform` → `gold_marts`) с записью всех слоёв Medallion в PostgreSQL.*

### 2. Выполнение сквозного ETL-конвейера и Quality Gate
![Запуск ETL-пайплайна](docs/screenshots/pipeline_run.png)
*Лог выполнения `python -m src.run_pipeline`: загрузка 5 источников в Bronze, проверка 23 правил DQ, обогащение в Silver и материализация 3 витрин Gold в PostgreSQL.*

### 3. Интерактивный BI-дашборд: Обзор KPI сети и анализ влияния внешних факторов
![Дашборд — Обзор KPI](docs/screenshots/dashboard_kpi.png)
*Динамика дельт скорости загрузки, задержки и числа абонентов на фоне котировок MOEX и погодных условий с маркерами `is_bad_weather`.*

### 4. Профиль базовых станций и мониторинг качества данных (Quarantine & DQ)
![Дашборд — Качество данных](docs/screenshots/dashboard_dq.png)
*Сравнительный анализ 5 базовых станций (`mart_tower_aggregates`) и операционный контроль правил DQ (`mart_dq_incidents`) с перехватом аномалий в карантин.*

---

## 📂 Структура репозитория

```text
telecom-de-pipeline/
├── config/
│   └── pipeline_config.yaml               # Единая конфигурация путей, БД, порогов DQ и признаков
├── dags/
│   └── telecom_context_pipeline_dag.py    # Apache Airflow DAG (ingestion -> dq -> silver -> gold)
├── data/
│   ├── raw/                               # Слой Bronze: исходные CSV и JSON (хранятся в Git)
│   │   ├── telecom/                       # Телеметрия базовых станций сотовой связи
│   │   └── external/                      # Погода, новости и события GDELT, котировки MOEX
│   ├── processed/                         # Промежуточные артефакты обработки
│   ├── silver/                            # Слой Silver: очищенные и обогащённые Parquet (gitignored)
│   ├── gold/                              # Слой Gold: целевые аналитические витрины Parquet (gitignored)
│   └── quarantine/                        # Карантин невалидных записей и сводка DQ (gitignored)
├── docs/
│   ├── data_contracts.md                  # Схемы и контракты слоёв Bronze / Silver / Gold
│   ├── data_lineage.md                    # Карта потоков данных и сквозной пример трассировки брака
│   ├── data_sources.md                    # Описание источников данных и API
│   ├── implementation_plan.md             # План реализации пайплайна
│   └── screenshots/                       # Скриншоты работы пайплайна и дашборда для README
├── notebooks/
│   └── 01_eda_raw_profiling.ipynb         # EDA, разведочный анализ корреляций и визуализация
├── sql/
│   ├── 00_init_schemas.sql                # DDL-инициализация схем silver и gold
│   └── analytics_queries.sql              # Готовые аналитические SQL-запросы к витринам Gold
├── src/
│   ├── ingestion/                         # Выгрузка внешних API и загрузка в Bronze
│   │   ├── external_loader.py
│   │   ├── fetch_external.py
│   │   └── telecom_loader.py
│   ├── quality/                           # Движок правил DQ (23 правила) и маршрутизация в карантин
│   │   ├── rules.py
│   │   └── validator.py
│   ├── transformations/                   # Очистка, дедупликация, приведение сетки (1h) и обогащение
│   │   ├── clean_external.py
│   │   ├── clean_telecom.py
│   │   └── enrich_silver.py
│   ├── marts/                             # Построение 3 витрин слоя Gold
│   │   ├── mart_cell_kpi_hourly.py
│   │   ├── mart_tower_aggregates.py
│   │   └── mart_dq_incidents.py
│   ├── utils/                             # Конфиг (Pydantic), логирование, атомарный I/O и PostgreSQL
│   │   ├── config.py
│   │   ├── db.py
│   │   ├── io.py
│   │   └── logger.py
│   └── run_pipeline.py                    # Единый CLI-оркестратор сквозного конвейера
├── streamlit_app/                         # Многостраничный BI-дашборд на Streamlit + Plotly
│   ├── Home.py                            # Главная страница дашборда
│   ├── README.md                          # Инструкция по расчёту витрин и запуску Streamlit
│   └── pages/
│       ├── 1_KPI_Hourly.py                # Почасовые KPI вышек и внешний фон (MOEX / погода)
│       ├── 2_Tower_Aggregates.py          # Агрегаты, доступность и корреляции по вышкам
│       └── 3_DQ_Monitor.py                # Мониторинг 23 правил Quality Gate и аудит карантина
├── tests/
│   └── test_pipeline.py                   # Unit- и интеграционные тесты pytest (DQ, карантин, идемпотентность)
├── Dockerfile.airflow                     # Кастомный образ Apache Airflow с зависимостями проекта
├── docker-compose.yml                     # Развёртывание PostgreSQL 16 и Apache Airflow в Docker
├── .env.example                           # Шаблон переменных окружения для подключения к БД
├── .gitignore                             # Исключения Git (.env, кэши, генерируемые Parquet)
├── Presentation Telecom & External Context Data Pipeline.pptx # Презентация проекта для защиты
├── README.md                              # Основная документация проекта
└── requirements.txt                       # Зависимости Python
```

---

## 🚀 Быстрый старт

### 1. Клонировать репозиторий и создать виртуальное окружение
```bash
git clone https://github.com/Polyakovoa/telecom-de-pipeline.git
cd telecom-de-pipeline
python -m venv .venv
source .venv/Scripts/activate  # для Windows Git Bash (или source .venv/bin/activate на Linux/macOS)
pip install -r requirements.txt
```

### 2. Настроить переменные окружения и поднять PostgreSQL 16 + Apache Airflow в Docker
```bash
cp .env.example .env
docker compose up -d
docker compose ps  # убедиться, что контейнеры postgres и airflow в статусе healthy/running
```
При первом запуске PostgreSQL автоматически инициализирует целевые схемы из `sql/00_init_schemas.sql`, а веб-интерфейс Apache Airflow будет доступен на `http://localhost:8080`.

### 3. Подготовить / обновить слой Bronze (`data/raw/`)
* Исходный датасет телекома уже размещён в `data/raw/telecom/`.
* Внешние данные в `data/raw/external/` уже подготовлены, но при необходимости их можно полностью пересобрать из открытых API (Open-Meteo, MOEX ISS, GDELT 2.0) за нужный диапазон дат:
  ```bash
  python -m src.ingestion.fetch_external --start-date 2025-01-01 --end-date 2025-01-31 --sources all
  ```

### 4. Запустить сквозной ETL-конвейер (`Bronze -> Quarantine -> Silver -> Gold`)
```bash
# Штатный прогон с записью Parquet и загрузкой всех слоёв в PostgreSQL
python -m src.run_pipeline

# Прогон без подключения к PostgreSQL (только локальные Parquet-файлы)
python -m src.run_pipeline --no-db

# Демонстрационный прогон с инъекцией синтетического брака для проверки карантина
python -m src.run_pipeline --inject-dirty-sample && python -m src.run_pipeline
```

### 5. Запустить автотесты и интерактивный BI-дашборд
```bash
# Прогон unit- и интеграционных тестов (DQ, карантин, дедупликация, идемпотентность)
pytest -v

# Запуск многостраничного аналитического дашборда (откроется на http://localhost:8501)
streamlit run streamlit_app/Home.py
```

---

## 🔍 Примеры аналитических запросов (`sql/analytics_queries.sql`)

Готовые SQL-запросы для проверки витрин в PostgreSQL находятся в файле [`sql/analytics_queries.sql`](sql/analytics_queries.sql), включая:
* сводный профиль базовых станций и корреляции с погодой, новостным фоном и торговыми часами MOEX;
* группировку KPI радиосети по погодным категориям Open-Meteo (`is_bad_weather`) и всплескам GDELT (`mentions_spike`);
* топ-15 часов с максимальным скачком задержки относительно 24-часового скользящего среднего (`latency_vs_ma24h`);
* операционный аудит правил качества данных (`gold.mart_dq_incidents`) и записей в карантине (`quarantine.quarantine_records`).