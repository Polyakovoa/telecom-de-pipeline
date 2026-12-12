# Data Lineage и архитектура движения данных (`telecom-de-pipeline`)

Документ описывает сквозной путь данных от пяти гетерогенных источников через слои **Bronze -> Quarantine -> Silver -> Gold**, правила приведения гранулярности, политику обработки аномалий и трассировку жизненного цикла одной бракованной записи.

---

## 1. Схема потоков данных (End-to-End Lineage)

```text
+---------------------------------------------------------------------------------------------------+
|                                   ИСТОЧНИКИ ДАННЫХ (RAW / BRONZE)                                 |
+-------------------+-------------------+-------------------+-------------------+-------------------+
| Telecom Telemetry | Open-Meteo API    | GDELT 2.0 DOC API | GDELT 2.0 Events  | MOEX ISS API      |
| (CSV, 3 605 rows) | (CSV, 744 rows)   | (CSV, 8 287 rows) | (CSV, 31 299 rows)| (CSV, 295 rows)   |
| 1h x 5 towers     | 1h (Moscow)       | irregular articles| irregular events  | 1h trading candles|
+---------+---------+---------+---------+---------+---------+---------+---------+---------+---------+
          |                   |                   |                   |                   |
          v                   v                   v                   v                   v
+---------------------------------------------------------------------------------------------------+
|                           BRONZE LAYER (PostgreSQL: schema `bronze`)                              |
|  bronze.telecom_raw | bronze.weather_raw | bronze.news_raw | bronze.news_events_raw | bronze.moex_raw
|  + метаданные загрузки: batch_id, ingested_at (UTC), source_file, _source_row_num                 |
+-------------------------------------------------+-------------------------------------------------+
                                                  |
                                                  v
+---------------------------------------------------------------------------------------------------+
|                        QUALITY GATE (23 правила по 6 категориям DQ)                               |
|  1. Schema   2. Completeness   3. Uniqueness   4. Validity + Invariants   5. Referential   6. Freshness
+-----------------------------------+-----------------------------------+---------------------------+
                                    | (Валидные строки)                 | (Нарушения контракта)
                                    v                                   v
+-------------------------------------------------------+   +---------------------------------------+
|         SILVER LAYER (Parquet + schema `silver`)      |   | QUARANTINE LAYER (Parquet + `quarantine`)|
|                                                       |   |                                       |
|  silver.telecom_clean (3 605) & dim_towers (5)        |   | quarantine.quarantine_records         |
|  silver.weather_hourly (744)                          |   | quarantine.dq_run_summary (23 rules)  |
|  silver.news_hourly (743)                             |   +-------------------+-------------------+
|  silver.news_events_hourly (743)                      |                       |
|  silver.moex_hourly (744, hourly grid + ffill close)  |                       |
|                         |                             |                       |
|                         v                             |                       |
|  silver.enriched_telecom (3 605 x 49 cols)            |                       |
|  LEFT JOIN по (hour_ts) и (tower_id)                  |                       |
+-------------------------+-----------------------------+                       |
                          |                                                     |
                          v                                                     v
+---------------------------------------------------------------------------------------------------+
|                             GOLD LAYER (Parquet + schema `gold`)                                  |
|                                                                                                   |
|  1. gold.mart_cell_kpi_hourly (3 605 x 61)  — почасовая витрина KPI базовых станций и контекста   |
|  2. gold.mart_tower_aggregates (5 x 25)      — профиль каждой из 5 базовых станций за весь период  |
|  3. gold.mart_dq_incidents (23 x 13)        — реестр правил DQ, счётчики инцидентов и примеры     |
+---------------------------------------------------------------------------------------------------+
```

---

## 2. Матрица трансформаций по слоям

| Слой | Таблица / Артефакт | Ключ (Grain) | Основные преобразования |
| :--- | :--- | :--- | :--- |
| **Bronze** | `bronze.telecom_raw` | `(batch_id, _source_row_num)` | Фиксация сырых записей без изменения значений, добавление `batch_id`, `ingested_at`, `source_file`. |
| **Bronze** | `bronze.weather_raw`, `news_raw`, `news_events_raw`, `moex_raw` | `(batch_id, _source_row_num)` | Аналогичная фиксация 4 внешних источников контекста в `schema bronze`. |
| **Quarantine** | `quarantine.quarantine_records` | `(batch_id, source_name, source_row_num)` | Изоляция записей, не прошедших хотя бы 1 из 23 правил DQ; сохранение `dq_rule_failed`, `dq_category`, `dq_reason`, `raw_payload` (JSON). |
| **Quarantine** | `quarantine.dq_run_summary` | `(batch_id, rule_id)` | Агрегация статистики срабатываний по каждому из 23 правил за запуск. |
| **Silver** | `silver.telecom_clean` | `(hour_ts, tower_id)` | Приведение времени к `Europe/Moscow`, переименование `weather -> telecom_weather`, детерминированная дедупликация (`ORDER BY ingested_at DESC`). |
| **Silver** | `silver.dim_towers` | `(tower_id)` | Выделение справочника активных базовых станций (`tower_id` 1..5). |
| **Silver** | `silver.weather_hourly` | `(hour_ts)` | Выравнивание на почасовую сетку `Europe/Moscow`, расчёт `ext_weather_category` и флага `is_bad_weather`. |
| **Silver** | `silver.news_hourly` | `(hour_ts)` | Дедупликация статей по `(url, seen_utc)`, агрегация в часовые окна (`news_count`, `avg_tone_news`, `events_sum`, `domains_unique`). |
| **Silver** | `silver.news_events_hourly` | `(hour_ts)` | Дедупликация событий по `event_id`, часовая агрегация, расчёт скользящего z-score (`24h`) и флага всплеска `mentions_spike`. |
| **Silver** | `silver.moex_hourly` | `(hour_ts)` | Развёртка торговых свечей на полную календарную сетку 744 часов; `moex_close` протянут через `ffill` с сохранением флага `is_moex_trading_hour` (внеторговые `open/high/low/volume` оставлены `NULL`). |
| **Silver** | `silver.enriched_telecom` | `(hour_ts, tower_id)` | Обогащение телеметрии контекстом через `LEFT JOIN` по `hour_ts` и `tower_id` (3 605 строк x 49 колонок). |
| **Gold** | `gold.mart_cell_kpi_hourly` | `(hour_ts, tower_id)` | Расчёт бизнес-KPI (`ul_dl_ratio`, `throughput_per_user`, `congestion_risk_score`), календарных признаков (`is_weekend`, `is_peak_hour`), скользящих средних (`3h`, `24h`) и дельт к норме вышки. |
| **Gold** | `gold.mart_tower_aggregates` | `(tower_id)` | Сводный профиль 5 базовых станций: доля часов перегрузки, KPI в разрезе `is_bad_weather`, `mentions_spike` и `is_moex_trading_hour`. |
| **Gold** | `gold.mart_dq_incidents` | `(batch_id, rule_id)` | Реестр всех 23 правил DQ с количеством инцидентов, долей брака, критичностью (`severity`) и примерами срабатываний (`sample_reasons`). |

---

## 3. Сквозной пример трассировки бракованной строки (End-to-End Trace)

Ниже прослежен путь синтетической некорректной записи, внедряемой при запуске конвейера в демонстрационном режиме (`python -m src.run_pipeline --inject-dirty-sample`):

1. **Вход в Bronze (`bronze.telecom_raw`):**
   Поступает запись телеметрии со следующими атрибутами:
   ```json
   {
     "timestamp": "2025-01-15 12:00:00",
     "tower_id": 99,
     "users_connected": -15,
     "download_speed": 42.5,
     "upload_speed": 15.0,
     "latency": 30.0,
     "weather": "Clear",
     "congestion": 1,
     "_source_row_num": 3606
   }
   ```
2. **Проверка на Quality Gate (`src/quality/validator.py`):**
   Модуль валидации прогоняет строку через все правила потока `telecom` и фиксирует сразу **три независимых нарушения**:
   * `TEL_VALID_002` *(Validity)* — `users_connected = -15 < 0` (нарушение физического диапазона);
   * `TEL_VALID_003` *(Validity / Domain Invariant)* — при `congestion = 1` задержка `latency = 30.0 мс < 145.0 мс` (нарушение бизнес-инварианта перегрузки соты);
   * `TEL_REF_001` *(Referential Integrity)* — `tower_id = 99` отсутствует в справочнике допустимых станций `{1, 2, 3, 4, 5}`.
3. **Маршрутизация в Quarantine (`quarantine.quarantine_records`):**
   * Запись **исключается** из `valid_df` (не попадает в `silver.telecom_clean`, `silver.enriched_telecom` и не искажает средние KPI базовых станций в `gold.mart_cell_kpi_hourly`).
   * Запись сохраняется в `quarantine.quarantine_records` и `data/quarantine/telecom_quarantine.parquet` с полями:
     * `dq_rule_failed = "TEL_VALID_002; TEL_VALID_003; TEL_REF_001"`
     * `dq_category = "validity; referential"`
     * `raw_payload` — полный исходный JSON строки для последующего разбора инженером.
4. **Отражение в витрине мониторинга (`gold.mart_dq_incidents`):**
   * В итоговой витрине Gold счётчики `incidents_count` по правилам `TEL_VALID_002`, `TEL_VALID_003` и `TEL_REF_001` увеличиваются, статус правил переходит в `FAIL`, а в колонке `sample_reasons` отображается диагностическая причина отклонения для BI-дашборда.

---

## 4. Идемпотентность и обработка поздних данных (Late-Arriving Data)

* **Идемпотентность:** повторный запуск `python -m src.run_pipeline` с теми же входными данными формирует идентичные наборы записей и значений метрик во всех слоях `Silver` и `Gold` без дублирования строк (перезапись витрин в режиме `replace`, детерминированная сортировка перед дедупликацией).
* **Late-arriving records:** при поступлении в батче обновлённой версии записи с тем же бизнес-ключом `(timestamp, tower_id)`, но более поздней меткой загрузки `ingested_at`, правило дедупликации в `silver.telecom_clean` оставляет самую актуальную версию записи.
