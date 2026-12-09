# Внешние источники данных (Bronze Layer Ingestion)

Документ описывает происхождение, API-эндпоинты, параметры фильтрации, частоту обновления и лицензионные условия для всех внешних наборов данных в директории `data/raw/external/`.

Воспроизводимый сбор реализован в скрипте: `src/ingestion/fetch_external.py`.

---

## 1. Сводная матрица источников

| Файл в Bronze | Источник / Провайдер | Протокол / API | География и фильтр | Частота исходника | Лицензия |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `weather.csv` | **Open-Meteo** (Historical Weather API) | REST JSON | Москва (`55.7558° N, 37.6173° E`) | 1 час (`hourly`) | CC BY 4.0 (бесплатно, без ключа) |
| `moex.csv` | **Московская биржа** (MOEX ISS API) | REST JSON | Индекс Мосбиржи (`IMOEX`) | 1 час (`interval=60`), торговые часы | Открытые данные MOEX ISS (с задержкой) |
| `news_events.csv` | **GDELT Project 2.0** (Events Table) | HTTP CSV.ZIP | Москва (`ActionGeo_CountryCode='RS'`, `ADM1='RS48'`) | 15 минут (агрегация до 1 ч) | Открытые данные GDELT (бесплатно) |
| `news.csv` | **GDELT Project 2.0** (агрегация URL из Events) | Производная витрина | Уникальные новостные URL по Москве | 15 минут (агрегация до 1 ч) | Открытые данные GDELT |

---

## 2. Детальная спецификация API и параметров выгрузки

### 2.1. Метеоданные Москвы (`weather.csv`)
* **Провайдер:** Open-Meteo Historical Weather API (модель реанализа ERA5 / ERA5-Land).
* **Базовый URL:** `https://archive-api.open-meteo.com/v1/archive`
* **Параметры запроса:**
  * `latitude=55.7558`, `longitude=37.6173` (центр Москвы)
  * `start_date=2025-01-01`, `end_date=2025-01-31`
  * `timezone=Europe/Moscow`
  * `wind_speed_unit=kmh`
  * `hourly=temperature_2m,relative_humidity_2m,apparent_temperature,precipitation,rain,snowfall,snow_depth,weather_code,pressure_msl,cloud_cover,wind_speed_10m,wind_gusts_10m,wind_direction_10m`
* **Обогащение при сохранении в Bronze:**
  * На основе стандартного кода погоды WMO (`weather_code`) формируется укрупнённая категория `weather_category`:
    * `Clear` (ясно / облачно без осадков: коды `0–3`, `45`, `48`),
    * `Rain` (дождь / морось: коды `51–67`, `80–82`),
    * `Snow` (снег / метель: коды `71–77`, `85–86`).

---

### 2.2. Индекс Московской биржи (`moex.csv`)
* **Провайдер:** Информационно-статистический сервер Московской биржи (MOEX ISS).
* **Базовый URL:** `https://iss.moex.com/iss/engines/stock/markets/index/securities/IMOEX2/candles.json`
* **Параметры запроса:**
  * `from=2025-01-01`
  * `till=2025-01-31`
  * `interval=60` (часовые свечи)
  * `iss.meta=off`
* **Особенности выгрузки:**
  * API отдаёт время начала свечи `begin` в московском времени (`Europe/Moscow`), которое переименовывается в `timestamp`.
  * Для фондового индекса `IMOEX` биржа транслирует денежный оборот (`value`, руб.), а объём в лотах (`volume`) всегда равен `0`.
  * Данные присутствуют только в торговые сессии (старт торгов в 2025 году — 3 января в `10:00`, выходные и ночные часы отсутствуют).

---

### 2.3. События и новостной поток по Москве (`news_events.csv`, `news.csv`)
* **Провайдер:** The GDELT Project (Global Database of Events, Language, and Tone), поток **GDELT 2.0 Events** (обновление каждые 15 минут).
* **Реестр файлов:** `http://data.gdeltproject.org/gdeltv2/masterfilelist.txt` (архивы вида `YYYYMMDDHHMMSS.export.CSV.zip`).
* **Правила фильтрации при сборе:**
  * Временной диапазон по `DATEADDED` (UTC): с `2025-01-01 00:00:00` по `2025-01-31 23:45:00` (в пересчёте на `Europe/Moscow` — до `2025-02-01 02:30:00`).
  * Географический фильтр по месту события: `ActionGeo_CountryCode == "RS"` (Россия) и `ActionGeo_ADM1Code == "RS48"` (г. Москва по классификатору FIPS 10-4).
* **Формирование двух таблиц слоя Bronze:**
  1. `news_events.csv` — очищенные события GDELT по Москве (`event_id`, акторы, коды CAMEO, `goldstein`, метрики упоминаний, тональность `avg_tone`, геолокация, `source_url`, метки времени `seen_utc` и `timestamp` в MSK).
  2. `news.csv` — агрегация уникальных публикаций по ключу `(source_url, seen_utc)` с подсчётом числа извлечённых событий (`events`) и средней тональности статьи (`avg_tone`). Полнота выгрузки фиксируется в `fetch_summary.json`.