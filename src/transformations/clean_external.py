"""
Этап 5 (Bronze -> Silver): очистка и почасовая агрегация внешнего контекста.

Вход (data/raw/external/):      Выход (data/silver/), ключ везде hour_ts:
    weather.csv                     weather_hourly.parquet
    news.csv                        news_hourly.parquet
    news_events.csv                 news_events_hourly.parquet
    moex.csv                        moex_hourly.parquet

Запуск из корня репозитория:
    python -m src.transformations.clean_external

Все временные метки приводятся к datetime64[ns, Europe/Moscow], событийные источники
округляются вниз до часа (floor('1h')). Каждая функция принимает необязательный
DataFrame, чтобы оркестратор мог передать valid_df после Quality Gate; по умолчанию
читается CSV из Bronze.
"""

from pathlib import Path

import pandas as pd

from src.transformations.clean_telecom import (
    HOUR_FREQ,
    TS_FORMAT,
    TZ,
    cast_numeric,
    dedupe_keep_last,
    print_summary,
    require_columns,
    to_moscow_ts,
)
from src.utils.io import read_csv_raw, write_parquet_idempotent
from src.utils.logger import get_logger

logger = get_logger(__name__)

RAW_WEATHER_PATH = Path("data/raw/external/weather.csv")
RAW_NEWS_PATH = Path("data/raw/external/news.csv")
RAW_NEWS_EVENTS_PATH = Path("data/raw/external/news_events.csv")
RAW_MOEX_PATH = Path("data/raw/external/moex.csv")

SILVER_WEATHER_PATH = Path("data/silver/weather_hourly.parquet")
SILVER_NEWS_PATH = Path("data/silver/news_hourly.parquet")
SILVER_NEWS_EVENTS_PATH = Path("data/silver/news_events_hourly.parquet")
SILVER_MOEX_PATH = Path("data/silver/moex_hourly.parquet")

# --- Пороги неблагоприятной погоды (is_bad_weather) --------------------------------
# Кандидаты на перенос в config/pipeline_config.yaml (например, в секцию
# transformations.bad_weather); сам конфиг этим модулем не меняется.
BAD_WEATHER_PRECIPITATION_MM = 5.0  # осадки за час, мм
BAD_WEATHER_WIND_SPEED_KMH = (
    54.0  # порывы ветра на 10 м (wind_gusts_10m), км/ч (= 15 м/с; в weather.csv единицы км/ч)
)
BAD_WEATHER_TEMPERATURE_C = -15.0  # температура воздуха, °C
# Коды WMO: 71-77 снег, 85-86 снежные ливни, 95-99 гроза.
BAD_WEATHER_WMO_CODES = frozenset({*range(71, 78), 85, 86, *range(95, 100)})

# --- Всплески упоминаний (mentions_spike) ------------------------------------------
SPIKE_WINDOW = "24h"
SPIKE_MIN_PERIODS = 6
SPIKE_Z_THRESHOLD = 2.0
SPIKE_COLUMNS = ("events_count", "mentions_sum")

# --- Почасовая сетка для MOEX: полный январь 2025 (docs/data_contracts.md, 2.2) -----
# Задана константами, чтобы модуль не зависел от порядка запуска с clean_telecom.
GRID_START = "2025-01-01 00:00:00"
GRID_END = "2025-01-31 23:00:00"

# Типы Silver по docs/data_contracts.md, раздел 2.2 (порядок колонок как в контракте).
WEATHER_DTYPES = {
    "temperature_2m": "float32",
    "relative_humidity_2m": "int16",
    "apparent_temperature": "float32",
    "precipitation": "float32",
    "rain": "float32",
    "snowfall": "float32",
    "snow_depth": "float32",
    "weather_code": "int16",
    "pressure_msl": "float32",
    "cloud_cover": "int16",
    "wind_speed_10m": "float32",
    "wind_gusts_10m": "float32",
    "wind_direction_10m": "int16",
}
WEATHER_RAW_COLUMNS = ["timestamp", *WEATHER_DTYPES, "weather_category"]
WEATHER_SILVER_COLUMNS = [
    "timestamp",
    "hour_ts",
    *WEATHER_DTYPES,
    "ext_weather_category",
    "is_bad_weather",
]

NEWS_RAW_COLUMNS = ["url", "timestamp", "seen_utc", "domain", "events", "avg_tone"]
NEWS_PK = ["url", "seen_utc"]
NEWS_DTYPES = {"events": "int32", "avg_tone": "float32"}

# Типы Silver по docs/data_contracts.md, раздел 2.4.
EVENTS_NUMERIC_DTYPES = {
    "event_id": "int64",
    "quad_class": "int8",
    "goldstein": "float32",
    "num_mentions": "int32",
    "num_sources": "int32",
    "num_articles": "int32",
    "avg_tone": "float32",
}
# Строковые поля читаются с dtype=str: коды CAMEO лежат в CSV с ведущими нулями
# ('043', '04'), и чтение по умолчанию превращает их в числа.
EVENTS_STRING_COLUMNS = [
    "actor1",
    "actor2",
    "event_code",
    "event_root_code",
    "action_geo",
    "action_country",
    "action_adm1",
    "source_url",
    "domain",
]
EVENTS_TIME_COLUMNS = ["date_added", "seen_utc", "timestamp"]
EVENTS_RAW_COLUMNS = [*EVENTS_NUMERIC_DTYPES, *EVENTS_STRING_COLUMNS, *EVENTS_TIME_COLUMNS]
EVENTS_DATE_ADDED_FORMAT = "%Y%m%d%H%M%S"

MOEX_DTYPES = {
    "open": "float32",
    "high": "float32",
    "low": "float32",
    "close": "float32",
    "value": "float64",
    "volume": "int64",
}
MOEX_RAW_COLUMNS = ["timestamp", *MOEX_DTYPES]
MOEX_SILVER_COLUMNS = ["hour_ts", *MOEX_DTYPES, "is_moex_trading_hour"]


def _to_utc_ts(values: pd.Series, fmt: str, column: str) -> pd.Series:
    """Приводит колонку времени к datetime64[ns, UTC]; пустые и нераспознанные значения -- ошибка."""
    if pd.api.types.is_datetime64_any_dtype(values):
        ts = values.dt.tz_localize("UTC") if values.dt.tz is None else values.dt.tz_convert("UTC")
    else:
        ts = pd.to_datetime(values.astype(str), format=fmt, errors="coerce", utc=True)

    bad = int(ts.isna().sum())
    if bad:
        raise ValueError(f"[{column}] {bad:,} значений пусты или не соответствуют формату '{fmt}'")
    return ts.dt.as_unit("ns")


# Weather
def clean_weather(
    df_raw: pd.DataFrame | None = None,
    raw_path: str | Path = RAW_WEATHER_PATH,
) -> pd.DataFrame:
    """
    Почасовые метеопризнаки Москвы (ключ hour_ts).

    * timestamp -> datetime64[ns, Europe/Moscow], hour_ts = floor('1h');
    * числовые типы по контракту (float32 / int16);
    * weather_category -> ext_weather_category (не конфликтует с telecom_weather);
    * is_bad_weather = 1, если осадки, ветер или мороз выходят за пороги BAD_WEATHER_*
      либо weather_code входит в BAD_WEATHER_WMO_CODES;
    * дедупликация: сортировка по timestamp, keep='last' по hour_ts. Для почасового
      источника это то же, что дедупликация по timestamp, и дополнительно гарантирует
      уникальность ключа джойна.
    """
    if df_raw is None:
        df_raw = read_csv_raw(raw_path)
    require_columns(df_raw, WEATHER_RAW_COLUMNS, "weather")
    rows_in = len(df_raw)

    df = df_raw.copy()
    df["timestamp"] = to_moscow_ts(df["timestamp"], "weather.timestamp")
    df["hour_ts"] = df["timestamp"].dt.floor(HOUR_FREQ)
    df = cast_numeric(df, WEATHER_DTYPES, "weather")
    df = df.rename(columns={"weather_category": "ext_weather_category"})
    df["ext_weather_category"] = df["ext_weather_category"].astype("string")

    is_bad = (
        (df["precipitation"] > BAD_WEATHER_PRECIPITATION_MM)
        | (df["wind_gusts_10m"] > BAD_WEATHER_WIND_SPEED_KMH)
        | (df["temperature_2m"] < BAD_WEATHER_TEMPERATURE_C)
        | df["weather_code"].isin(BAD_WEATHER_WMO_CODES)
    )
    df["is_bad_weather"] = is_bad.astype("int8")

    df = dedupe_keep_last(df, key=["hour_ts"], order_by=["timestamp"], source="weather")
    df = df[WEATHER_SILVER_COLUMNS]

    bad_hours = int(df["is_bad_weather"].sum())
    bad_share = bad_hours / len(df) if len(df) else 0.0
    logger.info(
        f"[weather] строк до/после: {rows_in:,} -> {len(df):,}; "
        f"hour_ts: {df['hour_ts'].min()} .. {df['hour_ts'].max()}; "
        f"is_bad_weather=1: {bad_hours:,} ч ({bad_share:.2%})"
    )
    return df


# GDELT: news
def clean_news(
    df_raw: pd.DataFrame | None = None,
    raw_path: str | Path = RAW_NEWS_PATH,
) -> pd.DataFrame:
    """
    Типизация новостных публикаций (PK: url, seen_utc).

    timestamp -> datetime64[ns, Europe/Moscow], seen_utc -> datetime64[ns, UTC],
    hour_ts = timestamp.floor('1h'). Таблица живёт в памяти: в Silver сохраняется
    только почасовой агрегат (aggregate_news_hourly).
    """
    if df_raw is None:
        df_raw = read_csv_raw(raw_path, dtype={"url": str, "domain": str})
    require_columns(df_raw, NEWS_RAW_COLUMNS, "news")

    df = df_raw.copy()
    df["timestamp"] = to_moscow_ts(df["timestamp"], "news.timestamp")
    df["seen_utc"] = _to_utc_ts(df["seen_utc"], TS_FORMAT, "news.seen_utc")
    df["hour_ts"] = df["timestamp"].dt.floor(HOUR_FREQ)
    df = cast_numeric(df, NEWS_DTYPES, "news")
    df[["url", "domain"]] = df[["url", "domain"]].astype("string")

    return dedupe_keep_last(df, key=NEWS_PK, order_by=["timestamp", "url"], source="news")


def aggregate_news_hourly(news: pd.DataFrame) -> pd.DataFrame:
    """
    Почасовые метрики новостного фона (ключ hour_ts).

    Часы без публикаций в таблицу не попадают (нулями не заполняются): после LEFT JOIN
    к телеметрии в них будет NULL, то есть «данных нет», а не «ноль новостей».
    """
    hourly = (
        news.groupby("hour_ts", as_index=False)
        .agg(
            news_count=("url", "count"),
            avg_tone_news=("avg_tone", "mean"),
            events_sum=("events", "sum"),
            domains_unique=("domain", "nunique"),
        )
        .sort_values("hour_ts")
        .reset_index(drop=True)
    )
    hourly = hourly.astype(
        {
            "news_count": "int32",
            "avg_tone_news": "float32",
            "events_sum": "int64",
            "domains_unique": "int32",
        }
    )
    logger.info(
        f"[news] строк до/после агрегации: {len(news):,} -> {len(hourly):,}; "
        f"hour_ts: {hourly['hour_ts'].min()} .. {hourly['hour_ts'].max()}"
    )
    return hourly


# GDELT: news_events
def clean_news_events(
    df_raw: pd.DataFrame | None = None,
    raw_path: str | Path = RAW_NEWS_EVENTS_PATH,
) -> pd.DataFrame:
    """
    Типизация событий GDELT (PK: event_id).

    * event_code и event_root_code хранятся как string: CSV читается с dtype=str,
      ведущие нули ('043', '04') сохраняются;
    * actor1 / actor2 остаются NULL и не заполняются 'UNKNOWN' (заполнение при
      группировках -- решение аналитики в Gold). NULL считается только пустая ячейка:
      литералы вроде 'NA' не превращаются в пропуск;
    * date_added, seen_utc -> datetime64[ns, UTC]; timestamp -> datetime64[ns, Europe/Moscow];
      hour_ts = timestamp.floor('1h').

    Таблица живёт в памяти: в Silver сохраняется только почасовой агрегат.
    """
    if df_raw is None:
        str_cols = [*EVENTS_STRING_COLUMNS, "date_added"]
        df_raw = read_csv_raw(
            raw_path,
            dtype=dict.fromkeys(str_cols, str),
            keep_default_na=False,
            na_values=[""],
        )
    require_columns(df_raw, EVENTS_RAW_COLUMNS, "news_events")

    df = df_raw.copy()
    for col in ("event_code", "event_root_code"):
        if pd.api.types.is_numeric_dtype(df[col]):
            logger.warning(
                f"[news_events] колонка '{col}' пришла числом: ведущие нули уже потеряны выше по потоку"
            )

    df["timestamp"] = to_moscow_ts(df["timestamp"], "news_events.timestamp")
    df["seen_utc"] = _to_utc_ts(df["seen_utc"], TS_FORMAT, "news_events.seen_utc")
    df["date_added"] = _to_utc_ts(
        df["date_added"], EVENTS_DATE_ADDED_FORMAT, "news_events.date_added"
    )
    df["hour_ts"] = df["timestamp"].dt.floor(HOUR_FREQ)
    df = cast_numeric(df, EVENTS_NUMERIC_DTYPES, "news_events")
    df[EVENTS_STRING_COLUMNS] = df[EVENTS_STRING_COLUMNS].astype("string")

    df = dedupe_keep_last(
        df, key=["event_id"], order_by=["event_id", "timestamp"], source="news_events"
    )
    logger.info(
        f"[news_events] NULL в акторах оставлены как есть: actor1={int(df['actor1'].isna().sum()):,}, "
        f"actor2={int(df['actor2'].isna().sum()):,}"
    )
    return df


def add_mention_spikes(hourly: pd.DataFrame) -> pd.DataFrame:
    """
    Добавляет z-score для колонок SPIKE_COLUMNS и флаг mentions_spike.

    z = (x - mean) / std, где mean и std считаются по ПРЕДЫДУЩИМ 24 часам без текущего
    (rolling('24h', closed='left'), min_periods=6): всплеск не размывает собственную базу.
    mentions_spike = 1, если хотя бы один z > SPIKE_Z_THRESHOLD.

    Ограничения:
    * пока в предыдущих 24 часах меньше 6 наблюдений (начало выгрузки, длинные разрывы),
      z = NaN и флаг = 0;
    * при нулевом разбросе в окне z = NaN, флаг = 0;
    * часы без событий отсутствуют в таблице и в базу не входят (нулями не считаются);
    * окно 24 часа не убирает суточный ритм новостей: утренний рост относительно
      ночной базы тоже может давать срабатывания. Для строгого поиска аномалий
      нужна сезонная база (тот же час суток за предыдущие дни) -- это уже Gold.
    """
    hourly = hourly.sort_values("hour_ts").reset_index(drop=True)
    indexed = hourly.set_index("hour_ts")

    z_cols = []
    for col in SPIKE_COLUMNS:
        series = indexed[col].astype("float64")
        window = series.rolling(SPIKE_WINDOW, closed="left", min_periods=SPIKE_MIN_PERIODS)
        std = window.std()
        z = (series - window.mean()) / std.where(std > 0)
        hourly[f"{col}_z"] = z.to_numpy(dtype="float32")
        z_cols.append(f"{col}_z")

    hourly["mentions_spike"] = (hourly[z_cols] > SPIKE_Z_THRESHOLD).any(axis=1).astype("int8")
    return hourly


def aggregate_news_events_hourly(events: pd.DataFrame) -> pd.DataFrame:
    """Почасовые метрики потока событий GDELT (ключ hour_ts) с флагом всплесков."""
    hourly = (
        events.groupby("hour_ts", as_index=False)
        .agg(
            events_count=("event_id", "count"),
            avg_tone_events=("avg_tone", "mean"),
            goldstein_mean=("goldstein", "mean"),
            mentions_sum=("num_mentions", "sum"),
            articles_sum=("num_articles", "sum"),
            sources_sum=("num_sources", "sum"),
        )
        .astype(
            {
                "events_count": "int32",
                "avg_tone_events": "float32",
                "goldstein_mean": "float32",
                "mentions_sum": "int64",
                "articles_sum": "int64",
                "sources_sum": "int64",
            }
        )
    )
    hourly = add_mention_spikes(hourly)

    spikes = int(hourly["mentions_spike"].sum())
    spike_share = spikes / len(hourly) if len(hourly) else 0.0
    no_base = int(hourly["events_count_z"].isna().sum())
    logger.info(
        f"[news_events] строк до/после агрегации: {len(events):,} -> {len(hourly):,}; "
        f"hour_ts: {hourly['hour_ts'].min()} .. {hourly['hour_ts'].max()}; "
        f"mentions_spike=1: {spikes:,} ч ({spike_share:.2%}); часов без базы для z-score: {no_base:,}"
    )
    return hourly


# MOEX
def clean_moex(
    df_raw: pd.DataFrame | None = None,
    raw_path: str | Path = RAW_MOEX_PATH,
    grid_start: str = GRID_START,
    grid_end: str = GRID_END,
) -> pd.DataFrame:
    """
    Часовые свечи индекса Мосбиржи на непрерывной почасовой сетке (ключ hour_ts).

    * timestamp -> datetime64[ns, Europe/Moscow], hour_ts = floor('1h'),
      дедупликация по hour_ts (сортировка по timestamp, keep='last');
    * непрерывная сетка grid_start..grid_end (по умолчанию полный январь 2025, 744 часа),
      LEFT JOIN свечей на сетку;
    * is_moex_trading_hour = 1, если в этом часе есть свеча MOEX, иначе 0;
    * close заполняется последним известным значением (ffill) по всей сетке: ночные
      часы, выходные и праздники получают цену закрытия последней торговой свечи.
      Флаг is_moex_trading_hour = 0 позволяет отфильтровать такие часы;
    * open / high / low / value / volume вне торговых часов остаются NULL: свечи в эти
      часы нет, а оборот не является «последним известным значением». volume хранится
      как nullable Int64;
    * bfill не применяется: часы до первой свечи (до 2025-01-03 10:00) остаются с
      close = NULL, чтобы не подтягивать в прошлое цену из будущего.
    """
    if df_raw is None:
        df_raw = read_csv_raw(raw_path)
    require_columns(df_raw, MOEX_RAW_COLUMNS, "moex")
    rows_in = len(df_raw)

    df = df_raw.copy()
    df["timestamp"] = to_moscow_ts(df["timestamp"], "moex.timestamp")
    df["hour_ts"] = df["timestamp"].dt.floor(HOUR_FREQ)
    df = cast_numeric(df, MOEX_DTYPES, "moex")
    df = dedupe_keep_last(df, key=["hour_ts"], order_by=["timestamp"], source="moex")

    grid_index = pd.date_range(start=grid_start, end=grid_end, freq=HOUR_FREQ, tz=TZ).as_unit("ns")
    grid = pd.DataFrame({"hour_ts": grid_index})

    outside = int((~df["hour_ts"].isin(grid_index)).sum())
    if outside:
        logger.warning(
            f"[moex] {outside:,} свечей вне сетки {grid_start} .. {grid_end} не попадут в moex_hourly"
        )

    candles = df[["hour_ts", *MOEX_DTYPES]]
    hourly = grid.merge(candles, on="hour_ts", how="left", validate="one_to_one", indicator=True)
    hourly["is_moex_trading_hour"] = (hourly.pop("_merge") == "both").astype("int8")

    hourly["close"] = hourly["close"].ffill()
    hourly["volume"] = hourly["volume"].astype("Int64")
    hourly = hourly[MOEX_SILVER_COLUMNS]

    total = len(hourly)
    trading = int(hourly["is_moex_trading_hour"].sum())
    close_null = int(hourly["close"].isna().sum())
    filled = total - trading - close_null
    logger.info(
        f"[moex] строк до/после: {rows_in:,} -> {total:,} (сетка {grid_start} .. {grid_end}); "
        f"hour_ts: {hourly['hour_ts'].min()} .. {hourly['hour_ts'].max()}"
    )
    logger.info(
        f"[moex] торговых часов: {trading:,} ({trading / total:.2%}); "
        f"close заполнен ffill: {filled:,} ({filled / total:.2%}); "
        f"close = NULL до первой свечи: {close_null:,} ({close_null / total:.2%})"
    )
    return hourly


# Запуск
def run_clean_external(
    weather_path: str | Path = SILVER_WEATHER_PATH,
    news_path: str | Path = SILVER_NEWS_PATH,
    news_events_path: str | Path = SILVER_NEWS_EVENTS_PATH,
    moex_path: str | Path = SILVER_MOEX_PATH,
) -> dict[str, pd.DataFrame]:
    """Читает Bronze, сохраняет четыре почасовые таблицы Silver и возвращает их по именам."""
    tables = {
        "weather_hourly": (clean_weather(), weather_path),
        "news_hourly": (aggregate_news_hourly(clean_news()), news_path),
        "news_events_hourly": (aggregate_news_events_hourly(clean_news_events()), news_events_path),
        "moex_hourly": (clean_moex(), moex_path),
    }
    for table, path in tables.values():
        write_parquet_idempotent(table, path, sort_by=["hour_ts"])
    return {name: table for name, (table, _) in tables.items()}


if __name__ == "__main__":
    silver_tables = run_clean_external()

    print()
    for table_name, table_df in silver_tables.items():
        print_summary(table_name, table_df, ["hour_ts"])

    weather_df = silver_tables["weather_hourly"]
    events_df = silver_tables["news_events_hourly"]
    moex_df = silver_tables["moex_hourly"]
    print(f"weather_hourly: is_bad_weather=1 в {int(weather_df['is_bad_weather'].sum())} ч")
    print(f"news_events_hourly: mentions_spike=1 в {int(events_df['mentions_spike'].sum())} ч")
    print(
        f"moex_hourly: торговых часов={int(moex_df['is_moex_trading_hour'].sum())}, "
        f"close NULL={int(moex_df['close'].isna().sum())}"
    )
