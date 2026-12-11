"""
Этап 5 (Bronze -> Silver): обогащение очищенной телеметрии внешним контекстом.

Вход (data/silver/):
    telecom_clean.parquet        -- базовая таблица фактов, PK (hour_ts, tower_id)
    weather_hourly.parquet       -- LEFT JOIN ON hour_ts
    news_hourly.parquet          -- LEFT JOIN ON hour_ts
    news_events_hourly.parquet   -- LEFT JOIN ON hour_ts
    moex_hourly.parquet          -- LEFT JOIN ON hour_ts
    dim_towers.parquet           -- LEFT JOIN ON tower_id
Выход:
    data/silver/enriched_telecom.parquet -- PK (hour_ts, tower_id)

Запуск из корня репозитория (после clean_telecom и clean_external):
    python -m src.transformations.enrich_silver

Имена в обогащённой таблице:
* timestamp остаётся только от телеметрии (timestamp погоды отбрасывается);
* колонки MOEX получают префикс moex_ (moex_open ... moex_volume),
  флаг is_moex_trading_hour имя не меняет;
* source из dim_towers -> tower_source.

Защита от битых данных: дубли по ключу во внешней таблице размножили бы строки
телеметрии, поэтому ключи проверяются до джойна, а число строк -- после каждого
джойна. При нарушении выполнение останавливается, файл не сохраняется.
"""

from collections.abc import Sequence
from pathlib import Path

import pandas as pd

from src.transformations.clean_external import (
    SILVER_MOEX_PATH,
    SILVER_NEWS_EVENTS_PATH,
    SILVER_NEWS_PATH,
    SILVER_WEATHER_PATH,
)
from src.transformations.clean_telecom import (
    HOUR_FREQ,
    SILVER_DIM_TOWERS_PATH,
    SILVER_TELECOM_PATH,
    TZ,
    print_summary,
    require_columns,
)
from src.utils.io import read_parquet, write_parquet_idempotent
from src.utils.logger import get_logger

logger = get_logger(__name__)

SILVER_ENRICHED_PATH = Path("data/silver/enriched_telecom.parquet")

HOUR_TS_DTYPE = f"datetime64[ns, {TZ}]"
ENRICHED_PK = ["hour_ts", "tower_id"]
MOEX_PREFIX = "moex_"
MOEX_KEEP_NAMES = ("hour_ts", "is_moex_trading_hour")


def ensure_hour_ts(df: pd.DataFrame, name: str) -> pd.DataFrame:
    """
    Гарантирует, что hour_ts имеет тип datetime64[ns, Europe/Moscow] и выровнен по часу.

    tz-aware значения в другой зоне или единице приводятся с предупреждением;
    naive-значения -- ошибка (зону угадывать нельзя).
    """
    require_columns(df, ["hour_ts"], name)
    col = df["hour_ts"]
    if not pd.api.types.is_datetime64_any_dtype(col):
        raise TypeError(f"[{name}] hour_ts имеет тип {col.dtype}, ожидается {HOUR_TS_DTYPE}")
    if col.dt.tz is None:
        raise ValueError(f"[{name}] hour_ts без таймзоны (naive), ожидается {HOUR_TS_DTYPE}")

    if str(col.dtype) != HOUR_TS_DTYPE:
        logger.warning(f"[{name}] hour_ts имеет тип {col.dtype}, привожу к {HOUR_TS_DTYPE}")
        df = df.copy()
        df["hour_ts"] = col.dt.tz_convert(TZ).dt.as_unit("ns")

    not_floored = int((df["hour_ts"] != df["hour_ts"].dt.floor(HOUR_FREQ)).sum())
    if not_floored:
        raise ValueError(f"[{name}] {not_floored:,} значений hour_ts не выровнены по началу часа")
    return df


def assert_unique_key(df: pd.DataFrame, key: Sequence[str], name: str) -> None:
    """Останавливает выполнение, если в таблице есть дубли по ключу."""
    dup_rows = int(df.duplicated(subset=list(key), keep=False).sum())
    if dup_rows:
        sample = df.loc[df.duplicated(subset=list(key), keep=False), list(key)].head(5)
        logger.error(
            f"[{name}] {dup_rows:,} строк с дублями по ключу {list(key)}, пример:\n"
            f"{sample.to_string(index=False)}"
        )
        raise ValueError(
            f"[{name}] дубли по ключу {list(key)} ({dup_rows:,} строк): LEFT JOIN размножит "
            "строки телеметрии. Пересоберите таблицу (clean_telecom / clean_external)."
        )


def _restore_integer_dtypes(df: pd.DataFrame, source_dtypes: dict[str, object]) -> pd.DataFrame:
    """
    LEFT JOIN превращает целочисленные колонки с пропусками в float64. Возвращаем им
    целый тип в nullable-варианте pandas (int32 -> Int32), чтобы NULL остался NULL,
    а счётчики -- целыми.
    """
    for col, dtype in source_dtypes.items():
        if pd.api.types.is_integer_dtype(dtype) and not pd.api.types.is_integer_dtype(
            df[col].dtype
        ):
            df[col] = df[col].astype(str(dtype).capitalize())
    return df


def _left_join(
    base: pd.DataFrame,
    right: pd.DataFrame,
    key: str,
    name: str,
) -> tuple[pd.DataFrame, list[str]]:
    """LEFT JOIN с контролем конфликтов имён и числа строк. Возвращает таблицу и новые колонки."""
    added = [col for col in right.columns if col != key]
    clash = [col for col in added if col in base.columns]
    if clash:
        raise ValueError(f"[{name}] колонки уже есть в обогащаемой таблице: {clash}")

    rows_before = len(base)
    merged = base.merge(right, on=key, how="left", validate="many_to_one")
    if len(merged) != rows_before:
        logger.error(
            f"[{name}] джойн по {key} изменил число строк: {rows_before:,} -> {len(merged):,}"
        )
        raise ValueError(
            f"[{name}] LEFT JOIN по {key} размножил строки ({rows_before:,} -> {len(merged):,}): "
            "во внешней таблице дубли по ключу. Результат не сохранён."
        )

    merged = _restore_integer_dtypes(merged, {col: right[col].dtype for col in added})
    null_report = ", ".join(f"{col}={merged[col].isna().mean():.2%}" for col in added)
    logger.info(f"[{name}] добавлено колонок: {len(added)}; доля NULL: {null_report}")
    return merged, added


def enrich_telecom(
    telecom: pd.DataFrame,
    weather: pd.DataFrame,
    news: pd.DataFrame,
    news_events: pd.DataFrame,
    moex: pd.DataFrame,
    dim_towers: pd.DataFrame,
) -> pd.DataFrame:
    """
    LEFT JOIN телеметрии (базовая таблица) с внешним контекстом по hour_ts и со
    справочником вышек по tower_id.

    Число строк результата всегда равно числу строк telecom: часы без внешних данных
    остаются с NULL (доли NULL пишутся в лог), синтетические строки не создаются.
    """
    telecom = ensure_hour_ts(telecom, "telecom_clean")
    require_columns(telecom, ENRICHED_PK, "telecom_clean")
    require_columns(dim_towers, ["tower_id"], "dim_towers")

    # Приведение имён, чтобы колонки источников не конфликтовали между собой.
    weather = weather.drop(columns=["timestamp"], errors="ignore")
    moex = moex.rename(
        columns={col: f"{MOEX_PREFIX}{col}" for col in moex.columns if col not in MOEX_KEEP_NAMES}
    )
    dim_towers = dim_towers.rename(columns={"source": "tower_source"})

    # Все ключи проверяются до первого джойна.
    assert_unique_key(telecom, ENRICHED_PK, "telecom_clean")
    assert_unique_key(dim_towers, ["tower_id"], "dim_towers")
    hourly_tables = {
        "weather_hourly": weather,
        "news_hourly": news,
        "news_events_hourly": news_events,
        "moex_hourly": moex
    }
    for name in hourly_tables:
        hourly_tables[name] = ensure_hour_ts(hourly_tables[name], name)
        assert_unique_key(hourly_tables[name], ["hour_ts"], name)

    enriched = telecom
    added_columns: list[str] = []
    for name, table in hourly_tables.items():
        enriched, added = _left_join(enriched, table, "hour_ts", name)
        added_columns.extend(added)
    enriched, added = _left_join(enriched, dim_towers, "tower_id", "dim_towers")
    added_columns.extend(added)

    # Итоговые проверки перед сохранением.
    if len(enriched) != len(telecom):
        raise ValueError(
            f"Число строк после обогащения ({len(enriched):,}) не равно telecom_clean ({len(telecom):,})"
        )
    key_dups = int(enriched.duplicated(subset=ENRICHED_PK).sum())
    if key_dups:
        raise ValueError(f"В обогащённой таблице {key_dups:,} дублей по {ENRICHED_PK}")

    logger.info(
        f"[enriched_telecom] строк: {len(enriched):,}, колонок: {enriched.shape[1]}; "
        f"hour_ts: {enriched['hour_ts'].min()} .. {enriched['hour_ts'].max()}"
    )
    logger.info(f"[enriched_telecom] добавлено колонок: {len(added_columns)}: {added_columns}")
    return enriched


def run_enrich_silver(
    telecom_path:     str | Path = SILVER_TELECOM_PATH,
    weather_path:     str | Path = SILVER_WEATHER_PATH,
    news_path:        str | Path = SILVER_NEWS_PATH,
    news_events_path: str | Path = SILVER_NEWS_EVENTS_PATH,
    moex_path:        str | Path = SILVER_MOEX_PATH,
    dim_towers_path:  str | Path = SILVER_DIM_TOWERS_PATH,
    output_path:      str | Path = SILVER_ENRICHED_PATH,
) -> pd.DataFrame:
    """Читает таблицы Silver, обогащает телеметрию и сохраняет enriched_telecom.parquet."""
    enriched = enrich_telecom(
        telecom=    read_parquet(telecom_path),
        weather=    read_parquet(weather_path),
        news=       read_parquet(news_path),
        news_events=read_parquet(news_events_path),
        moex=       read_parquet(moex_path),
        dim_towers= read_parquet(dim_towers_path),
    )
    write_parquet_idempotent(enriched, output_path, sort_by=ENRICHED_PK)
    return enriched


if __name__ == "__main__":
    enriched_df = run_enrich_silver()

    print()
    print_summary("enriched_telecom", enriched_df, ENRICHED_PK)
    print(f"  полных дублей строк: {int(enriched_df.duplicated().sum())}")
    null_share = enriched_df.isna().mean()
    null_share = null_share[null_share > 0].sort_values(ascending=False)
    print("  колонки с NULL (доля):")
    if null_share.empty:
        print("    нет")
    for col, share in null_share.items():
        print(f"    {col}: {share:.2%}")
