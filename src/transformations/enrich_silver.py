"""
Этап 5 (Bronze -> Silver): обогащение очищенной телеметрии внешним контекстом.

Вход (data/silver/ или DataFrame из предыдущих шагов):
    telecom_clean.parquet        -- базовая таблица фактов, PK (hour_ts, tower_id)
    weather_hourly.parquet       -- LEFT JOIN ON hour_ts
    news_hourly.parquet          -- LEFT JOIN ON hour_ts
    news_events_hourly.parquet   -- LEFT JOIN ON hour_ts
    moex_hourly.parquet          -- LEFT JOIN ON hour_ts
    dim_towers.parquet           -- LEFT JOIN ON tower_id
Выход (Parquet + PostgreSQL схема silver):
    data/silver/enriched_telecom.parquet -- PK (hour_ts, tower_id)

Запуск из корня репозитория (после clean_telecom и clean_external):
    python -m src.transformations.enrich_silver

Имена в обогащённой таблице:
- timestamp остаётся только от телеметрии (timestamp погоды отбрасывается);
- колонки MOEX получают префикс moex_ (moex_open ... moex_volume),
  флаг is_moex_trading_hour имя не меняет;
- source из dim_towers -> tower_source.

Защита от битых данных: дубли по ключу во внешней таблице размножили бы строки
телеметрии, поэтому ключи проверяются до джойна, а число строк -- после каждого
джойна. При нарушении выполнение останавливается, файл не сохраняется.
"""

from collections.abc import Sequence

import pandas as pd

from src.transformations.clean_telecom import (
    HOUR_FREQ,
    TZ,
    print_summary,
    require_columns,
)
from src.utils.config import PipelineConfig, load_config
from src.utils.db import get_db_engine, write_df_to_postgres_idempotent
from src.utils.io import read_parquet, write_parquet_idempotent
from src.utils.logger import get_logger

logger = get_logger(__name__)

HOUR_TS_DTYPE = f"datetime64[ns, {TZ}]"
ENRICHED_PK = ["hour_ts", "tower_id"]
MOEX_PREFIX = "moex_"
MOEX_KEEP_NAMES = ("hour_ts", "is_moex_trading_hour")


def ensure_hour_ts(df: pd.DataFrame, name: str, tz: str = TZ) -> pd.DataFrame:
    """
    Гарантирует, что hour_ts имеет тип datetime64[ns, Europe/Moscow] и выровнен по часу.

    tz-aware значения в другой зоне или единице приводятся с предупреждением;
    naive-значения -- ошибка (зону угадывать нельзя).
    """
    target_dtype = f"datetime64[ns, {tz}]"
    require_columns(df, ["hour_ts"], name)
    col = df["hour_ts"]
    if not pd.api.types.is_datetime64_any_dtype(col):
        raise TypeError(f"[{name}] hour_ts имеет тип {col.dtype}, ожидается {target_dtype}")
    if col.dt.tz is None:
        raise ValueError(f"[{name}] hour_ts без таймзоны (naive), ожидается {target_dtype}")

    if str(col.dtype) != target_dtype:
        logger.warning(f"[{name}] hour_ts имеет тип {col.dtype}, привожу к {target_dtype}")
        df = df.copy()
        df["hour_ts"] = col.dt.tz_convert(tz).dt.as_unit("ns")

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
    tz: str = TZ,
) -> pd.DataFrame:
    """
    LEFT JOIN телеметрии (базовая таблица) с внешним контекстом по hour_ts и со
    справочником вышек по tower_id.

    Число строк результата всегда равно числу строк telecom: часы без внешних данных
    остаются с NULL (доли NULL пишутся в лог), синтетические строки не создаются.
    """
    telecom = ensure_hour_ts(telecom, "telecom_clean", tz=tz)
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
        "moex_hourly": moex,
    }
    for name in hourly_tables:
        hourly_tables[name] = ensure_hour_ts(hourly_tables[name], name, tz=tz)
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
    cfg: PipelineConfig | None = None,
    telecom: pd.DataFrame | None = None,
    weather: pd.DataFrame | None = None,
    news: pd.DataFrame | None = None,
    news_events: pd.DataFrame | None = None,
    moex: pd.DataFrame | None = None,
    dim_towers: pd.DataFrame | None = None,
    load_to_db: bool = True,
) -> pd.DataFrame:
    """
    Читает таблицы Silver (или принимает готовые DataFrame из памяти),
    обогащает телеметрию, сохраняет enriched_telecom.parquet и загружает в PostgreSQL.
    """
    cfg = cfg or load_config()
    silver_paths = cfg.paths.silver

    enriched = enrich_telecom(
        telecom=telecom if telecom is not None else read_parquet(silver_paths.telecom),
        weather=weather if weather is not None else read_parquet(silver_paths.weather),
        news=news if news is not None else read_parquet(silver_paths.news_hourly),
        news_events=(
            news_events if news_events is not None else read_parquet(silver_paths.news_events_hourly)
        ),
        moex=moex if moex is not None else read_parquet(silver_paths.moex_hourly),
        dim_towers=(
            dim_towers
            if dim_towers is not None
            else read_parquet(silver_paths.dir / "dim_towers.parquet")
        ),
        tz=cfg.project.timezone,
    )

    write_parquet_idempotent(enriched, silver_paths.enriched_telecom, sort_by=ENRICHED_PK)

    if load_to_db:
        engine = get_db_engine(cfg.database.connection)
        write_df_to_postgres_idempotent(
            df=enriched,
            table_name="enriched_telecom",
            schema=cfg.database.schemas.silver,
            engine=engine,
            if_exists="replace",
        )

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
