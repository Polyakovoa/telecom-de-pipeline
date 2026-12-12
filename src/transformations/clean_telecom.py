"""
Этап 5 (Bronze -> Silver): очистка телеметрии базовых станций и справочник вышек.

Вход:
    data/raw/telecom/Telecom_Network_Data_Data_Engineer.csv (или valid_df из Quality Gate)
Выход (Parquet + PostgreSQL схема silver):
    data/silver/telecom_clean.parquet  -- PK (timestamp, tower_id), ключ джойна hour_ts
    data/silver/dim_towers.parquet     -- PK tower_id

Запуск из корня репозитория:
    python -m src.transformations.clean_telecom

Замечания:
- Здесь же лежат общие хелперы слоя трансформаций (to_moscow_ts, cast_numeric,
  dedupe_keep_last, require_columns, print_summary): их импортируют
  clean_external.py и enrich_silver.py, отдельный модуль под них не создаётся.
- Карантин и проверки диапазонов KPI -- зона src/quality/. Этот модуль строки
  молча не отбрасывает: если ключ или целочисленное поле нельзя привести к типу
  контракта, выполнение останавливается с понятной ошибкой.
"""

from collections.abc import Mapping, Sequence
from pathlib import Path

import pandas as pd

from src.utils.config import PipelineConfig, load_config
from src.utils.db import get_db_engine, write_df_to_postgres_idempotent
from src.utils.io import read_csv_raw, write_parquet_idempotent
from src.utils.logger import get_logger

logger = get_logger(__name__)

# Единая таймзона и гранулярность Silver (совпадают с project.timezone и
# project.granularity в config/pipeline_config.yaml).
TZ = "Europe/Moscow"
HOUR_FREQ = "1h"
TS_FORMAT = "%Y-%m-%d %H:%M:%S"

TELECOM_PK = ["timestamp", "tower_id"]
TELECOM_RAW_COLUMNS = [
    "timestamp",
    "tower_id",
    "users_connected",
    "download_speed",
    "upload_speed",
    "latency",
    "weather",
    "congestion",
]
# Типы Silver по docs/data_contracts.md, раздел 2.1.
TELECOM_DTYPES = {
    "tower_id": "int32",
    "users_connected": "int32",
    "download_speed": "float32",
    "upload_speed": "float32",
    "latency": "float32",
    "congestion": "int8",
}
TELECOM_SILVER_COLUMNS = [
    "timestamp",
    "hour_ts",
    "tower_id",
    "users_connected",
    "download_speed",
    "upload_speed",
    "latency",
    "telecom_weather",
    "congestion",
]

# Служебная колонка времени загрузки батча из Этапа 3 (ingestion).
LATE_ARRIVING_COLUMN = "ingested_at"

DIM_TOWERS_SOURCE = "telecom_csv"
# Геоатрибуты подхватываются, только если есть в источнике.
TOWER_GEO_COLUMNS = ("latitude", "longitude", "district", "address")


def require_columns(df: pd.DataFrame, columns: Sequence[str], source: str) -> None:
    """Останавливает выполнение, если в таблице нет обязательных колонок."""
    missing = [col for col in columns if col not in df.columns]
    if missing:
        raise ValueError(f"[{source}] в таблице нет обязательных колонок: {missing}")


def to_moscow_ts(values: pd.Series, column: str = "timestamp", tz: str = TZ) -> pd.Series:
    """
    Приводит колонку времени к datetime64[ns, Europe/Moscow].

    Строки вида 'YYYY-MM-DD HH:MM:SS' и naive-datetime считаются московским временем
    и локализуются (tz_localize); tz-aware значения конвертируются (tz_convert).
    Единица 'ns' задаётся явно: pandas 3.x по умолчанию парсит строки в 'us'.
    Пустые и нераспознанные значения -- ошибка, а не тихий NaT.
    """
    if pd.api.types.is_datetime64_any_dtype(values):
        ts = values
    else:
        ts = pd.to_datetime(values, format=TS_FORMAT, errors="coerce")

    bad = int(ts.isna().sum())
    if bad:
        raise ValueError(
            f"[{column}] {bad:,} значений пусты или не соответствуют формату '{TS_FORMAT}'. "
            "Такие строки должен отвести в карантин Quality Gate (src/quality/)."
        )

    ts = ts.dt.tz_localize(tz) if ts.dt.tz is None else ts.dt.tz_convert(tz)
    return ts.dt.as_unit("ns")


def cast_numeric(df: pd.DataFrame, dtypes: Mapping[str, str], source: str) -> pd.DataFrame:
    """
    Приводит колонки к числовым типам контракта (изменяет df на месте и возвращает его).

    Целочисленный тип не может хранить NULL, поэтому пустое или нечисловое значение
    в такой колонке -- ошибка; дробное значение или выход за диапазон типа -- тоже
    ошибка (иначе astype молча обрежет или «завернёт» число). В вещественных колонках
    NULL сохраняется как NaN с предупреждением в логе.
    """
    for col, dtype in dtypes.items():
        values = pd.to_numeric(df[col], errors="coerce")
        nulls = int(values.isna().sum())
        is_int = dtype.startswith("int")
        if nulls and is_int:
            raise ValueError(
                f"[{source}] колонка '{col}': {nulls:,} пустых или нечисловых значений, "
                f"привести к {dtype} нельзя. Такие строки должен отвести в карантин "
                "Quality Gate (src/quality/)."
            )
        if nulls:
            logger.warning(f"[{source}] колонка '{col}': {nulls:,} NULL сохранены как NaN")

        casted = values.astype(dtype)
        if is_int and not (casted == values).all():
            raise ValueError(
                f"[{source}] колонка '{col}': есть дробные значения или значения вне диапазона {dtype}"
            )
        df[col] = casted
    return df


def dedupe_keep_last(
    df: pd.DataFrame,
    key: Sequence[str],
    order_by: Sequence[str],
    source: str,
) -> pd.DataFrame:
    """
    Детерминированная дедупликация: устойчивая сортировка по order_by, затем
    drop_duplicates(subset=key, keep='last'). При равных order_by побеждает строка,
    стоявшая в источнике позже. Логирует число строк до/после и долю дублей.
    """
    rows_in = len(df)
    df = df.sort_values(list(order_by), kind="mergesort", na_position="first")
    df = df.drop_duplicates(subset=list(key), keep="last").reset_index(drop=True)

    dropped = rows_in - len(df)
    share = dropped / rows_in if rows_in else 0.0
    logger.info(
        f"[{source}] дедупликация по {list(key)}: {rows_in:,} -> {len(df):,} строк, "
        f"дублей: {dropped:,} ({share:.2%})"
    )
    return df


def print_summary(name: str, df: pd.DataFrame, key: Sequence[str]) -> None:
    """Печатает краткую сводку по таблице: размер, ключ, дубли, диапазон hour_ts."""
    dups = int(df.duplicated(subset=list(key)).sum())
    print(
        f"{name}: строк={len(df):,}, колонок={df.shape[1]}, ключ={list(key)}, дублей по ключу={dups}"
    )
    if "hour_ts" in df.columns:
        print(f"  hour_ts: {df['hour_ts'].min()} .. {df['hour_ts'].max()} ({df['hour_ts'].dtype})")
    print(f"  колонки: {list(df.columns)}")


def clean_telecom(
    df_raw: pd.DataFrame | None = None,
    raw_path: str | Path | None = None,
    tz: str = TZ,
) -> pd.DataFrame:
    """
    Очищает телеметрию базовых станций (PK: timestamp, tower_id).

    - timestamp -> datetime64[ns, Europe/Moscow]; hour_ts = timestamp.floor('1h') --
      ключ джойна с внешним контекстом.
    - Типы по docs/data_contracts.md; weather -> telecom_weather.
    - Дедупликация и late-arriving данные: устойчивая сортировка по
      (timestamp, tower_id, ingested_at, _source_row_num) и drop_duplicates(subset=PK, keep='last').
    - Геоатрибуты вышек (если появятся в источнике) в таблицу фактов не попадают --
      они живут в dim_towers. Прочие дополнительные колонки (batch_id, ingested_at и
      т.п.) сохраняются после колонок контракта.
    """
    if df_raw is None:
        source_path = raw_path or load_config().paths.raw.telecom
        df_raw = read_csv_raw(source_path)
    require_columns(df_raw, TELECOM_RAW_COLUMNS, "telecom")
    rows_in = len(df_raw)

    df = df_raw.copy()
    df["timestamp"] = to_moscow_ts(df["timestamp"], "telecom.timestamp", tz=tz)
    df["hour_ts"] = df["timestamp"].dt.floor(HOUR_FREQ)
    df = cast_numeric(df, TELECOM_DTYPES, "telecom")
    df = df.rename(columns={"weather": "telecom_weather"})
    df["telecom_weather"] = df["telecom_weather"].astype("string")

    order_by = list(TELECOM_PK)
    if LATE_ARRIVING_COLUMN in df.columns:
        df["_ingested_sort"] = pd.to_datetime(df[LATE_ARRIVING_COLUMN], errors="coerce", utc=True)
        order_by.append("_ingested_sort")
        logger.info(
            f"[telecom] найдена колонка {LATE_ARRIVING_COLUMN}: используется при дедупликации"
        )
    else:
        logger.info(
            f"[telecom] колонки {LATE_ARRIVING_COLUMN} нет: при дублях по ключу остаётся "
            "строка, стоящая в источнике позже"
        )
    if "_source_row_num" in df.columns:
        order_by.append("_source_row_num")

    df = dedupe_keep_last(df, key=TELECOM_PK, order_by=order_by, source="telecom")

    dropped = {"_ingested_sort", *TOWER_GEO_COLUMNS}
    extra = [col for col in df.columns if col not in TELECOM_SILVER_COLUMNS and col not in dropped]
    df = df[TELECOM_SILVER_COLUMNS + extra]

    logger.info(
        f"[telecom] строк до/после: {rows_in:,} -> {len(df):,}; "
        f"timestamp: {df['timestamp'].min()} .. {df['timestamp'].max()}; "
        f"уникальных часов: {df['hour_ts'].nunique():,}"
    )
    return df


def build_dim_towers(
    telecom: pd.DataFrame,
    geo_source: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """
    Справочник базовых станций (PK: tower_id).

    Содержит уникальные tower_id из очищенной телеметрии и колонку source='telecom_csv'.
    Когда ingestion начнёт отдавать геоатрибуты (колонки из TOWER_GEO_COLUMNS в geo_source),
    они подтянутся автоматически: по каждой вышке берётся последнее непустое значение.
    """
    dim = telecom[["tower_id"]].drop_duplicates().sort_values("tower_id").reset_index(drop=True)
    dim["tower_id"] = dim["tower_id"].astype("int32")

    geo_cols = [
        col for col in TOWER_GEO_COLUMNS if geo_source is not None and col in geo_source.columns
    ]
    if geo_cols:
        geo = geo_source[["tower_id", *geo_cols]].copy()
        geo["tower_id"] = pd.to_numeric(geo["tower_id"], errors="coerce")
        geo = geo.dropna(subset=["tower_id"])
        geo["tower_id"] = geo["tower_id"].astype("int32")

        conflicts = geo.groupby("tower_id")[geo_cols].nunique().gt(1).any(axis=1)
        if conflicts.any():
            logger.warning(
                f"[dim_towers] разные значения геоатрибутов у вышек {conflicts[conflicts].index.tolist()}: "
                "берётся последнее непустое"
            )
        geo = geo.groupby("tower_id", as_index=False)[geo_cols].last()
        dim = dim.merge(geo, on="tower_id", how="left", validate="one_to_one")
        logger.info(f"[dim_towers] геоатрибуты из источника: {geo_cols}")
    else:
        logger.info(
            "[dim_towers] геоатрибутов в источнике нет: справочник содержит только tower_id и source"
        )

    dim["source"] = pd.Series(DIM_TOWERS_SOURCE, index=dim.index, dtype="string")
    return dim


def validate_tower_integrity(telecom: pd.DataFrame, dim_towers: pd.DataFrame) -> int:
    """
    Мягкая проверка ссылочной целостности: все tower_id телеметрии есть в dim_towers.

    Возвращает число tower_id без записи в справочнике.
    """
    missing = sorted(set(telecom["tower_id"].unique()) - set(dim_towers["tower_id"].unique()))
    if missing:
        logger.warning(
            f"[dim_towers] в телеметрии есть tower_id без записи в справочнике: {missing}"
        )
    logger.info(
        f"[dim_towers] уникальных вышек: {len(dim_towers):,} "
        f"(tower_id: {dim_towers['tower_id'].tolist()}); без записи в справочнике: {len(missing)}"
    )
    return len(missing)


def run_clean_telecom(
    cfg: PipelineConfig | None = None,
    df_raw: pd.DataFrame | None = None,
    load_to_db: bool = True,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Читает Bronze (или принимает valid_df из Quality Gate), сохраняет
    telecom_clean.parquet и dim_towers.parquet, загружает в PostgreSQL (схема silver)
    и возвращает обе таблицы.
    """
    cfg = cfg or load_config()
    if df_raw is None:
        df_raw = read_csv_raw(cfg.paths.raw.telecom)

    telecom = clean_telecom(df_raw=df_raw, tz=cfg.project.timezone)
    dim_towers = build_dim_towers(telecom, geo_source=df_raw)
    validate_tower_integrity(telecom, dim_towers)

    telecom_path = cfg.paths.silver.telecom
    dim_towers_path = cfg.paths.silver.dir / "dim_towers.parquet"

    write_parquet_idempotent(telecom, telecom_path, sort_by=TELECOM_PK)
    write_parquet_idempotent(dim_towers, dim_towers_path, sort_by=["tower_id"])

    if load_to_db:
        engine = get_db_engine(cfg.database.connection)
        silver_schema = cfg.database.schemas.silver
        write_df_to_postgres_idempotent(
            df=telecom,
            table_name="telecom_clean",
            schema=silver_schema,
            engine=engine,
            if_exists="replace",
        )
        write_df_to_postgres_idempotent(
            df=dim_towers,
            table_name="dim_towers",
            schema=silver_schema,
            engine=engine,
            if_exists="replace",
        )

    return telecom, dim_towers


if __name__ == "__main__":
    telecom_df, dim_towers_df = run_clean_telecom()

    print()
    print_summary("telecom_clean", telecom_df, TELECOM_PK)
    print(f"  типы: {telecom_df.dtypes.astype(str).to_dict()}")
    print_summary("dim_towers", dim_towers_df, ["tower_id"])
