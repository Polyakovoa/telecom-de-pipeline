"""
Этап 3 (Bronze / Ingestion): загрузка сырой телеметрии базовых станций.

Вход:
    data/raw/telecom/Telecom_Network_Data_Data_Engineer.csv (путь из PipelineConfig)
Выход:
    pd.DataFrame с добавленными служебными метаданными батча
    (batch_id, ingested_at, source_file, _source_row_num)
    + опциональная запись в PostgreSQL (схема bronze).

Запуск из корня репозитория:
    python -m src.ingestion.telecom_loader
"""

from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import pandas as pd

from src.utils.config import PipelineConfig, load_config
from src.utils.db import get_db_engine, write_df_to_postgres_idempotent
from src.utils.io import read_csv_raw
from src.utils.logger import get_logger

logger = get_logger(__name__)

BATCH_METADATA_COLUMNS = ("batch_id", "ingested_at", "source_file", "_source_row_num")


def generate_batch_id(ts: datetime | None = None) -> str:
    """Генерирует уникальный идентификатор батча вида 20261212T135800Z_a1b2c3d4."""
    now = ts or datetime.now(timezone.utc)
    return f"{now.strftime('%Y%m%dT%H%M%SZ')}_{uuid4().hex[:8]}"


def attach_batch_metadata(
    df: pd.DataFrame,
    source_path: str | Path,
    batch_id: str | None = None,
    ingested_at: datetime | None = None,
) -> pd.DataFrame:
    """
    Добавляет в DataFrame служебные метаданные батча:
    - batch_id: идентификатор прогона;
    - ingested_at: UTC-метка времени загрузки (pd.Timestamp tz='UTC');
    - source_file: имя файла-источника;
    - _source_row_num: исходный номер строки в файле (начиная с 1).
    """
    now_utc = ingested_at or datetime.now(timezone.utc)
    resolved_batch_id = batch_id or generate_batch_id(now_utc)
    source_name = Path(source_path).name

    enriched = df.copy()
    enriched["batch_id"] = pd.Series(resolved_batch_id, index=enriched.index, dtype="string")
    enriched["ingested_at"] = pd.Timestamp(now_utc).tz_convert("UTC")
    enriched["source_file"] = pd.Series(source_name, index=enriched.index, dtype="string")
    enriched["_source_row_num"] = pd.RangeIndex(start=1, stop=len(enriched) + 1, dtype="int64")
    return enriched


def load_telecom_raw(
    cfg: PipelineConfig | None = None,
    raw_path: str | Path | None = None,
    batch_id: str | None = None,
    save_to_bronze_db: bool = False,
) -> pd.DataFrame:
    """
    Читает сырой CSV с телеметрией базовых станций, добавляет метаданные батча
    и при необходимости записывает слепок в PostgreSQL (bronze.telecom_raw).
    """
    cfg = cfg or load_config()
    source_path = Path(raw_path) if raw_path is not None else Path(cfg.paths.raw.telecom)

    if not source_path.exists():
        raise FileNotFoundError(f"Файл сырой телеметрии не найден: {source_path}")

    df_raw = read_csv_raw(source_path)
    if df_raw.empty:
        raise ValueError(f"Файл сырой телеметрии пуст: {source_path}")

    df = attach_batch_metadata(df_raw, source_path=source_path, batch_id=batch_id)
    logger.info(
        f"[ingestion:telecom] загружено {len(df):,} строк из '{source_path.name}' "
        f"(batch_id={df['batch_id'].iloc[0]})"
    )

    if save_to_bronze_db:
        engine = get_db_engine(cfg.database.connection)
        write_df_to_postgres_idempotent(
            df=df,
            table_name="telecom_raw",
            schema=cfg.database.schemas.bronze,
            engine=engine,
            if_exists="replace",
        )

    return df


if __name__ == "__main__":
    telecom_df = load_telecom_raw(save_to_bronze_db=True)
    print(f"telecom_raw: строк={len(telecom_df):,}, колонок={telecom_df.shape[1]}")
    print(f"  колонки: {list(telecom_df.columns)}")
    print(f"  batch_id: {telecom_df['batch_id'].iloc[0]}, ingested_at: {telecom_df['ingested_at'].iloc[0]}")