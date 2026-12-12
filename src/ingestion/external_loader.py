"""
Этап 3 (Bronze / Ingestion): загрузка сырого внешнего контекста
(Weather, GDELT News, GDELT News Events, MOEX).

Вход:
    data/raw/external/weather.csv
    data/raw/external/news.csv
    data/raw/external/news_events.csv
    data/raw/external/moex.csv
    data/raw/external/fetch_summary.json (опциональная сверка метаданных выгрузки)
Выход:
    dict[str, pd.DataFrame] с добавленными служебными метаданными батча
    (batch_id, ingested_at, source_file, _source_row_num)
    + опциональная запись в PostgreSQL (схема bronze).

Запуск из корня репозитория:
    python -m src.ingestion.external_loader
"""

import json
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from src.ingestion.telecom_loader import attach_batch_metadata, generate_batch_id
from src.utils.config import PipelineConfig, load_config
from src.utils.db import get_db_engine, write_df_to_postgres_idempotent
from src.utils.io import read_csv_raw
from src.utils.logger import get_logger

logger = get_logger(__name__)

# Строковые поля news_events читаются как str, чтобы сохранить ведущие нули
# в кодах CAMEO ('043', '04') и не превращать литералы 'NA' в NaN.
EVENTS_STR_COLUMNS = (
    "actor1",
    "actor2",
    "event_code",
    "event_root_code",
    "action_geo",
    "action_country",
    "action_adm1",
    "source_url",
    "domain",
    "date_added",
)

NEWS_STR_COLUMNS = ("url", "domain")


def verify_fetch_summary(
    summary_path: Path,
    loaded_counts: dict[str, int],
) -> dict | None:
    """
    Читает fetch_summary.json (если файл существует) и сверяет количество строк
    в загруженных CSV-файлах с зафиксированными при выгрузке API.
    """
    if not summary_path.exists():
        logger.warning(f"[ingestion:external] манифест выгрузки не найден: {summary_path}")
        return None

    with summary_path.open("r", encoding="utf-8") as f:
        summary = json.load(f)

    sources_meta = summary.get("sources", {})
    for source_name, actual_rows in loaded_counts.items():
        expected_rows = sources_meta.get(source_name, {}).get("rows")
        if expected_rows is not None and expected_rows != actual_rows:
            logger.warning(
                f"[ingestion:external] расхождение числа строк для '{source_name}': "
                f"в fetch_summary.json={expected_rows:,}, в CSV={actual_rows:,}"
            )
        elif expected_rows is not None:
            logger.info(
                f"[ingestion:external] '{source_name}': число строк совпадает с манифестом ({actual_rows:,})"
            )

    return summary


def load_weather_raw(
    raw_path: str | Path,
    batch_id: str,
    ingested_at: datetime,
) -> pd.DataFrame:
    """Загружает сырые почасовые метеоданные Open-Meteo."""
    path = Path(raw_path)
    if not path.exists():
        raise FileNotFoundError(f"Файл погоды не найден: {path}")
    df = read_csv_raw(path)
    return attach_batch_metadata(df, source_path=path, batch_id=batch_id, ingested_at=ingested_at)


def load_news_raw(
    raw_path: str | Path,
    batch_id: str,
    ingested_at: datetime,
) -> pd.DataFrame:
    """Загружает сырые новостные публикации GDELT."""
    path = Path(raw_path)
    if not path.exists():
        raise FileNotFoundError(f"Файл новостей GDELT не найден: {path}")
    df = read_csv_raw(path, dtype=dict.fromkeys(NEWS_STR_COLUMNS, str))
    return attach_batch_metadata(df, source_path=path, batch_id=batch_id, ingested_at=ingested_at)


def load_news_events_raw(
    raw_path: str | Path,
    batch_id: str,
    ingested_at: datetime,
) -> pd.DataFrame:
    """Загружает сырые события GDELT с сохранением строковых кодов CAMEO."""
    path = Path(raw_path)
    if not path.exists():
        raise FileNotFoundError(f"Файл событий GDELT не найден: {path}")
    df = read_csv_raw(
        path,
        dtype=dict.fromkeys(EVENTS_STR_COLUMNS, str),
        keep_default_na=False,
        na_values=[""],
    )
    return attach_batch_metadata(df, source_path=path, batch_id=batch_id, ingested_at=ingested_at)


def load_moex_raw(
    raw_path: str | Path,
    batch_id: str,
    ingested_at: datetime,
) -> pd.DataFrame:
    """Загружает сырые часовые свечи индекса MOEX."""
    path = Path(raw_path)
    if not path.exists():
        raise FileNotFoundError(f"Файл котировок MOEX не найден: {path}")
    df = read_csv_raw(path)
    return attach_batch_metadata(df, source_path=path, batch_id=batch_id, ingested_at=ingested_at)


def load_all_external_raw(
    cfg: PipelineConfig | None = None,
    batch_id: str | None = None,
    save_to_bronze_db: bool = False,
) -> dict[str, pd.DataFrame]:
    """
    Загружает все 4 внешних источника с единым batch_id и ingested_at,
    сверяет количество строк с fetch_summary.json и при необходимости
    записывает сырые слепки в PostgreSQL (схема bronze).
    """
    cfg = cfg or load_config()
    now_utc = datetime.now(timezone.utc)
    resolved_batch_id = batch_id or generate_batch_id(now_utc)
    raw_paths = cfg.paths.raw

    datasets: dict[str, pd.DataFrame] = {
        "weather": load_weather_raw(raw_paths.weather, resolved_batch_id, now_utc),
        "news": load_news_raw(raw_paths.news, resolved_batch_id, now_utc),
        "news_events": load_news_events_raw(raw_paths.news_events, resolved_batch_id, now_utc),
        "moex": load_moex_raw(raw_paths.moex, resolved_batch_id, now_utc),
    }

    summary_path = Path(raw_paths.external_dir) / "fetch_summary.json"
    verify_fetch_summary(summary_path, {name: len(df) for name, df in datasets.items()})

    if save_to_bronze_db:
        engine = get_db_engine(cfg.database.connection)
        bronze_schema = cfg.database.schemas.bronze
        for name, df in datasets.items():
            write_df_to_postgres_idempotent(
                df=df,
                table_name=f"{name}_raw",
                schema=bronze_schema,
                engine=engine,
                if_exists="replace",
            )

    return datasets


if __name__ == "__main__":
    external_datasets = load_all_external_raw(save_to_bronze_db=True)
    print()
    for name, df in external_datasets.items():
        print(
            f"{name}_raw: строк={len(df):,}, колонок={df.shape[1]}, "
            f"batch_id={df['batch_id'].iloc[0]}"
        )