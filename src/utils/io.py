from pathlib import Path
from typing import Sequence
import pandas as pd
from src.utils.logger import get_logger

logger = get_logger(__name__)


def read_csv_raw(file_path: str | Path, **kwargs) -> pd.DataFrame:
    """Читает сырой CSV из слоя Bronze с проверкой существования файла."""
    path = Path(file_path)
    if not path.exists():
        raise FileNotFoundError(f"Исходный файл не найден: {path.resolve()}")

    logger.info(f"Чтение CSV: {path}")
    df = pd.read_csv(path, **kwargs)
    logger.info(f"Прочитано строк: {len(df):,}, столбцов: {df.shape[1]}")
    return df


def write_parquet_idempotent(
    df: pd.DataFrame,
    target_path: str | Path,
    sort_by: Sequence[str] | None = None,
) -> Path:
    """
    Детерминированно и атомарно записывает DataFrame в Parquet:
    1. Сортирует строки для детерминированности (если передан sort_by).
    2. Пишет во временный файл .tmp.parquet.
    3. Атомарно заменяет целевой файл через Path.replace().
    """
    path = Path(target_path)
    path.parent.mkdir(parents=True, exist_ok=True)

    df_to_save = df.copy()
    if sort_by:
        df_to_save = df_to_save.sort_values(by=list(sort_by)).reset_index(drop=True)

    tmp_path = path.with_suffix(".tmp.parquet")
    df_to_save.to_parquet(tmp_path, engine="pyarrow", index=False)

    # Атомарная замена гарантирует, что целевой файл никогда не останется битым при сбое
    tmp_path.replace(path)

    logger.info(f"Сохранен Parquet: {path} (строк: {len(df_to_save):,})")
    return path


def read_parquet(file_path: str | Path) -> pd.DataFrame:
    """Читает Parquet из слоя Silver/Gold."""
    path = Path(file_path)
    if not path.exists():
        raise FileNotFoundError(f"Parquet-файл не найден: {path.resolve()}")

    return pd.read_parquet(path, engine="pyarrow")