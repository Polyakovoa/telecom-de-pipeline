from sqlalchemy import text
import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from src.utils.config import DatabaseSettings
from src.utils.logger import get_logger

logger = get_logger(__name__)


def get_db_engine(db_settings: DatabaseSettings) -> Engine:
    """Создает движок SQLAlchemy для подключения к PostgreSQL."""
    import sqlalchemy as _sa

    conn_url = db_settings.url
    if _sa.__version__.startswith("1.") and "postgresql+psycopg://" in conn_url:
        conn_url = conn_url.replace("postgresql+psycopg://", "postgresql+psycopg2://", 1)

    engine = create_engine(
        conn_url,
        pool_pre_ping=True,
    )
    return engine


def check_db_connection(engine: Engine) -> bool:
    """Проверяет доступность базы данных тестовым запросом SELECT 1."""
    try:
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
        logger.info("Подключение к PostgreSQL успешно установлено.")
        return True
    except Exception as exc:
        logger.error(f"Ошибка подключения к PostgreSQL: {exc}")
        raise


def write_df_to_postgres_idempotent(
    df: pd.DataFrame,
    table_name: str,
    schema: str,
    engine: Engine,
    if_exists: str = "replace",
) -> None:
    """
    Идемпотентно записывает DataFrame в PostgreSQL внутри единой транзакции.
    """
    logger.info(f"Запись в БД: {schema}.{table_name} (строк: {len(df):,}, режим: {if_exists})")

    with engine.begin() as conn:
        if schema:
            conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {schema}"))
        df.to_sql(
            name=table_name,
            con=conn,
            schema=schema,
            if_exists=if_exists,
            index=False,
            method="multi",
            chunksize=1000,
        )

    logger.info(f"Таблица {schema}.{table_name} успешно обновлена.")