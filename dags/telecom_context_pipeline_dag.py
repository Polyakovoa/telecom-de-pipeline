"""
Этап 7: Apache Airflow DAG для регулярного и воспроизводимого запуска
пайплайна telecom-de-pipeline (Medallion Architecture).

Граф зависимостей задач:
    ingestion_bronze >> quality_gate >> silver_transform >> gold_marts
"""

from datetime import datetime, timedelta
from pathlib import Path
import os
import sys

from airflow import DAG
from airflow.operators.python import PythonOperator

# Добавляем корень репозитория в PYTHONPATH для импорта модулей src.*
_CANDIDATE_PROJECT = Path("/opt/airflow/project")
PROJECT_ROOT = _CANDIDATE_PROJECT if _CANDIDATE_PROJECT.exists() else Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.ingestion.external_loader import load_all_external_raw
from src.ingestion.telecom_loader import generate_batch_id, load_telecom_raw
from src.marts.mart_cell_kpi_hourly import run_mart_cell_kpi_hourly
from src.marts.mart_dq_incidents import run_mart_dq_incidents
from src.marts.mart_tower_aggregates import run_mart_tower_aggregates
from src.quality.validator import run_quality_gate
from src.transformations.clean_external import run_clean_external
from src.transformations.clean_telecom import run_clean_telecom
from src.transformations.enrich_silver import run_enrich_silver
from src.utils.config import load_config

CONFIG_PATH = str(PROJECT_ROOT / "config" / "pipeline_config.yaml")

DEFAULT_ARGS = {
    "owner": "team18_telecom_de",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=15),
}


def task_ingestion_bronze(**context) -> str:
    """Шаг 1: Загрузка сырых источников и запись в слой Bronze PostgreSQL."""
    os.chdir(PROJECT_ROOT)
    cfg = load_config(CONFIG_PATH)
    batch_id = generate_batch_id()
    load_telecom_raw(cfg=cfg, batch_id=batch_id, save_to_bronze_db=True)
    load_all_external_raw(cfg=cfg, batch_id=batch_id, save_to_bronze_db=True)
    return batch_id


def task_quality_gate(**context) -> None:
    """Шаг 2: Валидация по 6 категориям DQ и маршрутизация брака в карантин."""
    os.chdir(PROJECT_ROOT)
    cfg = load_config(CONFIG_PATH)
    run_quality_gate(cfg=cfg, save_quarantine=True, load_to_db=True)


def task_silver_transform(**context) -> None:
    """Шаг 3: Очистка, дедупликация и обогащение телеметрии в слой Silver."""
    os.chdir(PROJECT_ROOT)
    cfg = load_config(CONFIG_PATH)
    valid_tel, valid_ext, _, _ = run_quality_gate(
        cfg=cfg, save_quarantine=False, load_to_db=False
    )
    telecom_clean, dim_towers = run_clean_telecom(
        cfg=cfg, df_raw=valid_tel, load_to_db=True
    )
    external_clean = run_clean_external(
        cfg=cfg,
        weather_df_raw=valid_ext["weather"],
        news_df_raw=valid_ext["news"],
        news_events_df_raw=valid_ext["news_events"],
        moex_df_raw=valid_ext["moex"],
        load_to_db=True,
    )
    run_enrich_silver(
        cfg=cfg,
        telecom=telecom_clean,
        weather=external_clean["weather_hourly"],
        news=external_clean["news_hourly"],
        news_events=external_clean["news_events_hourly"],
        moex=external_clean["moex_hourly"],
        dim_towers=dim_towers,
        load_to_db=True,
    )


def task_gold_marts(**context) -> None:
    """Шаг 4: Построение 3 целевых аналитических витрин в слой Gold."""
    os.chdir(PROJECT_ROOT)
    cfg = load_config(CONFIG_PATH)
    mart_kpi = run_mart_cell_kpi_hourly(cfg=cfg, load_to_db=True)
    run_mart_tower_aggregates(cfg=cfg, kpi_hourly_df=mart_kpi, load_to_db=True)
    run_mart_dq_incidents(cfg=cfg, load_to_db=True)


with DAG(
    dag_id="telecom_context_pipeline",
    description="ETL-конвейер телеметрии базовых станций и внешнего контекста (Bronze -> Silver -> Gold)",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2025, 1, 1),
    schedule="@hourly",
    catchup=False,
    max_active_runs=1,
    tags=["telecom", "mts-hackathon", "medallion", "team18"],
) as dag:
    t1_ingestion = PythonOperator(
        task_id="ingestion_bronze",
        python_callable=task_ingestion_bronze,
    )

    t2_dq_gate = PythonOperator(
        task_id="quality_gate",
        python_callable=task_quality_gate,
    )

    t3_silver = PythonOperator(
        task_id="silver_transform",
        python_callable=task_silver_transform,
    )

    t4_gold = PythonOperator(
        task_id="gold_marts",
        python_callable=task_gold_marts,
    )

    t1_ingestion >> t2_dq_gate >> t3_silver >> t4_gold