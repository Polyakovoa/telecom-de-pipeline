"""
Этап 7: Единый CLI-оркестратор конвейера telecom-de-pipeline.

Граф выполнения (Medallion Architecture):
    1. Ingestion (Bronze)   -> загрузка сырых CSV + batch_id, запись в bronze.*
    2. Quality Gate         -> проверка по 6 категориям DQ, маршрутизация брака в quarantine.*
    3. Transformations        -> очистка, дедупликация и обогащение в silver.*
    4. Gold Marts           -> построение 3 аналитических витрин в gold.*

Примеры запуска из корня репозитория:
    python -m src.run_pipeline
    python -m src.run_pipeline --no-db
    python -m src.run_pipeline --inject-dirty-sample
"""

import argparse
import time
from datetime import datetime, timezone

import pandas as pd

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
from src.utils.logger import get_logger

logger = get_logger(__name__)


def inject_demo_dirty_records(telecom_df: pd.DataFrame) -> pd.DataFrame:
    """
    Добавляет в копию телеметрии 4 синтетические некорректные записи (в памяти, не меняя CSV на диске)
    для демонстрации срабатывания правил Quality Gate и маршрутизации в карантин:
    1. Неизвестный tower_id = 99 (Referential Integrity: TEL_REF_001)
    2. Отрицательная скорость download_speed = -15.5 (Validity / Range: TEL_VALID_002)
    3. Нарушение инварианта congestion = 1 при latency = 42.0 мс (Validity / Invariant: TEL_VALID_002)
    4. Дубликат по первичному ключу (timestamp, tower_id) (Uniqueness: TEL_UNIQ_001)
    """
    sample = telecom_df.iloc[:4].copy()
    max_row_num = int(telecom_df["_source_row_num"].max())
    sample["_source_row_num"] = [max_row_num + 1, max_row_num + 2, max_row_num + 3, max_row_num + 4]

    # 1. Нарушение ссылочной целостности
    sample.iloc[0, sample.columns.get_loc("tower_id")] = 99
    # 2. Выход за физический диапазон KPI
    sample.iloc[1, sample.columns.get_loc("download_speed")] = -15.5
    # 3. Нарушение доменного инварианта congestion == 1 -> latency >= 145
    sample.iloc[2, sample.columns.get_loc("congestion")] = 1
    sample.iloc[2, sample.columns.get_loc("latency")] = 42.0
    # 4. Дубликат первичного ключа (совпадает с 5-й строкой исходного датасета)
    sample.iloc[3, sample.columns.get_loc("timestamp")] = telecom_df.iloc[4]["timestamp"]
    sample.iloc[3, sample.columns.get_loc("tower_id")] = telecom_df.iloc[4]["tower_id"]

    logger.warning(
        "[demo] В поток телеметрии добавлены 4 демонстрационные некорректные записи для теста карантина."
    )
    return pd.concat([telecom_df, sample], ignore_index=True)


def run_full_pipeline(
    config_path: str = "config/pipeline_config.yaml",
    load_to_db: bool = True,
    inject_dirty_sample: bool = False,
) -> dict:
    """Запускает полный цикл обработки данных от Raw до Gold."""
    t_start = time.perf_counter()
    cfg = load_config(config_path)
    now_utc = datetime.now(timezone.utc)
    batch_id = generate_batch_id(now_utc)

    logger.info("=" * 70)
    logger.info(f"ЗАПУСК ПАЙПЛАЙНА: {cfg.project.name} | batch_id={batch_id} | load_to_db={load_to_db}")
    logger.info("=" * 70)

    # --- ШАГ 1: INGESTION (BRONZE) ---
    logger.info("[Step 1/4] Ingestion: чтение сырых данных и фиксация слоя Bronze...")
    telecom_raw = load_telecom_raw(cfg=cfg, batch_id=batch_id, save_to_bronze_db=load_to_db)
    external_raw = load_all_external_raw(cfg=cfg, batch_id=batch_id, save_to_bronze_db=load_to_db)

    if inject_dirty_sample:
        telecom_raw = inject_demo_dirty_records(telecom_raw)

    # --- ШАГ 2: QUALITY GATE & QUARANTINE ---
    logger.info("[Step 2/4] Quality Gate: проверка контрактов и маршрутизация брака в карантин...")
    valid_telecom, valid_external, quarantine_df, dq_summary_df = run_quality_gate(
        cfg=cfg,
        telecom_df=telecom_raw,
        external_dfs=external_raw,
        save_quarantine=True,
        load_to_db=load_to_db,
    )

    # --- ШАГ 3: TRANSFORMATIONS (SILVER) ---
    logger.info("[Step 3/4] Silver Layer: очистка, дедупликация и обогащение телеметрии...")
    telecom_clean, dim_towers = run_clean_telecom(
        cfg=cfg,
        df_raw=valid_telecom,
        load_to_db=load_to_db,
    )
    external_clean = run_clean_external(
        cfg=cfg,
        weather_df_raw=valid_external["weather"],
        news_df_raw=valid_external["news"],
        news_events_df_raw=valid_external["news_events"],
        moex_df_raw=valid_external["moex"],
        load_to_db=load_to_db,
    )
    enriched_telecom = run_enrich_silver(
        cfg=cfg,
        telecom=telecom_clean,
        weather=external_clean["weather_hourly"],
        news=external_clean["news_hourly"],
        news_events=external_clean["news_events_hourly"],
        moex=external_clean["moex_hourly"],
        dim_towers=dim_towers,
        load_to_db=load_to_db,
    )

    # --- ШАГ 4: ANALYTICAL MARTS (GOLD) ---
    logger.info("[Step 4/4] Gold Layer: построение 3 аналитических витрин...")
    mart_kpi = run_mart_cell_kpi_hourly(
        cfg=cfg,
        enriched_df=enriched_telecom,
        load_to_db=load_to_db,
    )
    mart_towers = run_mart_tower_aggregates(
        cfg=cfg,
        kpi_hourly_df=mart_kpi,
        load_to_db=load_to_db,
    )
    mart_dq = run_mart_dq_incidents(
        cfg=cfg,
        summary_df=dq_summary_df,
        quarantine_df=quarantine_df,
        load_to_db=load_to_db,
    )

    elapsed = time.perf_counter() - t_start
    logger.info("=" * 70)
    logger.info(
        f"ПАЙПЛАЙН УСПЕШНО ЗАВЕРШЕН за {elapsed:.2f} с | "
        f"Silver={len(enriched_telecom):,} | "
        f"Gold KPI={len(mart_kpi):,} | "
        f"Gold Towers={len(mart_towers):,} | "
        f"Quarantine={len(quarantine_df):,}"
    )
    logger.info("=" * 70)

    return {
        "batch_id": batch_id,
        "quarantine": quarantine_df,
        "dq_summary": dq_summary_df,
        "dim_towers": dim_towers,
        "enriched_telecom": enriched_telecom,
        "mart_cell_kpi_hourly": mart_kpi,
        "mart_tower_aggregates": mart_towers,
        "mart_dq_incidents": mart_dq,
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Запуск ETL-пайплайна telecom-de-pipeline")
    parser.add_argument(
        "--config",
        type=str,
        default="config/pipeline_config.yaml",
        help="Путь к YAML-файлу конфигурации",
    )
    parser.add_argument(
        "--no-db",
        action="store_true",
        help="Не записывать таблицы в PostgreSQL (только локальные Parquet-файлы)",
    )
    parser.add_argument(
        "--inject-dirty-sample",
        action="store_true",
        help="Подмешать в памяти 4 некорректные строки телеметрии для проверки карантина",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run_full_pipeline(
        config_path=args.config,
        load_to_db=not args.no_db,
        inject_dirty_sample=args.inject_dirty_sample,
    )