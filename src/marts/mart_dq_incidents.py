"""Витрина mart_dq_incidents: сводный журнал проверок и инцидентов качества данных
по всем источникам и 6 категориям DQ из ТЗ.

Источник: data/quarantine/dq_run_summary.parquet (или DataFrame из run_quality_gate)
Выход:    data/gold/mart_dq_incidents.parquet + PostgreSQL gold.mart_dq_incidents
Гранулярность: 1 строка = (batch_id, source, rule_id)
"""

import pandas as pd

from src.utils.config import PipelineConfig, load_config
from src.utils.db import get_db_engine, write_df_to_postgres_idempotent
from src.utils.io import read_parquet, write_parquet_idempotent
from src.utils.logger import get_logger

logger = get_logger(__name__)


def build_mart(summary_df: pd.DataFrame, quarantine_df: pd.DataFrame | None = None) -> pd.DataFrame:
    """Формирует аналитическую витрину качества данных mart_dq_incidents."""
    mart = summary_df.copy()

    mart["passed_rows"] = (mart["total_rows"] - mart["failed_rows"]).clip(lower=0).astype("int64")
    mart["reject_rate_pct"] = (
        (mart["failed_rows"] / mart["total_rows"].replace(0, pd.NA) * 100.0)
        .fillna(0.0)
        .round(4)
    )
    mart["pass_rate_pct"] = (mart["pass_rate"] * 100.0).round(4)
    mart["check_status"] = mart["failed_rows"].apply(lambda x: "INCIDENT" if x > 0 else "PASSED")

    # Если передан DataFrame с отбракованными записями, подтягиваем пример _source_row_num для трассировки
    if quarantine_df is not None and not quarantine_df.empty:
        sample_rows: dict[tuple[str, str], int] = {}
        for _, q_row in quarantine_df.iterrows():
            src = str(q_row.get("source", ""))
            row_num = int(q_row.get("_source_row_num", -1))
            rules_str = str(q_row.get("dq_rule_failed", ""))
            for r_id in [r.strip() for r in rules_str.split(";") if r.strip()]:
                if (src, r_id) not in sample_rows:
                    sample_rows[(src, r_id)] = row_num

        mart["sample_failed_row_num"] = [
            sample_rows.get((str(r["source"]), str(r["rule_id"])), pd.NA)
            for _, r in mart.iterrows()
        ]
    else:
        mart["sample_failed_row_num"] = pd.Series(pd.NA, index=mart.index, dtype="Int64")

    ordered_cols = [
        "batch_id",
        "detected_at",
        "source",
        "category",
        "rule_id",
        "description",
        "total_rows",
        "passed_rows",
        "failed_rows",
        "pass_rate_pct",
        "reject_rate_pct",
        "check_status",
        "sample_failed_row_num",
    ]
    mart = mart[ordered_cols].sort_values(["source", "category", "rule_id"]).reset_index(drop=True)
    return mart


def run_mart_dq_incidents(
    cfg: PipelineConfig | None = None,
    summary_df: pd.DataFrame | None = None,
    quarantine_df: pd.DataFrame | None = None,
    load_to_db: bool = True,
) -> pd.DataFrame:
    """Строит витрину mart_dq_incidents, сохраняет в Parquet и загружает в PostgreSQL."""
    cfg = cfg or load_config()
    q_dir = cfg.paths.quarantine.dir

    if summary_df is None:
        summary_df = read_parquet(q_dir / "dq_run_summary.parquet")

    if quarantine_df is None:
        parts = []
        for path in (
            cfg.paths.quarantine.telecom,
            cfg.paths.quarantine.weather,
            cfg.paths.quarantine.news,
            cfg.paths.quarantine.news_events,
            cfg.paths.quarantine.moex,
        ):
            if path.exists():
                df_part = read_parquet(path)
                if not df_part.empty:
                    parts.append(df_part)
        quarantine_df = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()

    mart = build_mart(summary_df=summary_df, quarantine_df=quarantine_df)
    out_path = cfg.paths.gold.dq_incidents
    write_parquet_idempotent(mart, out_path, sort_by=["source", "category", "rule_id"])

    if load_to_db:
        engine = get_db_engine(cfg.database.connection)
        write_df_to_postgres_idempotent(
            df=mart,
            table_name="mart_dq_incidents",
            schema=cfg.database.schemas.gold,
            engine=engine,
            if_exists="replace",
        )

    incidents_total = int(mart["failed_rows"].sum())
    logger.info(
        f"mart_dq_incidents: {mart.shape[0]} правил, инцидентов={incidents_total:,} -> {out_path}"
    )
    return mart


if __name__ == "__main__":
    run_mart_dq_incidents()