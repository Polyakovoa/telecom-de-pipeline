"""
Этап 4 (Quality Gate): движок валидации и маршрутизации в карантин.

Сохраняет:
- индивидуальные файлы карантина из cfg.paths.quarantine (telecom_quarantine.parquet и т.д.);
- общую сводку dq_run_summary.parquet (+ PostgreSQL quarantine.dq_run_summary и quarantine.quarantine_records).
"""

import json
from dataclasses import dataclass
from datetime import datetime, timezone

import pandas as pd

from src.ingestion.external_loader import load_all_external_raw
from src.ingestion.telecom_loader import load_telecom_raw
from src.quality.rules import (
    DQRule,
    build_external_rules,
    build_telecom_rules,
    check_required_columns,
)
from src.utils.config import PipelineConfig, load_config
from src.utils.db import get_db_engine, write_df_to_postgres_idempotent
from src.utils.io import write_parquet_idempotent
from src.utils.logger import get_logger

logger = get_logger(__name__)


@dataclass
class ValidationResult:
    source: str
    valid_df: pd.DataFrame
    quarantine_df: pd.DataFrame
    summary_df: pd.DataFrame


def _serialize_row_to_json(row: pd.Series) -> str:
    record = {}
    for k, v in row.items():
        if pd.isna(v):
            record[str(k)] = None
        elif isinstance(v, pd.Timestamp):
            record[str(k)] = v.isoformat()
        else:
            record[str(k)] = v.item() if hasattr(v, "item") else v
    return json.dumps(record, ensure_ascii=False, default=str)


def validate_dataframe(
    df: pd.DataFrame,
    source: str,
    rules: list[DQRule],
    cfg: PipelineConfig,
    context: dict | None = None,
    detected_at: datetime | None = None,
) -> ValidationResult:
    context = context or {}
    now_utc = pd.Timestamp(detected_at or datetime.now(timezone.utc)).tz_convert("UTC")
    batch_id = str(df["batch_id"].iloc[0]) if "batch_id" in df.columns and not df.empty else "unknown"

    missing_cols = check_required_columns(df, source)
    if missing_cols:
        msg = f"[dq:{source}] КРИТИЧЕСКАЯ ОШИБКА СХЕМЫ: отсутствуют обязательные колонки {missing_cols}"
        logger.error(msg)
        raise ValueError(msg)

    total_rows = len(df)
    overall_valid = pd.Series(True, index=df.index)
    failed_rules_per_row: dict[int, list[str]] = {idx: [] for idx in df.index}
    failed_cats_per_row: dict[int, list[str]] = {idx: [] for idx in df.index}
    failed_reasons_per_row: dict[int, list[str]] = {idx: [] for idx in df.index}

    summary_rows: list[dict] = [
        {
            "batch_id": batch_id,
            "detected_at": now_utc,
            "source": source,
            "rule_id": f"{source.upper()}_SCHEMA_001",
            "category": "schema",
            "description": "Проверка наличия обязательных колонок схемы",
            "total_rows": total_rows,
            "failed_rows": 0,
            "pass_rate": 1.0,
        }
    ]

    for rule in rules:
        mask = rule.check_fn(df, cfg, context).fillna(False).astype(bool)
        failed_mask = ~mask
        failed_count = int(failed_mask.sum())

        if failed_count > 0:
            overall_valid = overall_valid & mask
            for idx in df.index[failed_mask]:
                failed_rules_per_row[idx].append(rule.rule_id)
                if rule.category not in failed_cats_per_row[idx]:
                    failed_cats_per_row[idx].append(rule.category)
                failed_reasons_per_row[idx].append(rule.description)

        summary_rows.append(
            {
                "batch_id": batch_id,
                "detected_at": now_utc,
                "source": source,
                "rule_id": rule.rule_id,
                "category": rule.category,
                "description": rule.description,
                "total_rows": total_rows,
                "failed_rows": failed_count,
                "pass_rate": round(1.0 - (failed_count / total_rows), 6) if total_rows else 1.0,
            }
        )

    valid_df = df.loc[overall_valid].copy().reset_index(drop=True)
    bad_df = df.loc[~overall_valid].copy()

    if bad_df.empty:
        quarantine_df = pd.DataFrame(
            columns=[
                "batch_id",
                "detected_at",
                "source",
                "source_file",
                "_source_row_num",
                "dq_rule_failed",
                "dq_category",
                "dq_reason",
                "raw_payload",
            ]
        )
    else:
        quarantine_df = pd.DataFrame(
            {
                "batch_id": batch_id,
                "detected_at": now_utc,
                "source": source,
                "source_file": (
                    bad_df["source_file"].astype(str)
                    if "source_file" in bad_df.columns
                    else f"{source}.csv"
                ),
                "_source_row_num": (
                    bad_df["_source_row_num"].astype("int64")
                    if "_source_row_num" in bad_df.columns
                    else bad_df.index.astype("int64") + 1
                ),
                "dq_rule_failed": ["; ".join(failed_rules_per_row[i]) for i in bad_df.index],
                "dq_category": ["; ".join(failed_cats_per_row[i]) for i in bad_df.index],
                "dq_reason": ["; ".join(failed_reasons_per_row[i]) for i in bad_df.index],
                "raw_payload": [_serialize_row_to_json(row) for _, row in bad_df.iterrows()],
            }
        ).reset_index(drop=True)

    summary_df = pd.DataFrame(summary_rows)
    logger.info(
        f"[dq:{source}] проверено={total_rows:,}, валидных={len(valid_df):,}, "
        f"в карантин={len(quarantine_df):,} ({len(quarantine_df) / total_rows:.2%})"
    )

    return ValidationResult(
        source=source,
        valid_df=valid_df,
        quarantine_df=quarantine_df,
        summary_df=summary_df,
    )


def _compute_external_time_context(external_dfs: dict[str, pd.DataFrame], tz: str) -> dict:
    min_candidates = []
    max_candidates = []

    for df in external_dfs.values():
        ts_col = "timestamp" if "timestamp" in df.columns else ("hour_ts" if "hour_ts" in df.columns else None)
        if ts_col and not df.empty:
            parsed = pd.to_datetime(df[ts_col], errors="coerce")
            if parsed.dt.tz is None:
                parsed = parsed.dt.tz_localize(tz, ambiguous="NaT", nonexistent="NaT")
            else:
                parsed = parsed.dt.tz_convert(tz)
            parsed = parsed.dropna()
            if not parsed.empty:
                min_candidates.append(parsed.min())
                max_candidates.append(parsed.max())

    if not min_candidates or not max_candidates:
        return {}

    return {
        "external_min_ts": min(min_candidates) - pd.Timedelta(hours=3),
        "external_max_ts": max(max_candidates) + pd.Timedelta(hours=3),
    }


def run_quality_gate(
    cfg: PipelineConfig | None = None,
    telecom_df: pd.DataFrame | None = None,
    external_dfs: dict[str, pd.DataFrame] | None = None,
    save_quarantine: bool = True,
    load_to_db: bool = True,
) -> tuple[pd.DataFrame, dict[str, pd.DataFrame], pd.DataFrame, pd.DataFrame]:
    cfg = cfg or load_config()
    now_utc = datetime.now(timezone.utc)
    tz = cfg.project.timezone

    telecom_raw = telecom_df if telecom_df is not None else load_telecom_raw(cfg=cfg)
    external_raw = external_dfs if external_dfs is not None else load_all_external_raw(cfg=cfg)

    valid_external: dict[str, pd.DataFrame] = {}
    quarantine_by_source: dict[str, pd.DataFrame] = {}
    summary_parts: list[pd.DataFrame] = []

    for ext_name, ext_df in external_raw.items():
        res = validate_dataframe(
            df=ext_df,
            source=ext_name,
            rules=build_external_rules(ext_name, cfg),
            cfg=cfg,
            detected_at=now_utc,
        )
        valid_external[ext_name] = res.valid_df
        quarantine_by_source[ext_name] = res.quarantine_df
        summary_parts.append(res.summary_df)

    context = _compute_external_time_context(valid_external, tz=tz)
    tel_res = validate_dataframe(
        df=telecom_raw,
        source="telecom",
        rules=build_telecom_rules(cfg),
        cfg=cfg,
        context=context,
        detected_at=now_utc,
    )
    quarantine_by_source["telecom"] = tel_res.quarantine_df
    summary_parts.append(tel_res.summary_df)

    non_empty_q = [q for q in quarantine_by_source.values() if not q.empty]
    all_quarantine_df = (
        pd.concat(non_empty_q, ignore_index=True) if non_empty_q else tel_res.quarantine_df.copy()
    )
    all_summary_df = pd.concat(summary_parts, ignore_index=True)

    if save_quarantine:
        q_paths = cfg.paths.quarantine
        per_source_files = {
            "telecom": q_paths.telecom,
            "weather": q_paths.weather,
            "news": q_paths.news,
            "news_events": q_paths.news_events,
            "moex": q_paths.moex,
        }
        for src_name, target_path in per_source_files.items():
            q_df = quarantine_by_source[src_name]
            write_parquet_idempotent(
                q_df,
                target_path,
                sort_by=["_source_row_num"] if not q_df.empty else None,
            )

        write_parquet_idempotent(
            all_summary_df,
            q_paths.dir / "dq_run_summary.parquet",
            sort_by=["source", "rule_id"],
        )

        if load_to_db:
            engine = get_db_engine(cfg.database.connection)
            q_schema = cfg.database.schemas.quarantine
            write_df_to_postgres_idempotent(
                df=all_quarantine_df,
                table_name="quarantine_records",
                schema=q_schema,
                engine=engine,
                if_exists="replace",
            )
            write_df_to_postgres_idempotent(
                df=all_summary_df,
                table_name="dq_run_summary",
                schema=q_schema,
                engine=engine,
                if_exists="replace",
            )

    return tel_res.valid_df, valid_external, all_quarantine_df, all_summary_df


if __name__ == "__main__":
    valid_tel, valid_ext, quarantine_all, summary_all = run_quality_gate()
    print("\n=== Сводка Quality Gate (6 категорий проверок) ===")
    print(
        summary_all[
            ["source", "category", "rule_id", "total_rows", "failed_rows", "pass_rate"]
        ].to_string(index=False)
    )
    print(f"\nВсего записей в карантине: {len(quarantine_all):,}")