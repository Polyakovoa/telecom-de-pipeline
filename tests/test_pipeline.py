"""
Этап 7: Unit- и интеграционные тесты пайплайна telecom-de-pipeline.

Проверяемые свойства:
1. Quality Gate (schema, completeness, uniqueness, validity + invariants, referential, freshness).
2. Маршрутизация бракованных записей в карантин с сохранением raw_payload.
3. Детерминированная дедупликация и разрешение late-arriving записей в Silver.
4. Идемпотентность повторного прогона всего конвейера (Raw -> Silver -> Gold).

Запуск из корня репозитория:
    pytest -v
"""

from datetime import datetime, timezone

import pandas as pd
import pytest

from src.quality.rules import build_telecom_rules
from src.quality.validator import validate_dataframe
from src.run_pipeline import inject_demo_dirty_records, run_full_pipeline
from src.transformations.clean_telecom import clean_telecom
from src.utils.config import load_config


@pytest.fixture(scope="module")
def cfg():
    return load_config("config/pipeline_config.yaml")


def _sample_valid_telecom_df() -> pd.DataFrame:
    """Создаёт минимальный валидный набор телеметрии для изолированных unit-тестов."""
    return pd.DataFrame(
        {
            "timestamp": [
                "2025-01-10 10:00:00",
                "2025-01-10 10:00:00",
                "2025-01-10 11:00:00",
            ],
            "tower_id": [1, 2, 1],
            "users_connected": [120, 250, 480],
            "download_speed": [45.5, 32.0, 12.4],
            "upload_speed": [18.2, 14.1, 5.5],
            "latency": [28.0, 35.5, 162.0],
            "weather": ["Clear", "Snow", "Rain"],
            "congestion": [0, 0, 1],
            "batch_id": ["test_batch"] * 3,
            "ingested_at": [pd.Timestamp("2025-01-10T12:00:00Z")] * 3,
            "source_file": ["test.csv"] * 3,
            "_source_row_num": [1, 2, 3],
        }
    )


def test_quality_gate_schema_violation_raises(cfg):
    """При отсутствии обязательной колонки Quality Gate должен выбросить ValueError."""
    broken_df = _sample_valid_telecom_df().drop(columns=["latency"])
    with pytest.raises(ValueError, match="КРИТИЧЕСКАЯ ОШИБКА СХЕМЫ"):
        validate_dataframe(
            df=broken_df,
            source="telecom",
            rules=build_telecom_rules(cfg),
            cfg=cfg,
        )


def test_quality_gate_routes_dirty_rows_to_quarantine(cfg):
    """Проверяет перехват всех типов аномалий и изоляцию их в quarantine_df."""
    base_df = _sample_valid_telecom_df()
    # Добавляем 2 строки, чтобы inject_demo_dirty_records мог создать дубликат 5-й строки
    extra = base_df.iloc[:2].copy()
    extra["timestamp"] = ["2025-01-10 12:00:00", "2025-01-10 13:00:00"]
    extra["_source_row_num"] = [4, 5]
    clean_5 = pd.concat([base_df, extra], ignore_index=True)

    dirty_df = inject_demo_dirty_records(clean_5)
    res = validate_dataframe(
        df=dirty_df,
        source="telecom",
        rules=build_telecom_rules(cfg),
        cfg=cfg,
        detected_at=datetime(2025, 1, 15, tzinfo=timezone.utc),
    )

    assert len(res.quarantine_df) > 0, "Ожидались отбракованные записи в карантине"
    failed_rules_joined = " ".join(res.quarantine_df["dq_rule_failed"].tolist())
    assert "TEL_REF_001" in failed_rules_joined
    assert "TEL_VALID_002" in failed_rules_joined
    assert "TEL_UNIQ_001" in failed_rules_joined
    assert res.quarantine_df["raw_payload"].notna().all()


def test_silver_deduplication_prefers_latest_ingested_at(cfg):
    """При дубле по ключу (timestamp, tower_id) в Silver должна остаться запись с более свежим ingested_at."""
    df = pd.DataFrame(
        {
            "timestamp": ["2025-01-15 14:00:00", "2025-01-15 14:00:00"],
            "tower_id": [3, 3],
            "users_connected": [100, 333],
            "download_speed": [50.0, 21.5],
            "upload_speed": [20.0, 9.5],
            "latency": [25.0, 68.0],
            "weather": ["Clear", "Rain"],
            "congestion": [0, 0],
            "batch_id": ["batch_old", "batch_new"],
            "ingested_at": [
                pd.Timestamp("2025-01-15T14:05:00Z"),
                pd.Timestamp("2025-01-15T15:30:00Z"),
            ],
            "source_file": ["old.csv", "new.csv"],
            "_source_row_num": [10, 1],
        }
    )

    cleaned = clean_telecom(df_raw=df, tz=cfg.project.timezone)
    assert len(cleaned) == 1
    assert int(cleaned["users_connected"].iloc[0]) == 333
    assert cleaned["telecom_weather"].iloc[0] == "Rain"


def test_end_to_end_pipeline_idempotency():
    """Два последовательных запуска пайплайна должны давать идентичные витрины Gold."""
    run_1 = run_full_pipeline(load_to_db=False, inject_dirty_sample=False)
    run_2 = run_full_pipeline(load_to_db=False, inject_dirty_sample=False)

    kpi_1 = run_1["mart_cell_kpi_hourly"]
    kpi_2 = run_2["mart_cell_kpi_hourly"]
    towers_1 = run_1["mart_tower_aggregates"]
    towers_2 = run_2["mart_tower_aggregates"]

    assert kpi_1.shape == kpi_2.shape == (3605, 61)
    assert towers_1.shape == towers_2.shape == (5, 25)
    assert not kpi_1.duplicated(subset=["hour_ts", "tower_id"]).any()
    meta_cols = [c for c in ["batch_id", "ingested_at"] if c in kpi_1.columns]
    pd.testing.assert_frame_equal(kpi_1.drop(columns=meta_cols), kpi_2.drop(columns=meta_cols))
    pd.testing.assert_frame_equal(towers_1, towers_2)