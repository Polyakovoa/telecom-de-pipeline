"""
Этап 4 (Quality Gate): декларативный набор правил качества данных (6 категорий ТЗ),
синхронизированный с секцией data_quality в config/pipeline_config.yaml.
"""

from dataclasses import dataclass
from typing import Callable

import pandas as pd

from src.utils.config import PipelineConfig


@dataclass(frozen=True)
class DQRule:
    rule_id: str
    category: str  # schema | completeness | uniqueness | validity | referential | freshness
    source: str
    description: str
    check_fn: Callable[[pd.DataFrame, PipelineConfig, dict], pd.Series]


REQUIRED_COLUMNS: dict[str, tuple[str, ...]] = {
    "telecom": (
        "timestamp",
        "tower_id",
        "users_connected",
        "download_speed",
        "upload_speed",
        "latency",
        "weather",
        "congestion",
    ),
    "weather": (
        "timestamp",
        "temperature_2m",
        "relative_humidity_2m",
        "precipitation",
        "weather_code",
        "wind_speed_10m",
    ),
    "news": (
        "timestamp",
        "url",
        "seen_utc",
        "avg_tone",
    ),
    "news_events": (
        "event_id",
        "timestamp",
        "event_code",
        "quad_class",
        "goldstein",
        "num_mentions",
        "avg_tone",
    ),
    "moex": (
        "timestamp",
        "open",
        "high",
        "low",
        "close",
        "volume",
    ),
}


def check_required_columns(df: pd.DataFrame, source: str) -> list[str]:
    required = REQUIRED_COLUMNS.get(source, ())
    return [col for col in required if col not in df.columns]


def _not_null_series(df: pd.DataFrame, cols: list[str]) -> pd.Series:
    valid = pd.Series(True, index=df.index)
    for col in cols:
        if col not in df.columns:
            continue
        s = df[col]
        is_ok = s.notna()
        if pd.api.types.is_string_dtype(s) or s.dtype == object:
            is_ok = is_ok & (s.astype(str).str.strip() != "")
        valid = valid & is_ok
    return valid


def _unique_key_series(df: pd.DataFrame, key_cols: list[str]) -> pd.Series:
    if not all(c in df.columns for c in key_cols):
        return pd.Series(True, index=df.index)
    sort_cols = [c for c in ("ingested_at", "_source_row_num") if c in df.columns]
    if sort_cols:
        ordered_idx = df.sort_values(sort_cols, kind="mergesort").index
        is_dup = df.loc[ordered_idx].duplicated(subset=key_cols, keep="last")
        return ~is_dup.reindex(df.index, fill_value=False)
    return ~df.duplicated(subset=key_cols, keep="last")


def build_telecom_rules(cfg: PipelineConfig) -> list[DQRule]:
    dq = cfg.data_quality.telecom
    fresh = cfg.data_quality.freshness
    tz = cfg.project.timezone

    def _valid_timestamp(df: pd.DataFrame, _: PipelineConfig, __: dict) -> pd.Series:
        return pd.to_datetime(df["timestamp"], errors="coerce").notna()

    def _valid_ranges_and_invariants(df: pd.DataFrame, _: PipelineConfig, __: dict) -> pd.Series:
        users = pd.to_numeric(df["users_connected"], errors="coerce")
        dl = pd.to_numeric(df["download_speed"], errors="coerce")
        ul = pd.to_numeric(df["upload_speed"], errors="coerce")
        lat = pd.to_numeric(df["latency"], errors="coerce")
        cong = pd.to_numeric(df["congestion"], errors="coerce")
        weather_ok = df["weather"].astype(str).str.strip().isin(dq.valid_weather)

        bounds_ok = (
            users.between(dq.bounds.users_connected.min, dq.bounds.users_connected.max)
            & dl.between(dq.bounds.download_speed.min, dq.bounds.download_speed.max)
            & ul.between(dq.bounds.upload_speed.min, dq.bounds.upload_speed.max)
            & lat.between(dq.bounds.latency.min, dq.bounds.latency.max)
            & cong.isin([0, 1])
            & weather_ok
        )
        # Бизнес-инвариант из конфига: при congestion == 1 задержка должна быть >= congestion_min_latency
        invariant_ok = (cong == 0) | (lat >= dq.invariants.congestion_min_latency)
        return bounds_ok & invariant_ok

    def _ref_tower_id(df: pd.DataFrame, _: PipelineConfig, __: dict) -> pd.Series:
        towers = pd.to_numeric(df["tower_id"], errors="coerce")
        return towers.isin(dq.valid_towers)

    def _ref_time_window(df: pd.DataFrame, _: PipelineConfig, context: dict) -> pd.Series:
        ts = pd.to_datetime(df["timestamp"], errors="coerce")
        if ts.dt.tz is None:
            ts = ts.dt.tz_localize(tz, ambiguous="NaT", nonexistent="NaT")
        else:
            ts = ts.dt.tz_convert(tz)

        min_ext = context.get("external_min_ts")
        max_ext = context.get("external_max_ts")
        ok = ts.notna()
        if min_ext is not None:
            ok = ok & (ts >= min_ext)
        if max_ext is not None:
            ok = ok & (ts <= max_ext)
        return ok

    def _freshness_check(df: pd.DataFrame, _: PipelineConfig, __: dict) -> pd.Series:
        ts = pd.to_datetime(df["timestamp"], errors="coerce")
        if ts.dt.tz is None:
            ts = ts.dt.tz_localize(tz, ambiguous="NaT", nonexistent="NaT")
        else:
            ts = ts.dt.tz_convert(tz)

        exp_start = pd.Timestamp(fresh.expected_start).tz_localize(tz)
        exp_end = pd.Timestamp(fresh.expected_end).tz_localize(tz)
        return ts.between(exp_start, exp_end)

    return [
        DQRule(
            rule_id="TEL_COMP_001",
            category="completeness",
            source="telecom",
            description="Отсутствуют обязательные поля ключа или метрик (timestamp, tower_id, KPI)",
            check_fn=lambda df, c, ctx: _not_null_series(
                df,
                ["timestamp", "tower_id", "users_connected", "download_speed", "upload_speed", "latency", "weather", "congestion"],
            ),
        ),
        DQRule(
            rule_id="TEL_VALID_001",
            category="validity",
            source="telecom",
            description="Некорректный формат временной метки timestamp",
            check_fn=_valid_timestamp,
        ),
        DQRule(
            rule_id="TEL_UNIQ_001",
            category="uniqueness",
            source="telecom",
            description="Дубликат записи по первичному ключу (timestamp, tower_id)",
            check_fn=lambda df, c, ctx: _unique_key_series(df, ["timestamp", "tower_id"]),
        ),
        DQRule(
            rule_id="TEL_VALID_002",
            category="validity",
            source="telecom",
            description="KPI/категория погоды вне допустимых границ или нарушен инвариант congestion->latency",
            check_fn=_valid_ranges_and_invariants,
        ),
        DQRule(
            rule_id="TEL_REF_001",
            category="referential",
            source="telecom",
            description="Неизвестный идентификатор базовой станции tower_id (нарушение справочника)",
            check_fn=_ref_tower_id,
        ),
        DQRule(
            rule_id="TEL_REF_002",
            category="referential",
            source="telecom",
            description="Временная метка телеметрии выходит за границы окна внешних источников",
            check_fn=_ref_time_window,
        ),
        DQRule(
            rule_id="TEL_FRESH_001",
            category="freshness",
            source="telecom",
            description="Временная метка вне ожидаемого временного окна батча (freshness)",
            check_fn=_freshness_check,
        ),
    ]


def build_external_rules(source: str, cfg: PipelineConfig) -> list[DQRule]:
    dq_all = cfg.data_quality

    if source == "weather":
        wb = dq_all.weather.bounds
        return [
            DQRule(
                rule_id="WTH_COMP_001",
                category="completeness",
                source="weather",
                description="Пропуски в ключевом времени или базовых метеопараметрах",
                check_fn=lambda df, c, ctx: _not_null_series(
                    df, ["timestamp", "temperature_2m", "relative_humidity_2m", "precipitation", "wind_speed_10m"]
                ),
            ),
            DQRule(
                rule_id="WTH_UNIQ_001",
                category="uniqueness",
                source="weather",
                description="Дубликат почасовой метеосводки по timestamp",
                check_fn=lambda df, c, ctx: _unique_key_series(df, ["timestamp"]),
            ),
            DQRule(
                rule_id="WTH_VALID_001",
                category="validity",
                source="weather",
                description="Метеопараметры вне физических пределов (температура, влажность, облачность)",
                check_fn=lambda df, c, ctx: (
                    pd.to_numeric(df["temperature_2m"], errors="coerce").between(wb.temperature_2m.min, wb.temperature_2m.max)
                    & pd.to_numeric(df["relative_humidity_2m"], errors="coerce").between(wb.relative_humidity_2m.min, wb.relative_humidity_2m.max)
                    & (
                        pd.to_numeric(df["cloud_cover"], errors="coerce").between(wb.cloud_cover.min, wb.cloud_cover.max)
                        if "cloud_cover" in df.columns
                        else True
                    )
                ),
            ),
        ]

    if source == "news":
        return [
            DQRule(
                rule_id="NEWS_COMP_001",
                category="completeness",
                source="news",
                description="Пропуски в ключевых полях новости (timestamp, url, seen_utc)",
                check_fn=lambda df, c, ctx: _not_null_series(df, ["timestamp", "url", "seen_utc"]),
            ),
            DQRule(
                rule_id="NEWS_UNIQ_001",
                category="uniqueness",
                source="news",
                description="Дубликат новости по паре (url, seen_utc)",
                check_fn=lambda df, c, ctx: _unique_key_series(df, ["url", "seen_utc"]),
            ),
        ]

    if source == "news_events":
        eb = dq_all.news_events.bounds
        valid_quads = dq_all.news_events.quad_classes
        return [
            DQRule(
                rule_id="EVT_COMP_001",
                category="completeness",
                source="news_events",
                description="Пропуски в ключевых полях события GDELT (event_id, timestamp, event_code)",
                check_fn=lambda df, c, ctx: _not_null_series(df, ["event_id", "timestamp", "event_code"]),
            ),
            DQRule(
                rule_id="EVT_UNIQ_001",
                category="uniqueness",
                source="news_events",
                description="Дубликат события GDELT по event_id",
                check_fn=lambda df, c, ctx: _unique_key_series(df, ["event_id"]),
            ),
            DQRule(
                rule_id="EVT_VALID_001",
                category="validity",
                source="news_events",
                description="Поля quad_class, goldstein или avg_tone вне допустимых границ",
                check_fn=lambda df, c, ctx: (
                    pd.to_numeric(df["quad_class"], errors="coerce").isin(valid_quads)
                    & pd.to_numeric(df["goldstein"], errors="coerce").between(eb.goldstein_scale.min, eb.goldstein_scale.max)
                    & pd.to_numeric(df["avg_tone"], errors="coerce").between(eb.avg_tone.min, eb.avg_tone.max)
                ),
            ),
        ]

    if source == "moex":
        return [
            DQRule(
                rule_id="MOEX_COMP_001",
                category="completeness",
                source="moex",
                description="Пропуски в ключевых полях свечи MOEX (timestamp, open, high, low, close)",
                check_fn=lambda df, c, ctx: _not_null_series(df, ["timestamp", "open", "high", "low", "close"]),
            ),
            DQRule(
                rule_id="MOEX_UNIQ_001",
                category="uniqueness",
                source="moex",
                description="Дубликат часовой свечи MOEX по timestamp",
                check_fn=lambda df, c, ctx: _unique_key_series(df, ["timestamp"]),
            ),
            DQRule(
                rule_id="MOEX_VALID_001",
                category="validity",
                source="moex",
                description="Неположительные цены или нарушение логики свечи (high < low)",
                check_fn=lambda df, c, ctx: (
                    (pd.to_numeric(df["close"], errors="coerce") > 0)
                    & (pd.to_numeric(df["high"], errors="coerce") >= pd.to_numeric(df["low"], errors="coerce"))
                ),
            ),
        ]

    raise ValueError(f"Неизвестный источник для правил DQ: {source}")