"""Витрина mart_tower_aggregates: сводные агрегаты по базовым станциям.

Источник: data/gold/mart_cell_kpi_hourly.parquet
Выход:    data/gold/mart_tower_aggregates.parquet + PostgreSQL gold.mart_tower_aggregates
Гранулярность: 1 строка = tower_id (за весь период источника)
"""

import pandas as pd

from src.utils.config import PipelineConfig, load_config
from src.utils.db import get_db_engine, write_df_to_postgres_idempotent
from src.utils.io import read_parquet, write_parquet_idempotent
from src.utils.logger import get_logger

logger = get_logger(__name__)

LOAD_METRICS = ["users_connected", "latency", "download_speed", "upload_speed"]

# скалярные корреляции KPI вышки с внешними факторами за весь период
CORR_PAIRS = {
    "corr_users_latency": ("users_connected", "latency"),
    "corr_users_precipitation": ("users_connected", "precipitation"),
    "corr_latency_temperature": ("latency", "temperature_2m"),
    "corr_latency_wind_speed": ("latency", "wind_speed_10m"),
    "corr_users_news_events": ("users_connected", "events_count"),
    "corr_latency_news_tone": ("latency", "avg_tone_news"),
}


def build_mart(df: pd.DataFrame) -> pd.DataFrame:
    g = df.groupby("tower_id")

    agg = g.agg(
        hours_total=("hour_ts", "count"),
        hours_congestion=("congestion", "sum"),
        hours_degradation=("degradation_flag", "sum"),
        users_mean=("users_connected", "mean"),
        users_min=("users_connected", "min"),
        users_max=("users_connected", "max"),
        users_p95=("users_connected", lambda s: s.quantile(0.95)),
        latency_mean=("latency", "mean"),
        latency_max=("latency", "max"),
        download_mean=("download_speed", "mean"),
        download_min=("download_speed", "min"),
        upload_mean=("upload_speed", "mean"),
        upload_min=("upload_speed", "min"),
        bad_weather_hours=("is_bad_weather", "sum"),
    ).reset_index()

    agg["congestion_share"] = agg["hours_congestion"] / agg["hours_total"]
    agg["degradation_share"] = agg["hours_degradation"] / agg["hours_total"]
    # прокси доступности: доля часов без деградации
    agg["availability_share"] = 1.0 - agg["degradation_share"]

    def _tower_corrs(group: pd.DataFrame) -> pd.Series:
        res = {name: group[a].corr(group[b]) for name, (a, b) in CORR_PAIRS.items()}
        # Корреляцию с MOEX считаем строго по реальным торговым часам
        trading = group[group["is_moex_trading_hour"] == 1]
        res["corr_users_moex_close"] = (
            trading["users_connected"].corr(trading["moex_close"]) if len(trading) > 1 else float("nan")
        )
        return pd.Series(res)

    corr_rows = []
    for tower_id, group in g:
        row = {"tower_id": tower_id}
        for name, (a, b) in CORR_PAIRS.items():
            row[name] = group[a].corr(group[b])
        trading = group[group["is_moex_trading_hour"] == 1]
        row["corr_users_moex_close"] = (
            trading["users_connected"].corr(trading["moex_close"]) if len(trading) > 1 else float("nan")
        )
        corr_rows.append(row)

    corrs = pd.DataFrame(corr_rows)

    mart = agg.merge(corrs, on="tower_id").sort_values("tower_id").reset_index(drop=True)

    float_cols = mart.select_dtypes("float").columns.difference(
        ["users_min", "users_max", "latency_max", "download_min", "upload_min"]
    )
    mart[float_cols] = mart[float_cols].round(4)
    return mart


def run_mart_tower_aggregates(
    cfg: PipelineConfig | None = None,
    kpi_hourly_df: pd.DataFrame | None = None,
    load_to_db: bool = True,
) -> pd.DataFrame:
    """Строит витрину mart_tower_aggregates, сохраняет в Parquet и загружает в PostgreSQL."""
    cfg = cfg or load_config()
    df = kpi_hourly_df if kpi_hourly_df is not None else read_parquet(cfg.paths.gold.cell_kpi_hourly)

    mart = build_mart(df)
    out_path = cfg.paths.gold.tower_aggregates
    write_parquet_idempotent(mart, out_path, sort_by=["tower_id"])

    if load_to_db:
        engine = get_db_engine(cfg.database.connection)
        write_df_to_postgres_idempotent(
            df=mart,
            table_name="mart_tower_aggregates",
            schema=cfg.database.schemas.gold,
            engine=engine,
            if_exists="replace",
        )

    logger.info(f"mart_tower_aggregates: {mart.shape[0]:,} rows, {mart.shape[1]} cols -> {out_path}")
    return mart


if __name__ == "__main__":
    run_mart_tower_aggregates()