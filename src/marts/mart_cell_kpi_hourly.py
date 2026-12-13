"""Витрина mart_cell_kpi_hourly: почасовые KPI вышек с дельтами,
новостным контекстом GDELT и скользящими корреляциями.

Источник: data/silver/enriched_telecom.parquet
Выход:    data/gold/mart_cell_kpi_hourly.parquet + PostgreSQL gold.mart_cell_kpi_hourly
Гранулярность: 1 строка = (tower_id, hour_ts)
"""

import pandas as pd

from src.utils.config import PipelineConfig, load_config
from src.utils.db import get_db_engine, write_df_to_postgres_idempotent
from src.utils.io import read_parquet, write_parquet_idempotent
from src.utils.logger import get_logger

logger = get_logger(__name__)

METRICS_1H = ["users_connected", "latency", "download_speed", "upload_speed"]
METRICS_24H = ["users_connected", "latency"]
NEWS_COLS = ["news_count", "events_count", "mentions_sum", "avg_tone_news", "goldstein_mean"]
DEGRADATION_LATENCY_DELTA_MS = 50.0
ROLL_WINDOW = 24
ROLL_MIN_PERIODS = 12


def add_deltas(df: pd.DataFrame) -> pd.DataFrame:
    df = df.sort_values(["tower_id", "hour_ts"]).reset_index(drop=True)
    g = df.groupby("tower_id")

    for m in METRICS_1H:
        df[f"{m}_delta_1h"] = g[m].diff(1).astype("float32")
    for m in METRICS_24H:
        df[f"{m}_delta_24h"] = g[m].diff(24).astype("float32")
        ma = g[m].transform(lambda s: s.rolling(ROLL_WINDOW, min_periods=ROLL_MIN_PERIODS).mean())
        df[f"{m}_vs_ma24h"] = (df[m] - ma).astype("float32")

    df["degradation_flag"] = (
        (df["congestion"] == 1) | (df["latency_vs_ma24h"] > DEGRADATION_LATENCY_DELTA_MS)
    ).astype("int8")
    return df


def add_news_features(df: pd.DataFrame) -> pd.DataFrame:
    df[NEWS_COLS] = df[NEWS_COLS].fillna(0)
    # новости общегородские: дельта тональности считается по часовой сетке, не по вышке
    hourly = df.drop_duplicates("hour_ts").set_index("hour_ts").sort_index()
    tone_delta = hourly["avg_tone_news"].diff(1).rename("tone_delta_1h").astype("float32")
    return df.merge(tone_delta, on="hour_ts", how="left")


def add_rolling_correlations(df: pd.DataFrame) -> pd.DataFrame:
    df = df.sort_values(["tower_id", "hour_ts"]).reset_index(drop=True)
    for name, col in [
        ("corr_users_latency_roll24h", "users_connected"),
        ("corr_news_latency_roll24h", "events_count"),
    ]:
        res = pd.Series(index=df.index, dtype="float32")
        for _, grp in df.groupby("tower_id"):
            res.loc[grp.index] = (
                grp[col]
                .rolling(ROLL_WINDOW, min_periods=ROLL_MIN_PERIODS)
                .corr(grp["latency"])
                .astype("float32")
            )
        df[name] = res
    return df


def build_mart(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df = add_deltas(df)
    df = add_news_features(df)
    df = add_rolling_correlations(df)
    return df.sort_values(["tower_id", "hour_ts"]).reset_index(drop=True)


def run_mart_cell_kpi_hourly(
    cfg: PipelineConfig | None = None,
    enriched_df: pd.DataFrame | None = None,
    load_to_db: bool = True,
) -> pd.DataFrame:
    """Строит витрину mart_cell_kpi_hourly, сохраняет в Parquet и загружает в PostgreSQL."""
    cfg = cfg or load_config()
    df = enriched_df if enriched_df is not None else read_parquet(cfg.paths.silver.enriched_telecom)

    mart = build_mart(df)
    out_path = cfg.paths.gold.cell_kpi_hourly
    write_parquet_idempotent(mart, out_path, sort_by=["tower_id", "hour_ts"])

    if load_to_db:
        engine = get_db_engine(cfg.database.connection)
        write_df_to_postgres_idempotent(
            df=mart,
            table_name="mart_cell_kpi_hourly",
            schema=cfg.database.schemas.gold,
            engine=engine,
            if_exists="replace",
        )

    logger.info(f"mart_cell_kpi_hourly: {mart.shape[0]:,} rows, {mart.shape[1]} cols -> {out_path}")
    return mart


if __name__ == "__main__":
    run_mart_cell_kpi_hourly()