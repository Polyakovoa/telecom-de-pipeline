#!.venv/bin/python3
"""Витрина mart_cell_kpi_hourly: почасовые KPI вышек с дельтами,
новостным контекстом GDELT и скользящими корреляциями.

Источник: data/silver/enriched_telecom.parquet
Выход:    data/gold/mart_cell_kpi_hourly.parquet
Гранулярность: 1 строка = (tower_id, hour_ts)
"""
import os
import sys

import pandas as pd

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
    def corr(group: pd.DataFrame, col: str) -> pd.Series:
        return group[col].rolling(ROLL_WINDOW, min_periods=ROLL_MIN_PERIODS).corr(group["latency"])

    for name, col in [
        ("corr_users_latency_roll24h", "users_connected"),
        ("corr_news_latency_roll24h", "events_count"),
    ]:
        s = df.groupby("tower_id", group_keys=False).apply(lambda x: corr(x, col), include_groups=False)
        df[name] = s.astype("float32")
    return df


def build_mart(df: pd.DataFrame) -> pd.DataFrame:
    df = add_deltas(df)
    df = add_news_features(df)
    df = add_rolling_correlations(df)
    return df.sort_values(["tower_id", "hour_ts"]).reset_index(drop=True)


if __name__ == "__main__":
    src_path = sys.argv[1] if len(sys.argv) > 1 else "data/silver/enriched_telecom.parquet"
    out_path = sys.argv[2] if len(sys.argv) > 2 else "data/gold/mart_cell_kpi_hourly.parquet"

    df = pd.read_parquet(src_path)
    mart = build_mart(df)
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    mart.to_parquet(out_path, index=False)
    print(f"mart_cell_kpi_hourly: {mart.shape[0]} rows, {mart.shape[1]} cols -> {out_path}")
