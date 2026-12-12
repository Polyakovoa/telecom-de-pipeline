#!.venv/bin/python3
"""Витрина mart_tower_aggregates: сводные агрегаты по базовым станциям.

Источник: data/gold/mart_cell_kpi_hourly.parquet
Выход:    data/gold/mart_tower_aggregates.parquet
Гранулярность: 1 строка = tower_id (за весь период источника)
"""
import os
import sys

import pandas as pd

LOAD_METRICS = ["users_connected", "latency", "download_speed", "upload_speed"]

# скалярные корреляции KPI вышки с внешними факторами за весь период
CORR_PAIRS = {
    "corr_users_latency": ("users_connected", "latency"),
    "corr_users_precipitation": ("users_connected", "precipitation"),
    "corr_latency_temperature": ("latency", "temperature_2m"),
    "corr_latency_wind_speed": ("latency", "wind_speed_10m"),
    "corr_users_news_events": ("users_connected", "events_count"),
    "corr_latency_news_tone": ("latency", "avg_tone_news"),
    "corr_users_moex_close": ("users_connected", "moex_close"),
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

    corrs = g.apply(
        lambda x: pd.Series(
            {name: x[a].corr(x[b]) for name, (a, b) in CORR_PAIRS.items()}
        ),
        include_groups=False,
    ).reset_index()

    mart = agg.merge(corrs, on="tower_id").sort_values("tower_id").reset_index(drop=True)

    float_cols = mart.select_dtypes("float").columns.difference(
        ["users_min", "users_max", "latency_max", "download_min", "upload_min"]
    )
    mart[float_cols] = mart[float_cols].round(4)
    return mart


if __name__ == "__main__":
    src_path = sys.argv[1] if len(sys.argv) > 1 else "data/gold/mart_cell_kpi_hourly.parquet"
    out_path = sys.argv[2] if len(sys.argv) > 2 else "data/gold/mart_tower_aggregates.parquet"

    df = pd.read_parquet(src_path)
    mart = build_mart(df)
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    mart.to_parquet(out_path, index=False)
    print(f"mart_tower_aggregates: {mart.shape[0]} rows, {mart.shape[1]} cols -> {out_path}")
