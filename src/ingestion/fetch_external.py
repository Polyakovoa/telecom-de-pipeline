import argparse
import io
import json
import zipfile
import urllib3
import truststore
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
from pathlib import Path
from urllib.parse import urlparse

import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from src.utils.config import PipelineConfig, load_config
from src.utils.logger import get_logger

truststore.inject_into_ssl()
logger = get_logger(__name__)

# Координаты центра Москвы
MOSCOW_LAT = 55.7558
MOSCOW_LON = 37.6173

# Индексы нужных колонок в сыром файле GDELT 2.0 Events (61 колонка без заголовка)
GDELT_EVENT_COLS = {
    0: "event_id",
    1: "day",
    5: "actor1",
    15: "actor2",
    26: "event_code",
    28: "event_root_code",
    29: "quad_class",
    30: "goldstein",
    31: "num_mentions",
    32: "num_sources",
    33: "num_articles",
    34: "avg_tone",
    52: "action_geo",
    53: "action_country",
    54: "action_adm1",
    59: "date_added",
    60: "source_url",
}


def _create_http_session() -> requests.Session:
    """Создает HTTP-сессию с автоматическими повторами (retries) при сетевых сбоях."""
    session = requests.Session()
    retries = Retry(
        total=3,
        backoff_factor=1.0,
        status_forcelist=[429, 500, 502, 503, 504],
    )
    adapter = HTTPAdapter(max_retries=retries)
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    return session


def _map_wmo_weather_category(code: int) -> str:
    """Преобразует WMO weather_code в укрупненную категорию погоды."""
    if code in {71, 73, 75, 77, 85, 86}:
        return "Snow"
    if code in {51, 53, 55, 56, 57, 61, 63, 65, 66, 67, 80, 81, 82, 95, 96, 99}:
        return "Rain"
    return "Clear"


def fetch_weather(
    session: requests.Session,
    start_date: str,
    end_date: str,
    output_path: Path,
) -> pd.DataFrame:
    """Скачивает почасовые метеоданные Москвы из Open-Meteo Historical Weather API."""
    url = "https://archive-api.open-meteo.com/v1/archive"
    hourly_vars = [
        "temperature_2m",
        "relative_humidity_2m",
        "apparent_temperature",
        "precipitation",
        "rain",
        "snowfall",
        "snow_depth",
        "weather_code",
        "pressure_msl",
        "cloud_cover",
        "wind_speed_10m",
        "wind_gusts_10m",
        "wind_direction_10m",
    ]
    params = {
        "latitude": MOSCOW_LAT,
        "longitude": MOSCOW_LON,
        "start_date": start_date,
        "end_date": end_date,
        "timezone": "Europe/Moscow",
        "wind_speed_unit": "kmh",
        "hourly": ",".join(hourly_vars),
    }

    logger.info(f"Запрос погоды Open-Meteo за {start_date} .. {end_date}...")
    resp = session.get(url, params=params, timeout=30)
    resp.raise_for_status()
    payload = resp.json()

    df = pd.DataFrame(payload["hourly"])
    df = df.rename(columns={"time": "timestamp"})
    df["timestamp"] = pd.to_datetime(df["timestamp"]).dt.strftime("%Y-%m-%d %H:%M:%S")
    df["weather_category"] = df["weather_code"].apply(_map_wmo_weather_category)

    output_path.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(output_path, index=False)
    logger.info(f"Сохранено weather.csv: {len(df):,} строк -> {output_path}")
    return df


def fetch_moex(
    session: requests.Session,
    start_date: str,
    end_date: str,
    output_path: Path,
) -> pd.DataFrame:
    """Скачивает часовые свечи индекса IMOEX из MOEX ISS API (с пагинацией)."""
    url = "https://iss.moex.com/iss/engines/stock/markets/index/securities/IMOEX2/candles.json"
    all_rows = []
    columns = []
    start_offset = 0

    logger.info(f"Запрос свечей MOEX (IMOEX, interval=60) за {start_date} .. {end_date}...")
    while True:
        params = {
            "from": start_date,
            "till": end_date,
            "interval": 60,
            "start": start_offset,
            "iss.meta": "off",
        }
        try:
            resp = session.get(url, params=params, timeout=30)
        except requests.exceptions.SSLError:
            logger.warning(
                "Сертификат Минцифры РФ для iss.moex.com не найден в системе. "
                "Повторяем запрос с verify=False."
            )
            urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
            resp = session.get(url, params=params, timeout=30, verify=False)
        resp.raise_for_status()
        candles = resp.json()["candles"]
        columns = candles["columns"]
        rows = candles["data"]
        if not rows:
            break
        all_rows.extend(rows)
        start_offset += len(rows)

    df = pd.DataFrame(all_rows, columns=columns)
    df = df.rename(columns={"begin": "timestamp"})
    df = df[["timestamp", "open", "high", "low", "close", "value", "volume"]]

    output_path.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(output_path, index=False)
    logger.info(f"Сохранено moex.csv: {len(df):,} строк -> {output_path}")
    return df


def _download_and_filter_gdelt_file(
    session: requests.Session,
    file_url: str,
) -> pd.DataFrame | None:
    """Скачивает один 15-минутный zip-архив GDELT Events и оставляет события по Москве (RS48)."""
    try:
        resp = session.get(file_url, timeout=30)
        resp.raise_for_status()
        with zipfile.ZipFile(io.BytesIO(resp.content)) as zf:
            csv_name = zf.namelist()[0]
            with zf.open(csv_name) as f:
                df = pd.read_csv(
                    f,
                    sep="\t",
                    header=None,
                    usecols=list(GDELT_EVENT_COLS.keys()),
                    dtype=str,
                    on_bad_lines="skip",
                )
        df = df.rename(columns=GDELT_EVENT_COLS)
        df = df[(df["action_country"] == "RS") & (df["action_adm1"] == "RS48")]
        return df if not df.empty else None
    except Exception as exc:
        logger.warning(f"Пропуск архива {file_url}: {exc}")
        return None


def fetch_gdelt_news_and_events(
    session: requests.Session,
    start_date: str,
    end_date: str,
    events_output_path: Path,
    news_output_path: Path,
    max_workers: int = 8,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Скачивает GDELT 2.0 Events по Москве за период и формирует news_events.csv и news.csv."""
    master_url = "http://data.gdeltproject.org/gdeltv2/masterfilelist.txt"
    logger.info("Загрузка реестра файлов GDELT 2.0 (masterfilelist.txt)...")
    resp = session.get(master_url, timeout=60)
    resp.raise_for_status()

    start_dt = datetime.strptime(start_date, "%Y-%m-%d")
    end_dt = datetime.strptime(end_date, "%Y-%m-%d") + timedelta(days=1)

    target_urls = []
    for line in resp.text.splitlines():
        parts = line.split()
        if len(parts) < 3 or not parts[2].endswith(".export.CSV.zip"):
            continue
        file_url = parts[2]
        ts_str = Path(file_url).name.split(".")[0]
        try:
            file_dt = datetime.strptime(ts_str, "%Y%m%d%H%M%S")
            if start_dt <= file_dt < end_dt:
                target_urls.append(file_url)
        except ValueError:
            continue

    logger.info(f"Найдено 15-минутных архивов GDELT за период: {len(target_urls)}. Скачивание...")
    chunks = []
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futures = {pool.submit(_download_and_filter_gdelt_file, session, u): u for u in target_urls}
        for idx, future in enumerate(as_completed(futures), 1):
            res = future.result()
            if res is not None:
                chunks.append(res)
            if idx % 250 == 0 or idx == len(target_urls):
                logger.info(f"Обработано архивов GDELT: {idx}/{len(target_urls)}")

    events_df = pd.concat(chunks, ignore_index=True) if chunks else pd.DataFrame(columns=list(GDELT_EVENT_COLS.values()))
    events_df["seen_dt"] = pd.to_datetime(events_df["date_added"], format="%Y%m%d%H%M%S", utc=True)
    events_df["seen_utc"] = events_df["seen_dt"].dt.strftime("%Y-%m-%d %H:%M:%S")
    events_df["timestamp"] = events_df["seen_dt"].dt.tz_convert("Europe/Moscow").dt.strftime("%Y-%m-%d %H:%M:%S")
    events_df["domain"] = events_df["source_url"].fillna("").apply(lambda u: urlparse(u).netloc.removeprefix("www."))

    for num_col in ["quad_class", "goldstein", "num_mentions", "num_sources", "num_articles", "avg_tone"]:
        events_df[num_col] = pd.to_numeric(events_df[num_col], errors="coerce")

    final_event_cols = [
        "event_id", "actor1", "actor2", "event_code", "event_root_code",
        "quad_class", "goldstein", "num_mentions", "num_sources", "num_articles",
        "avg_tone", "action_geo", "action_country", "action_adm1",
        "date_added", "source_url", "seen_utc", "timestamp", "domain",
    ]
    events_df = events_df[final_event_cols].drop_duplicates(subset=["event_id"]).sort_values("event_id")

    events_output_path.parent.mkdir(parents=True, exist_ok=True)
    events_df.to_csv(events_output_path, index=False)
    logger.info(f"Сохранено news_events.csv: {len(events_df):,} строк -> {events_output_path}")

    # Агрегация уникальных новостных URL из событий GDELT
    news_df = (
        events_df.groupby(["source_url", "timestamp", "seen_utc", "domain"], as_index=False)
        .agg(events=("event_id", "count"), avg_tone=("avg_tone", "mean"))
        .rename(columns={"source_url": "url"})
        .sort_values(["timestamp", "url"])
    )
    news_df.to_csv(news_output_path, index=False)
    logger.info(f"Сохранено news.csv: {len(news_df):,} строк -> {news_output_path}")

    # Обновляем fetch_summary.json для контроля полноты
    summary_path = news_output_path.parent / "fetch_summary.json"
    summary = {
        "news": {
            "rows": int(len(news_df)),
            "first": str(news_df["timestamp"].min()) if not news_df.empty else None,
            "last": str(news_df["timestamp"].max()) if not news_df.empty else None,
        }
    }
    summary_path.write_text(json.dumps(summary, indent=1, ensure_ascii=False), encoding="utf-8")

    return events_df, news_df


def run_ingestion(
    cfg: PipelineConfig,
    start_date: str = "2025-01-01",
    end_date: str = "2025-01-31",
    sources: list[str] | None = None,
) -> None:
    """Оркестрирует загрузку выбранных внешних источников в слой Bronze."""
    selected = set(sources or ["all"])
    session = _create_http_session()

    if "all" in selected or "weather" in selected:
        fetch_weather(session, start_date, end_date, cfg.paths.raw.weather)

    if "all" in selected or "moex" in selected:
        fetch_moex(session, start_date, end_date, cfg.paths.raw.moex)

    if "all" in selected or "gdelt" in selected:
        fetch_gdelt_news_and_events(
            session,
            start_date,
            end_date,
            cfg.paths.raw.news_events,
            cfg.paths.raw.news,
        )


if __name__ == "__main__":
    config = load_config()

    parser = argparse.ArgumentParser(description="Загрузка внешних источников в слой Bronze")
    parser.add_argument("--start-date", default=config.ingestion.start_date, help="Дата начала (YYYY-MM-DD)")
    parser.add_argument("--end-date", default=config.ingestion.end_date, help="Дата окончания (YYYY-MM-DD)")
    parser.add_argument(
        "--sources",
        nargs="+",
        default=["weather", "moex"],
        choices=["all", "weather", "moex", "gdelt"],
        help="Какие источники загрузить (по умолчанию быстрые: weather moex)",
    )
    args = parser.parse_args()

    run_ingestion(config, start_date=args.start_date, end_date=args.end_date, sources=args.sources)