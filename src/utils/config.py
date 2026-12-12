import os
from pathlib import Path
import yaml
from pydantic import BaseModel, Field
from pydantic_settings import BaseSettings, SettingsConfigDict



class ProjectConfig(BaseModel):
    name: str
    timezone: str = "Europe/Moscow"
    granularity: str = "1h"


class RawPathsConfig(BaseModel):
    telecom: Path
    weather: Path
    news: Path
    news_events: Path
    moex: Path

    @property
    def external_dir(self) -> Path:
        return self.weather.parent


class QuarantinePathsConfig(BaseModel):
    dir: Path
    telecom: Path
    weather: Path
    news: Path
    news_events: Path
    moex: Path


class SilverPathsConfig(BaseModel):
    dir: Path
    telecom: Path
    weather: Path
    news_hourly: Path
    news_events_hourly: Path
    moex_hourly: Path
    enriched_telecom: Path


class GoldPathsConfig(BaseModel):
    dir: Path
    cell_kpi_hourly: Path
    tower_aggregates: Path
    dq_incidents: Path


class PathsConfig(BaseModel):
    raw: RawPathsConfig
    quarantine: QuarantinePathsConfig
    silver: SilverPathsConfig
    gold: GoldPathsConfig


class SchemasConfig(BaseModel):
    bronze: str = "bronze"
    silver: str = "silver"
    gold: str = "gold"
    quarantine: str = "quarantine"


class DatabaseSettings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    host: str = Field(default="localhost", validation_alias="POSTGRES_HOST")
    port: int = Field(default=5432, validation_alias="POSTGRES_PORT")
    db: str = Field(default="telecom_dw", validation_alias="POSTGRES_DB")
    user: str = Field(default="telecom_user", validation_alias="POSTGRES_USER")
    password: str = Field(default="telecom_pass", validation_alias="POSTGRES_PASSWORD")

    @property
    def url(self) -> str:
        return f"postgresql+psycopg://{self.user}:{self.password}@{self.host}:{self.port}/{self.db}"


class DatabaseConfig(BaseModel):
    schemas: SchemasConfig
    connection: DatabaseSettings = Field(default_factory=DatabaseSettings)


class NumericBounds(BaseModel):
    min: float
    max: float


class TelecomBoundsConfig(BaseModel):
    users_connected: NumericBounds
    download_speed: NumericBounds
    upload_speed: NumericBounds
    latency: NumericBounds


class TelecomInvariantsConfig(BaseModel):
    congestion_min_latency: float = 145.0


class TelecomDQConfig(BaseModel):
    valid_towers: list[int]
    valid_weather: list[str]
    bounds: TelecomBoundsConfig
    invariants: TelecomInvariantsConfig


class WeatherBoundsConfig(BaseModel):
    temperature_2m: NumericBounds
    relative_humidity_2m: NumericBounds
    cloud_cover: NumericBounds


class WeatherDQConfig(BaseModel):
    valid_categories: list[str]
    bounds: WeatherBoundsConfig


class NewsEventsBoundsConfig(BaseModel):
    goldstein_scale: NumericBounds
    avg_tone: NumericBounds


class NewsEventsDQConfig(BaseModel):
    quad_classes: list[int]
    bounds: NewsEventsBoundsConfig


class FreshnessDQConfig(BaseModel):
    expected_start: str
    expected_end: str
    max_missing_hours_telecom: int = 0


class DataQualityConfig(BaseModel):
    telecom: TelecomDQConfig
    weather: WeatherDQConfig
    news_events: NewsEventsDQConfig
    freshness: FreshnessDQConfig


class IngestionConfig(BaseModel):
    start_date: str
    end_date: str
    moscow_lat: float
    moscow_lon: float


class PipelineConfig(BaseModel):
    project: ProjectConfig
    paths: PathsConfig
    database: DatabaseConfig
    data_quality: DataQualityConfig
    ingestion: IngestionConfig


def load_config(config_path: str | Path = "config/pipeline_config.yaml") -> PipelineConfig:
    path = Path(config_path)
    if not path.exists():
        raise FileNotFoundError(f"Файл конфигурации не найден: {path}")

    with path.open("r", encoding="utf-8") as f:
        raw_data = yaml.safe_load(f)

    return PipelineConfig(**raw_data)