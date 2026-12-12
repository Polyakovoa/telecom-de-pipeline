from pathlib import Path
from typing import Dict, List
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


class DatabaseSchemasConfig(BaseModel):
    silver: str = "silver"
    gold: str = "gold"


class DatabaseSettings(BaseSettings):
    """Параметры подключения к БД, загружаемые из .env или переменных окружения."""
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    host: str = Field(default="localhost", alias="POSTGRES_HOST")
    port: int = Field(default=5432, alias="POSTGRES_PORT")
    dbname: str = Field(default="telecom_dwh", alias="POSTGRES_DB")
    user: str = Field(alias="POSTGRES_USER")
    password: str = Field(alias="POSTGRES_PASSWORD")

    @property
    def url(self) -> str:
        """Формирует строку подключения SQLAlchemy для драйвера psycopg (v3)."""
        return f"postgresql+psycopg://{self.user}:{self.password}@{self.host}:{self.port}/{self.dbname}"


class DatabaseConfig(BaseModel):
    schemas: DatabaseSchemasConfig
    connection: DatabaseSettings = Field(default_factory=DatabaseSettings)


class NumericBounds(BaseModel):
    min: float
    max: float


class TelecomInvariants(BaseModel):
    congestion_min_latency: float = Field(default=145.0, ge=0)


class TelecomDQConfig(BaseModel):
    valid_towers: List[int]
    valid_weather: List[str]
    bounds: Dict[str, NumericBounds]
    invariants: TelecomInvariants


class WeatherDQConfig(BaseModel):
    valid_categories: List[str]
    bounds: Dict[str, NumericBounds]


class NewsEventsDQConfig(BaseModel):
    quad_classes: List[int]
    bounds: Dict[str, NumericBounds]


class FreshnessConfig(BaseModel):
    expected_start: str
    expected_end: str
    max_missing_hours_telecom: int = 0


class DataQualityConfig(BaseModel):
    telecom: TelecomDQConfig
    weather: WeatherDQConfig
    news_events: NewsEventsDQConfig
    freshness: FreshnessConfig

class IngestionConfig(BaseModel):
    start_date: str = "2025-01-01"
    end_date: str = "2025-01-31"
    moscow_lat: float = 55.7558
    moscow_lon: float = 37.6173

class PipelineConfig(BaseModel):
    project: ProjectConfig
    paths: PathsConfig
    database: DatabaseConfig
    data_quality: DataQualityConfig
    ingestion: IngestionConfig = Field(default_factory=IngestionConfig)


def load_config(config_path: str | Path = "config/pipeline_config.yaml") -> PipelineConfig:
    """Загружает YAML-конфигурацию пайплайна и подтягивает секреты БД из .env."""
    path = Path(config_path)
    if not path.exists():
        raise FileNotFoundError(f"Файл конфигурации не найден: {path.resolve()}")

    with path.open("r", encoding="utf-8") as f:
        raw_data = yaml.safe_load(f)

    return PipelineConfig(**raw_data)