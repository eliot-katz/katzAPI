from functools import lru_cache
from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class IngestionSettings(BaseSettings):
    gdelt_base_url: str = "https://data.gdeltproject.org/gdeltv2"

    connect_timeout: float = Field(default=10.0, gt=0)
    read_timeout: float = Field(default=60.0, gt=0)

    chunk_size: int = Field(
        default=1024 * 1024,
        gt=0,
    )

    max_archive_size: int = Field(
        default=100 * 1024**2,
        gt=0,
    )

    max_uncompressed_size: int = Field(
        default=500 * 1024**2,
        gt=0,
    )

    download_directory: Path = Path("data/downloads/gdelt")

    model_config = SettingsConfigDict(
        env_file=".env",
        env_prefix="INGESTION_",
        extra="ignore",
    )


@lru_cache
def get_ingestion_settings() -> IngestionSettings:
    return IngestionSettings()
