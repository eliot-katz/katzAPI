from functools import lru_cache
from pathlib import Path
from typing import Literal

from pydantic import Field, SecretStr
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

    storage_backend: Literal["local", "aws"] = "local"

    s3_endpoint_url: str = "http://localhost:9000"
    s3_region: str = "eu-west-3"

    s3_access_key: SecretStr = SecretStr("")
    s3_secret_key: SecretStr = SecretStr("")

    s3_bucket_bronze: str = "bronze"

    aws_profile: str | None = None

    delete_after_upload: bool = True

    download_directory: Path = Path("data/downloads/gdelt")

    model_config = SettingsConfigDict(
        env_file=".env",
        env_prefix="INGESTION_",
        extra="ignore",
    )

    postgres_host: str = "localhost"
    postgres_port: int = 5432
    postgres_db: str = "industriascope"
    postgres_user: str = "industriascope"
    postgres_password: SecretStr = SecretStr("")
    postgres_connect_timeout: int = 5


@lru_cache
def get_ingestion_settings() -> IngestionSettings:
    return IngestionSettings()
