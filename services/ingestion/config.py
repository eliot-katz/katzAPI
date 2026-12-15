from functools import lru_cache
from pathlib import Path
from typing import Literal

from pydantic import Field, SecretStr, model_validator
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

    # Ingestion lease configuration
    lease_duration_seconds: int = Field(
        default=900,
        gt=0,
    )

    lease_heartbeat_seconds: int = Field(
        default=60,
        gt=0,
    )

    lease_recovery_delay_seconds: int = Field(
        default=30,
        ge=0,
    )

    lease_recovery_batch_size: int = Field(
        default=100,
        gt=0,
        le=1000,
    )

    # Run lease configuration
    run_lease_duration_seconds: int = Field(
        default=900,
        gt=0,
    )

    run_lease_heartbeat_seconds: int = Field(
        default=60,
        gt=0,
    )

    run_recovery_batch_size: int = Field(
        default=100,
        gt=0,
        le=1000,
    )

    heartbeat_shutdown_timeout_seconds: float = Field(
        default=10.0,
        gt=0,
    )

    backlog_batch_size: int = Field(
        default=100,
        ge=1,
        le=1000,
    )

    environment: str = "dev"

    @model_validator(mode="after")
    def validate_lease_configuration(self):
        if self.lease_heartbeat_seconds >= self.lease_duration_seconds:
            raise ValueError("Lease heartbeat must be shorter than lease duration")

        if self.run_lease_heartbeat_seconds >= self.run_lease_duration_seconds:
            raise ValueError("Run heartbeat must be shorter than run lease duration")

        return self


@lru_cache
def get_ingestion_settings() -> IngestionSettings:
    return IngestionSettings()
