from functools import lru_cache
from typing import Literal

from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    # Application
    app_name: str = "IndustriaScope"
    app_version: str = "0.1.0"
    environment: str = "development"
    debug: bool = False

    # PostgreSQL
    postgres_host: str = "localhost"
    postgres_port: int = 5432
    postgres_db: str = "industriascope"
    postgres_user: str = "industriascope"
    postgres_password: SecretStr = SecretStr("")

    # Object Storage
    s3_endpoint_url: str | None = "http://localhost:9000"
    s3_access_key: SecretStr = SecretStr("")
    s3_secret_key: SecretStr = SecretStr("")
    s3_region: str = "eu-north-1"
    storage_backend: Literal["local", "aws"] = "local"

    # Data Lake
    s3_bucket_bronze: str = "bronze"
    s3_bucket_silver: str = "silver"
    s3_bucket_gold: str = "gold"

    model_config = SettingsConfigDict(
        env_file=".env",
        extra="ignore",
    )


@lru_cache
def get_settings() -> Settings:
    return Settings()
