"""Command-line entry point for the ingestion service."""

import logging
from contextlib import ExitStack
from enum import IntEnum
from urllib.parse import urlsplit

import httpx
from pydantic import ValidationError

from services.ingestion.collectors.gdelt import GdeltCollector
from services.ingestion.config import (
    IngestionSettings,
    get_ingestion_settings,
)
from services.ingestion.orchestration.orchestrator import (
    IngestionOrchestrator,
)
from services.ingestion.orchestration.target import IngestionTarget
from services.ingestion.repositories.postgres import (
    PostgresIngestionRepository,
)
from services.ingestion.storage.s3 import S3StorageBackend
from shared.contracts.ingestion import DataSource
from shared.infrastructure.s3 import create_s3_client

logger = logging.getLogger(__name__)


class ExitCode(IntEnum):
    SUCCESS = 0
    INGESTION_FAILED = 1
    EXECUTION_ERROR = 2
    INTERRUPTED = 130


def validate_runtime_configuration(
    settings: IngestionSettings,
) -> None:
    """Validate configuration required by the ingestion entry point."""

    if not settings.postgres_host.strip():
        raise ValueError("Missing PostgreSQL host")

    if not settings.postgres_db.strip():
        raise ValueError("Missing PostgreSQL database")

    if not settings.postgres_user.strip():
        raise ValueError("Missing PostgreSQL user")

    if not settings.postgres_password.get_secret_value():
        raise ValueError("Missing PostgreSQL password")

    if not 1 <= settings.postgres_port <= 65535:
        raise ValueError("Invalid PostgreSQL port")

    if settings.postgres_connect_timeout <= 0:
        raise ValueError("Invalid PostgreSQL connection timeout")

    if settings.storage_backend == "local":
        access_key = settings.s3_access_key.get_secret_value()
        secret_key = settings.s3_secret_key.get_secret_value()

        if not access_key or not secret_key:
            raise ValueError("Missing local S3 credentials")

        endpoint = urlsplit(settings.s3_endpoint_url)

        if (
            endpoint.scheme not in {"http", "https"}
            or not endpoint.hostname
            or endpoint.username is not None
            or endpoint.password is not None
            or endpoint.query
            or endpoint.fragment
        ):
            raise ValueError("Invalid local S3 endpoint")

    if not settings.s3_region.strip():
        raise ValueError("Missing S3 region")


def build_target(
    settings: IngestionSettings,
) -> IngestionTarget:
    """Build the stable logical ingestion target."""

    return IngestionTarget(
        backend=settings.storage_backend,
        environment=settings.environment,
        bucket=settings.s3_bucket_bronze,
    )


def build_s3_client(
    settings: IngestionSettings,
):
    """Create the S3 client for the selected storage backend."""

    if settings.storage_backend == "local":
        return create_s3_client(
            region=settings.s3_region,
            endpoint_url=settings.s3_endpoint_url,
            access_key=settings.s3_access_key.get_secret_value(),
            secret_key=settings.s3_secret_key.get_secret_value(),
        )

    return create_s3_client(
        region=settings.s3_region,
        profile_name=settings.aws_profile,
    )


def run_ingestion(
    settings: IngestionSettings,
) -> int:
    """Assemble dependencies and execute the ingestion workflow."""

    validate_runtime_configuration(settings)

    target = build_target(settings)

    logger.info(
        "Starting ingestion: source=%s target=%s",
        DataSource.GDELT.value,
        target.target_id,
    )

    timeout = httpx.Timeout(
        settings.read_timeout,
        connect=settings.connect_timeout,
    )

    with ExitStack() as stack:
        s3_client = build_s3_client(settings)

        stack.callback(s3_client.close)

        storage = S3StorageBackend(
            client=s3_client,
            bucket=settings.s3_bucket_bronze,
        )

        http_client = stack.enter_context(
            httpx.Client(
                timeout=timeout,
                follow_redirects=False,
                headers={
                    "User-Agent": "IndustriaScope/0.1.0",
                },
            )
        )

        collector = GdeltCollector(
            client=http_client,
            settings=settings,
        )

        repository = PostgresIngestionRepository(
            settings=settings,
        )

        orchestrator = IngestionOrchestrator(
            collector=collector,
            storage=storage,
            repository=repository,
            settings=settings,
            target=target,
            source=DataSource.GDELT,
        )

        return orchestrator.run()


def main() -> int:
    """Execute ingestion and translate failures into CLI exit codes."""

    logging.basicConfig(
        level=logging.INFO,
        format=("%(asctime)s | %(levelname)s | %(name)s | %(message)s"),
    )

    try:
        settings = get_ingestion_settings()

        return run_ingestion(settings)

    except ValidationError:
        logger.error("Invalid ingestion settings")

        return ExitCode.EXECUTION_ERROR

    except KeyboardInterrupt:
        logger.warning("Ingestion interrupted by user")

        return ExitCode.INTERRUPTED

    except Exception as exc:
        logger.error(
            "Ingestion execution failed: error_type=%s",
            type(exc).__name__,
        )

        return ExitCode.EXECUTION_ERROR


if __name__ == "__main__":
    raise SystemExit(main())
