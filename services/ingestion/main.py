import logging

import httpx

from services.ingestion.collectors.base import BaseCollector
from services.ingestion.collectors.gdelt import GdeltCollector
from services.ingestion.config import IngestionSettings, get_ingestion_settings
from services.ingestion.exceptions import (
    DiscoveryError,
    DownloadError,
    StorageError,
)
from services.ingestion.storage.base import StorageBackend
from services.ingestion.storage.s3 import S3StorageBackend
from shared.infrastructure.s3 import create_s3_client

logger = logging.getLogger(__name__)


def run_ingestion(
    collector: BaseCollector,
    storage: StorageBackend,
    settings: IngestionSettings,
) -> int:
    stored = 0
    skipped = 0
    failed = 0
    missing = 0

    try:
        batches = collector.discover_latest()

    except DiscoveryError as exc:
        logger.error("Discovery failed: %s", exc)
        return 1

    for batch in batches:
        missing += len(batch.missing_datasets)

        logger.info(
            "Publication: %s | Discovered: %d | Manifest complete: %s",
            batch.publication_timestamp.isoformat(),
            len(batch.files),
            batch.is_manifest_complete,
        )

        for source_file in batch.files:
            try:
                if storage.exists(source_file):
                    skipped += 1

                    logger.info(
                        "Already stored: %s",
                        source_file.file_id,
                    )

                    continue

                path = collector.download(
                    source_file,
                    settings.download_directory,
                )

                created = storage.store(
                    source_file,
                    path,
                )

                if created:
                    stored += 1
                else:
                    skipped += 1

                if settings.delete_after_upload:
                    try:
                        path.unlink(missing_ok=True)
                    except OSError:
                        logger.warning(
                            "Unable to clean local archive: %s",
                            path,
                        )

            except DownloadError as exc:
                failed += 1

                logger.warning(
                    "Download failed: %s | Retryable: %s | HTTP status: %s",
                    exc,
                    exc.retryable,
                    exc.http_status,
                )

            except StorageError as exc:
                failed += 1

                logger.error(
                    "Storage failed: %s",
                    exc,
                )

    logger.info(
        "Collection completed | Stored: %d | Skipped: %d | Failed: %d | Missing references: %d",
        stored,
        skipped,
        failed,
        missing,
    )

    return 0 if failed == 0 and missing == 0 else 1


def main() -> int:
    logging.basicConfig(
        level=logging.INFO,
        format=("%(asctime)s | %(levelname)s | %(name)s | %(message)s"),
    )

    settings = get_ingestion_settings()

    timeout = httpx.Timeout(
        settings.read_timeout,
        connect=settings.connect_timeout,
    )

    if settings.storage_backend == "local":
        access_key = settings.s3_access_key.get_secret_value()
        secret_key = settings.s3_secret_key.get_secret_value()

        if not access_key or not secret_key:
            logger.error("Missing local S3 credentials")
            return 1

        s3_client = create_s3_client(
            region=settings.s3_region,
            endpoint_url=settings.s3_endpoint_url,
            access_key=access_key,
            secret_key=secret_key,
        )

    else:
        s3_client = create_s3_client(
            region=settings.s3_region,
            profile_name=settings.aws_profile,
        )

    storage = S3StorageBackend(
        client=s3_client,
        bucket=settings.s3_bucket_bronze,
    )

    try:
        with httpx.Client(
            timeout=timeout,
            follow_redirects=False,
            headers={"User-Agent": "IndustriaScope/0.1.0"},
        ) as client:
            collector = GdeltCollector(
                client=client,
                settings=settings,
            )

            return run_ingestion(
                collector,
                storage,
                settings,
            )

    finally:
        storage.close()


if __name__ == "__main__":
    raise SystemExit(main())
