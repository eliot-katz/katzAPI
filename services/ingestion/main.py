import logging

import httpx

from services.ingestion.collectors.gdelt import GdeltCollector
from services.ingestion.config import get_ingestion_settings
from services.ingestion.exceptions import (
    DiscoveryError,
    DownloadError,
)

logger = logging.getLogger(__name__)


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

    successful = 0
    failed = 0
    missing = 0

    with httpx.Client(
        timeout=timeout,
        follow_redirects=False,
        headers={"User-Agent": "IndustriaScope/0.1.0"},
    ) as client:
        collector = GdeltCollector(
            client=client,
            settings=settings,
        )

        try:
            batches = collector.discover_latest()

        except DiscoveryError as exc:
            logger.error("Discovery failed: %s", exc)
            return 1

        for batch in batches:
            logger.info(
                "Publication: %s | Discovered: %d | Manifest complete: %s",
                batch.publication_timestamp.isoformat(),
                len(batch.files),
                batch.is_manifest_complete,
            )

            missing += len(batch.missing_datasets)

            for source_file in batch.files:
                try:
                    path = collector.download(
                        source_file,
                        settings.download_directory,
                    )

                    successful += 1

                    logger.info(
                        "Download successful: %s",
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

                    continue

    logger.info(
        "Collection completed | Successful: %d | Failed: %d | Missing references: %d",
        successful,
        failed,
        missing,
    )

    return 0 if failed == 0 and missing == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
