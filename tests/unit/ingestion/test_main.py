from datetime import UTC, datetime
from unittest.mock import MagicMock

import pytest

from services.ingestion.config import IngestionSettings
from services.ingestion.exceptions import (
    DiscoveryError,
    DownloadError,
    StorageError,
)
from services.ingestion.main import run_ingestion
from shared.contracts.ingestion import (
    PublicationBatch,
    SourceFile,
)

TIMESTAMP = datetime(
    2026,
    12,
    13,
    18,
    30,
    tzinfo=UTC,
)


@pytest.fixture
def batch():
    files = []

    for dataset, suffix in [
        ("events", "export.CSV"),
        ("mentions", "mentions.CSV"),
        ("gkg", "gkg.csv"),
    ]:
        filename = f"20261213183000.{suffix}.zip"

        files.append(
            SourceFile(
                source="gdelt",
                dataset=dataset,
                publication_timestamp=TIMESTAMP,
                filename=filename,
                url=(f"https://data.gdeltproject.org/gdeltv2/{filename}"),
                expected_size=100,
                checksum="a" * 32,
            )
        )

    return PublicationBatch(
        source="gdelt",
        publication_timestamp=TIMESTAMP,
        files=files,
    )


@pytest.fixture
def settings(tmp_path):
    return IngestionSettings(
        download_directory=tmp_path,
        delete_after_upload=False,
    )


@pytest.fixture
def collector(batch, tmp_path):
    mock = MagicMock()
    mock.discover_latest.return_value = [batch]

    mock.download.side_effect = lambda file, destination: tmp_path / file.filename

    return mock


@pytest.fixture
def storage():
    mock = MagicMock()
    mock.exists.return_value = False
    mock.store.return_value = True

    return mock


def test_complete_ingestion(collector, storage, settings):
    result = run_ingestion(collector, storage, settings)

    assert result == 0
    assert collector.download.call_count == 3
    assert storage.store.call_count == 3


def test_skip_existing_archives(collector, storage, settings):
    storage.exists.return_value = True

    result = run_ingestion(collector, storage, settings)

    assert result == 0

    collector.download.assert_not_called()
    storage.store.assert_not_called()


def test_partial_download_failure(collector, storage, settings):
    collector.download.side_effect = [
        DownloadError(
            "HTTP 404",
            retryable=True,
            http_status=404,
        ),
        settings.download_directory / "mentions.zip",
        settings.download_directory / "gkg.zip",
    ]

    result = run_ingestion(collector, storage, settings)

    assert result == 1
    assert collector.download.call_count == 3
    assert storage.store.call_count == 2


def test_storage_failure(collector, storage, settings):
    storage.store.side_effect = [
        StorageError("S3 unavailable"),
        True,
        True,
    ]

    result = run_ingestion(collector, storage, settings)

    assert result == 1
    assert storage.store.call_count == 3


def test_discovery_failure(collector, storage, settings):
    collector.discover_latest.side_effect = DiscoveryError("Manifest unavailable")

    assert run_ingestion(collector, storage, settings) == 1

    collector.download.assert_not_called()


def test_cleanup_after_upload(collector, storage, settings, batch):
    settings.delete_after_upload = True

    paths = [settings.download_directory / file.filename for file in batch.files]

    for path in paths:
        path.write_bytes(b"archive")

    collector.download.side_effect = paths

    assert run_ingestion(collector, storage, settings) == 0

    assert all(not path.exists() for path in paths)
