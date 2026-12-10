from datetime import UTC, datetime, timedelta

import pytest
from pydantic import ValidationError

from shared.contracts.ingestion import (
    DatasetType,
    IngestionResult,
    IngestionStatus,
    PublicationBatch,
    SourceFile,
)

TIMESTAMP = datetime(
    2026,
    12,
    10,
    15,
    45,
    tzinfo=UTC,
)


@pytest.fixture
def source_file() -> SourceFile:
    return SourceFile(
        source="gdelt",
        dataset="events",
        publication_timestamp=TIMESTAMP,
        filename="20261210154500.export.CSV.zip",
        url=("https://data.gdeltproject.org/gdeltv2/20261210154500.export.CSV.zip"),
        expected_size=1000,
        checksum="a" * 32,
    )


def test_file_id(source_file):
    assert source_file.file_id == ("gdelt:events:20261210154500")


def test_object_key(source_file):
    assert source_file.object_key == (
        "gdelt/events/year=2026/month=12/day=10/hour=15/20261210154500.export.CSV.zip"
    )


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("expected_size", -1),
        ("expected_size", 0),
        ("checksum", "invalid"),
        ("dataset", "unknown"),
        ("url", "invalid-url"),
        ("filename", "../archive.zip"),
        ("publication_timestamp", datetime(2026, 12, 10)),
    ],
)
def test_invalid_source_file(source_file, field, value):
    data = source_file.model_dump()
    data[field] = value

    with pytest.raises(ValidationError):
        SourceFile.model_validate(data)


def test_partial_manifest(source_file):
    batch = PublicationBatch(
        source="gdelt",
        publication_timestamp=TIMESTAMP,
        files=[source_file],
    )

    assert not batch.is_manifest_complete

    assert batch.missing_datasets == {
        DatasetType.MENTIONS,
        DatasetType.GKG,
    }


def test_complete_manifest(source_file):
    files = [source_file.model_copy(update={"dataset": dataset}) for dataset in DatasetType]

    batch = PublicationBatch(
        source="gdelt",
        publication_timestamp=TIMESTAMP,
        files=files,
    )

    assert batch.is_manifest_complete
    assert not batch.missing_datasets


def test_duplicate_dataset(source_file):
    with pytest.raises(ValidationError):
        PublicationBatch(
            source="gdelt",
            publication_timestamp=TIMESTAMP,
            files=[source_file, source_file],
        )


def test_inconsistent_timestamp(source_file):
    with pytest.raises(ValidationError):
        PublicationBatch(
            source="gdelt",
            publication_timestamp=(TIMESTAMP + timedelta(minutes=15)),
            files=[source_file],
        )


def test_successful_ingestion(source_file):
    result = IngestionResult(
        file=source_file,
        status=IngestionStatus.STORED,
        started_at=TIMESTAMP,
        finished_at=TIMESTAMP + timedelta(seconds=2),
        bytes_downloaded=1000,
        object_key=source_file.object_key,
    )

    assert result.successful
    assert result.duration_seconds == 2


def test_retry_pending(source_file):
    result = IngestionResult(
        file=source_file,
        status=IngestionStatus.RETRY_PENDING,
        started_at=TIMESTAMP,
        finished_at=TIMESTAMP + timedelta(seconds=1),
        error_type="HTTPError",
        error_message="Archive not available",
        http_status=404,
    )

    assert not result.successful
    assert result.http_status == 404


def test_invalid_stored_result(source_file):
    with pytest.raises(ValidationError):
        IngestionResult(
            file=source_file,
            status=IngestionStatus.STORED,
            started_at=TIMESTAMP,
            finished_at=TIMESTAMP,
            bytes_downloaded=0,
        )


def test_invalid_ingestion_duration(source_file):
    with pytest.raises(ValidationError):
        IngestionResult(
            file=source_file,
            status=IngestionStatus.FAILED,
            started_at=TIMESTAMP,
            finished_at=TIMESTAMP - timedelta(seconds=1),
        )
