from datetime import UTC, datetime

import pytest

from services.ingestion.exceptions import RepositoryError
from services.ingestion.orchestration.work_queue import (
    build_work_queue,
)
from shared.contracts.ingestion import (
    DatasetType,
    DataSource,
    SourceFile,
)


def make_source_file(
    minute: int,
    dataset: DatasetType = DatasetType.EVENTS,
) -> SourceFile:
    timestamp = datetime(2026, 12, 14, 12, minute, tzinfo=UTC)

    suffixes = {
        DatasetType.EVENTS: "export.CSV.zip",
        DatasetType.MENTIONS: "mentions.CSV.zip",
        DatasetType.GKG: "gkg.csv.zip",
    }

    filename = f"{timestamp:%Y%m%d%H%M%S}.{suffixes[dataset]}"

    return SourceFile(
        source=DataSource.GDELT,
        dataset=dataset,
        publication_timestamp=timestamp,
        filename=filename,
        url=(f"https://data.gdeltproject.org/gdeltv2/{filename}"),
        expected_size=1000,
        checksum="a" * 32,
    )


def test_empty_work_queue():
    assert (
        build_work_queue(
            discovered_files=[],
            pending_files=[],
        )
        == []
    )


def test_manifest_only():
    source_file = make_source_file(30)

    assert build_work_queue(
        discovered_files=[source_file],
        pending_files=[],
    ) == [source_file]


def test_backlog_only():
    source_file = make_source_file(0)

    assert build_work_queue(
        discovered_files=[],
        pending_files=[source_file],
    ) == [source_file]


def test_merge_manifest_and_backlog():
    latest = make_source_file(30)
    historical = make_source_file(0)

    assert build_work_queue(
        discovered_files=[latest],
        pending_files=[historical],
    ) == [latest, historical]


def test_duplicate_file_is_processed_once():
    source_file = make_source_file(30)

    assert build_work_queue(
        discovered_files=[source_file],
        pending_files=[source_file],
    ) == [source_file]


def test_duplicates_within_manifest():
    source_file = make_source_file(30)

    assert build_work_queue(
        discovered_files=[source_file, source_file],
        pending_files=[],
    ) == [source_file]


def test_duplicates_within_backlog():
    source_file = make_source_file(0)

    assert build_work_queue(
        discovered_files=[],
        pending_files=[source_file, source_file],
    ) == [source_file]


def test_different_datasets_are_preserved():
    events = make_source_file(30, DatasetType.EVENTS)
    mentions = make_source_file(30, DatasetType.MENTIONS)

    assert build_work_queue(
        discovered_files=[events],
        pending_files=[mentions],
    ) == [events, mentions]


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("expected_size", 2000),
        ("checksum", "b" * 32),
    ],
)
def test_conflicting_file_metadata(field, value):
    source_file = make_source_file(30)

    conflicting_file = source_file.model_copy(update={field: value})

    with pytest.raises(
        RepositoryError,
        match="Conflicting file metadata",
    ):
        build_work_queue(
            discovered_files=[source_file],
            pending_files=[conflicting_file],
        )


def test_work_queue_preserves_input_order():
    latest = make_source_file(30)
    oldest = make_source_file(0)
    intermediate = make_source_file(15)

    assert build_work_queue(
        discovered_files=[latest],
        pending_files=[oldest, intermediate],
    ) == [latest, oldest, intermediate]
