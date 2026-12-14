from datetime import UTC, datetime, timedelta
from unittest.mock import Mock, call
from uuid import uuid4

import pytest

from services.ingestion.config import IngestionSettings
from services.ingestion.exceptions import (
    DownloadError,
    InvalidAttemptError,
    StorageConflictError,
    StorageError,
)
from services.ingestion.orchestration.context import RunContext
from services.ingestion.orchestration.orchestrator import (
    IngestionOrchestrator,
)
from services.ingestion.orchestration.outcomes import (
    FileProcessingOutcome,
)
from services.ingestion.orchestration.target import IngestionTarget
from shared.contracts.ingestion import (
    DatasetType,
    DataSource,
    PublicationBatch,
    SourceFile,
)
from shared.contracts.persistence import (
    AttemptClaim,
    AttemptOutcome,
    RunStatus,
)


@pytest.fixture
def orchestrator():
    repository = Mock()
    repository.create_run.return_value = uuid4()
    repository.recover_expired_runs.return_value = 0
    repository.recover_expired_attempts.return_value = 0

    return IngestionOrchestrator(
        collector=Mock(),
        storage=Mock(),
        repository=repository,
        settings=IngestionSettings(),
        target=IngestionTarget("local", "dev", "bronze"),
    )


@pytest.fixture
def source_file():
    return SourceFile(
        source=DataSource.GDELT,
        dataset=DatasetType.EVENTS,
        publication_timestamp=datetime(2026, 12, 14, 12, 0, tzinfo=UTC),
        filename="20261214120000.export.CSV.zip",
        url=("https://data.gdeltproject.org/gdeltv2/20261214120000.export.CSV.zip"),
        expected_size=1000,
        checksum="a" * 32,
    )


@pytest.fixture
def batch(source_file):
    return PublicationBatch(
        source=source_file.source,
        publication_timestamp=source_file.publication_timestamp,
        files=[source_file],
    )


def test_recovery(orchestrator):
    repository = orchestrator.repository
    repository.recover_expired_runs.return_value = 2
    repository.recover_expired_attempts.return_value = 3

    assert orchestrator.recover() == (2, 3)

    assert repository.method_calls == [
        call.recover_expired_runs(
            target_id="local:dev:bronze",
            limit=orchestrator.settings.run_recovery_batch_size,
        ),
        call.recover_expired_attempts(
            target_id="local:dev:bronze",
            limit=orchestrator.settings.lease_recovery_batch_size,
        ),
    ]


def test_start_run(orchestrator):
    context = orchestrator.start_run()

    assert context.target_id == "local:dev:bronze"
    assert context.run_id == (orchestrator.repository.create_run.return_value)

    orchestrator.repository.create_run.assert_called_once_with(
        source=DataSource.GDELT,
        target_id="local:dev:bronze",
    )

    method_names = [item[0] for item in orchestrator.repository.method_calls]

    assert method_names == [
        "recover_expired_runs",
        "recover_expired_attempts",
        "create_run",
    ]


def test_recovery_failure_prevents_run_creation(orchestrator):
    orchestrator.repository.recover_expired_runs.side_effect = RuntimeError("Database unavailable")

    with pytest.raises(RuntimeError, match="Database unavailable"):
        orchestrator.start_run()

    orchestrator.repository.create_run.assert_not_called()


def test_discover_publication(orchestrator, batch, source_file):
    context = orchestrator.start_run()
    orchestrator.collector.discover_latest.return_value = [batch]

    result = orchestrator.discover(context)

    assert result == [batch]
    assert context.discovered_count == 1
    assert context.missing_count == 2

    orchestrator.repository.register_publication.assert_called_once_with(
        source=DataSource.GDELT,
        publication_timestamp=batch.publication_timestamp,
    )

    orchestrator.repository.register_file.assert_called_once_with(
        source_file,
        target_id="local:dev:bronze",
        storage_backend="local",
        storage_bucket="bronze",
    )


def test_empty_discovery(orchestrator):
    context = orchestrator.start_run()
    orchestrator.collector.discover_latest.return_value = []

    assert orchestrator.discover(context) == []
    assert context.discovered_count == 0

    orchestrator.repository.register_publication.assert_not_called()
    orchestrator.repository.register_file.assert_not_called()


def test_discovery_target_mismatch(orchestrator):
    context = RunContext(
        run_id=uuid4(),
        target_id="aws:dev:bronze",
    )

    with pytest.raises(ValueError, match="target mismatch"):
        orchestrator.discover(context)

    orchestrator.collector.discover_latest.assert_not_called()


def test_finish_completed_run(orchestrator):
    context = orchestrator.start_run()
    context.discovered_count = 3
    context.stored_count = 2
    context.skipped_count = 1

    assert orchestrator.finish_run(context) == 0

    orchestrator.repository.finish_run.assert_called_once_with(
        context.run_id,
        status=RunStatus.COMPLETED,
        discovered_count=3,
        stored_count=2,
        skipped_count=1,
        failed_count=0,
        error_message=None,
    )


def test_finish_partial_run(orchestrator):
    context = orchestrator.start_run()
    context.discovered_count = 3
    context.stored_count = 2
    context.failed_count = 1

    assert orchestrator.finish_run(context) == 1

    assert orchestrator.repository.finish_run.call_args.kwargs["status"] == RunStatus.PARTIAL


def test_finish_failed_run(orchestrator):
    context = orchestrator.start_run()
    context.discovery_failed = True
    context.error_message = "Manifest unavailable"

    assert orchestrator.finish_run(context) == 1

    assert orchestrator.repository.finish_run.call_args.kwargs["status"] == RunStatus.FAILED


def test_finish_unprocessed_run(orchestrator):
    context = orchestrator.start_run()
    context.discovered_count = 3

    with pytest.raises(ValueError, match="unprocessed"):
        orchestrator.finish_run(context)

    orchestrator.repository.finish_run.assert_not_called()


def test_finish_target_mismatch(orchestrator):
    context = RunContext(
        run_id=uuid4(),
        target_id="aws:dev:bronze",
    )

    with pytest.raises(ValueError, match="target mismatch"):
        orchestrator.finish_run(context)

    orchestrator.repository.finish_run.assert_not_called()


@pytest.fixture
def processing_context(
    orchestrator,
    source_file,
    tmp_path,
):
    context = orchestrator.start_run()
    context.discovered_count = 1

    orchestrator.settings.download_directory = tmp_path
    orchestrator.settings.delete_after_upload = True

    now = datetime.now(UTC)

    claim = AttemptClaim(
        attempt_id=1,
        attempt_number=1,
        file_id=source_file.file_id,
        target_id=context.target_id,
        run_id=context.run_id,
        started_at=now,
        lease_expires_at=now + timedelta(minutes=15),
    )

    orchestrator.repository.claim_file.return_value = claim
    orchestrator.repository.renew_lease.return_value = True

    orchestrator.storage.exists.return_value = False
    orchestrator.storage.store.return_value = True

    archive_path = tmp_path / str(context.run_id) / str(claim.attempt_id) / source_file.filename

    archive_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    archive_path.write_bytes(b"test archive")

    orchestrator.collector.download.return_value = archive_path

    return context, claim, archive_path


def test_process_new_file(
    orchestrator,
    source_file,
    processing_context,
):
    context, claim, archive_path = processing_context

    result = orchestrator.process_file(
        context,
        source_file,
    )

    assert result == FileProcessingOutcome.STORED
    assert context.stored_count == 1
    assert context.processed_count == 1

    orchestrator.repository.claim_file.assert_called_once_with(
        file_id=source_file.file_id,
        target_id=context.target_id,
        run_id=context.run_id,
    )

    orchestrator.collector.download.assert_called_once_with(
        source_file,
        archive_path.parent,
    )

    orchestrator.storage.store.assert_called_once_with(
        source_file,
        archive_path,
    )

    saved_claim, completion = orchestrator.repository.finish_attempt.call_args.args

    assert saved_claim == claim
    assert completion.outcome == AttemptOutcome.STORED
    assert not archive_path.exists()


def test_process_existing_archive(
    orchestrator,
    source_file,
    processing_context,
):
    context, _, _ = processing_context

    orchestrator.storage.exists.return_value = True

    result = orchestrator.process_file(
        context,
        source_file,
    )

    assert result == FileProcessingOutcome.SKIPPED
    assert context.skipped_count == 1

    orchestrator.collector.download.assert_not_called()
    orchestrator.storage.store.assert_not_called()

    completion = orchestrator.repository.finish_attempt.call_args.args[1]

    assert completion.outcome == AttemptOutcome.SKIPPED


def test_process_concurrent_upload(
    orchestrator,
    source_file,
    processing_context,
):
    context, _, archive_path = processing_context

    orchestrator.storage.store.return_value = False

    result = orchestrator.process_file(
        context,
        source_file,
    )

    assert result == FileProcessingOutcome.SKIPPED
    assert context.skipped_count == 1
    assert not archive_path.exists()

    completion = orchestrator.repository.finish_attempt.call_args.args[1]

    assert completion.outcome == AttemptOutcome.SKIPPED


@pytest.mark.parametrize(
    ("object_exists", "expected_outcome"),
    [
        (True, FileProcessingOutcome.SKIPPED),
        (False, FileProcessingOutcome.DEFERRED),
    ],
)
def test_process_unclaimed_file(
    orchestrator,
    source_file,
    processing_context,
    object_exists,
    expected_outcome,
):
    context, _, _ = processing_context

    orchestrator.repository.claim_file.return_value = None
    orchestrator.storage.exists.return_value = object_exists

    result = orchestrator.process_file(
        context,
        source_file,
    )

    assert result == expected_outcome
    assert context.processed_count == 1

    orchestrator.collector.download.assert_not_called()
    orchestrator.storage.store.assert_not_called()
    orchestrator.repository.finish_attempt.assert_not_called()
    orchestrator.repository.renew_lease.assert_not_called()


def test_unclaimed_file_verification_failure(
    orchestrator,
    source_file,
    processing_context,
):
    context, _, _ = processing_context

    orchestrator.repository.claim_file.return_value = None
    orchestrator.storage.exists.side_effect = StorageError("Storage unavailable")

    result = orchestrator.process_file(
        context,
        source_file,
    )

    assert result == FileProcessingOutcome.FAILED
    assert context.failed_count == 1

    orchestrator.repository.finish_attempt.assert_not_called()
    orchestrator.collector.download.assert_not_called()


@pytest.mark.parametrize(
    ("http_status", "retryable"),
    [
        (404, True),
        (503, True),
        (403, False),
    ],
)
def test_process_download_failure(
    orchestrator,
    source_file,
    processing_context,
    http_status,
    retryable,
):
    context, _, _ = processing_context

    orchestrator.collector.download.side_effect = DownloadError(
        "Download failed",
        retryable=retryable,
        http_status=http_status,
    )

    result = orchestrator.process_file(
        context,
        source_file,
    )

    assert result == FileProcessingOutcome.FAILED
    assert context.failed_count == 1

    completion = orchestrator.repository.finish_attempt.call_args.args[1]

    assert completion.outcome == AttemptOutcome.DOWNLOAD_FAILED
    assert completion.http_status == http_status
    assert completion.retryable == retryable
    assert (completion.next_retry_at is not None) == retryable

    orchestrator.storage.store.assert_not_called()


@pytest.mark.parametrize(
    ("error", "retryable"),
    [
        (StorageError("Storage unavailable"), True),
        (StorageConflictError("Object conflict"), False),
    ],
)
def test_process_storage_failure(
    orchestrator,
    source_file,
    processing_context,
    error,
    retryable,
):
    context, _, archive_path = processing_context

    orchestrator.storage.store.side_effect = error

    result = orchestrator.process_file(
        context,
        source_file,
    )

    assert result == FileProcessingOutcome.FAILED
    assert context.failed_count == 1
    assert archive_path.exists()

    completion = orchestrator.repository.finish_attempt.call_args.args[1]

    assert completion.outcome == AttemptOutcome.STORAGE_FAILED
    assert completion.retryable == retryable
    assert (completion.next_retry_at is not None) == retryable


def test_lease_lost_before_download(
    orchestrator,
    source_file,
    processing_context,
):
    context, _, _ = processing_context

    orchestrator.repository.renew_lease.return_value = False

    with pytest.raises(
        InvalidAttemptError,
        match="ownership lost",
    ):
        orchestrator.process_file(
            context,
            source_file,
        )

    assert context.processed_count == 0

    orchestrator.storage.exists.assert_not_called()
    orchestrator.collector.download.assert_not_called()
    orchestrator.storage.store.assert_not_called()
    orchestrator.repository.finish_attempt.assert_not_called()


def test_lease_lost_after_download(
    orchestrator,
    source_file,
    processing_context,
):
    context, _, archive_path = processing_context

    orchestrator.repository.renew_lease.side_effect = [
        True,
        False,
    ]

    with pytest.raises(
        InvalidAttemptError,
        match="ownership lost",
    ):
        orchestrator.process_file(
            context,
            source_file,
        )

    assert context.processed_count == 0
    assert archive_path.exists()

    orchestrator.collector.download.assert_called_once()
    orchestrator.storage.store.assert_not_called()
    orchestrator.repository.finish_attempt.assert_not_called()


def test_attempt_finalization_failure(
    orchestrator,
    source_file,
    processing_context,
):
    context, _, archive_path = processing_context

    orchestrator.repository.finish_attempt.side_effect = RuntimeError("Database unavailable")

    with pytest.raises(
        RuntimeError,
        match="Database unavailable",
    ):
        orchestrator.process_file(
            context,
            source_file,
        )

    assert context.processed_count == 0
    assert archive_path.exists()

    orchestrator.storage.store.assert_called_once()


def test_preserve_archive_after_upload(
    orchestrator,
    source_file,
    processing_context,
):
    context, _, archive_path = processing_context

    orchestrator.settings.delete_after_upload = False

    result = orchestrator.process_file(
        context,
        source_file,
    )

    assert result == FileProcessingOutcome.STORED
    assert archive_path.exists()
