from datetime import UTC, datetime, timedelta
from threading import Event
from unittest.mock import MagicMock, Mock, call
from uuid import uuid4

import pytest

from services.ingestion.config import IngestionSettings
from services.ingestion.exceptions import (
    DiscoveryError,
    DownloadError,
    HeartbeatRenewalError,
    HeartbeatShutdownError,
    InvalidAttemptError,
    LeaseLostError,
    RepositoryError,
    StorageConflictError,
    StorageError,
)
from services.ingestion.orchestration.context import RunContext
from services.ingestion.orchestration.heartbeat import (
    HeartbeatWorker,
)
from services.ingestion.orchestration.orchestrator import (
    IngestionOrchestrator,
)
from services.ingestion.orchestration.outcomes import (
    FileProcessingOutcome,
)
from services.ingestion.orchestration.target import IngestionTarget
from services.ingestion.reliability.error_classifier import (
    ErrorCategory,
    ErrorCode,
)
from services.ingestion.reliability.http_cache import parse_http_cache
from services.ingestion.reliability.retry_policy import (
    RetryPolicy,
    RetryReason,
)
from shared.contracts.ingestion import (
    DatasetType,
    DataSource,
    PublicationBatch,
    SourceFile,
)
from shared.contracts.persistence import (
    AttemptClaim,
    AttemptOutcome,
    PersistentFileStatus,
    RunStatus,
)


@pytest.fixture
def orchestrator():
    repository = Mock()
    repository.create_run.return_value = uuid4()
    repository.recover_expired_runs.return_value = 0
    repository.recover_expired_attempts.return_value = 0
    repository.list_pending_files.return_value = []

    return IngestionOrchestrator(
        collector=Mock(),
        storage=Mock(),
        repository=repository,
        settings=IngestionSettings(
            _env_file=None,
            retry_max_failures=10,
            retry_initial_delay_seconds=60,
            retry_max_delay_seconds=3600,
            retry_backoff_factor=2.0,
            retry_jitter_ratio=0.0,
            retry_cache_aware_enabled=True,
            retry_cache_safety_margin_seconds=30,
            retry_cache_max_delay_seconds=86400,
        ),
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


def test_unclaimed_stored_file_is_skipped(
    orchestrator,
    processing_context,
    source_file,
):
    orchestrator.repository.claim_file.return_value = None

    orchestrator.repository.get_file_status.return_value = PersistentFileStatus.STORED

    orchestrator.storage.exists.return_value = True

    context, _, _ = processing_context

    outcome = orchestrator.process_file(
        context,
        source_file,
    )

    assert outcome == FileProcessingOutcome.SKIPPED
    assert context.skipped_count == 1

    orchestrator.repository.get_file_status.assert_called_once_with(
        file_id=source_file.file_id,
        target_id=context.target_id,
    )

    orchestrator.collector.download.assert_not_called()
    orchestrator.storage.store.assert_not_called()
    orchestrator.repository.finish_attempt.assert_not_called()


@pytest.mark.parametrize(
    "status",
    [
        PersistentFileStatus.DISCOVERED,
        PersistentFileStatus.IN_PROGRESS,
        PersistentFileStatus.RETRY_PENDING,
    ],
)
def test_unclaimed_pending_file_is_deferred(
    orchestrator,
    processing_context,
    source_file,
    status,
):
    orchestrator.repository.claim_file.return_value = None
    orchestrator.repository.get_file_status.return_value = status

    # An existing object must not produce a false success.
    orchestrator.storage.exists.return_value = True

    context, _, _ = processing_context

    outcome = orchestrator.process_file(
        context,
        source_file,
    )

    assert outcome == FileProcessingOutcome.DEFERRED
    assert context.deferred_count == 1
    assert context.skipped_count == 0

    orchestrator.storage.exists.assert_not_called()
    orchestrator.collector.download.assert_not_called()
    orchestrator.storage.store.assert_not_called()
    orchestrator.repository.finish_attempt.assert_not_called()


def test_unclaimed_failed_file_remains_failed(
    orchestrator,
    processing_context,
    source_file,
):
    orchestrator.repository.claim_file.return_value = None

    orchestrator.repository.get_file_status.return_value = PersistentFileStatus.FAILED

    context, _, _ = processing_context

    outcome = orchestrator.process_file(
        context,
        source_file,
    )

    assert outcome == FileProcessingOutcome.FAILED
    assert context.failed_count == 1

    orchestrator.storage.exists.assert_not_called()
    orchestrator.collector.download.assert_not_called()
    orchestrator.repository.finish_attempt.assert_not_called()


def test_unclaimed_stored_file_missing_from_storage(
    orchestrator,
    processing_context,
    source_file,
):
    orchestrator.repository.claim_file.return_value = None

    orchestrator.repository.get_file_status.return_value = PersistentFileStatus.STORED

    orchestrator.storage.exists.return_value = False

    context, _, _ = processing_context

    outcome = orchestrator.process_file(
        context,
        source_file,
    )

    assert outcome == FileProcessingOutcome.FAILED
    assert context.failed_count == 1
    assert context.skipped_count == 0

    orchestrator.collector.download.assert_not_called()
    orchestrator.storage.store.assert_not_called()
    orchestrator.repository.finish_attempt.assert_not_called()


@pytest.mark.parametrize(
    "error",
    [
        StorageError("Storage unavailable"),
        StorageConflictError("Object metadata mismatch"),
    ],
)
def test_unclaimed_stored_file_verification_failure(
    orchestrator,
    processing_context,
    source_file,
    error,
):
    orchestrator.repository.claim_file.return_value = None

    orchestrator.repository.get_file_status.return_value = PersistentFileStatus.STORED

    orchestrator.storage.exists.side_effect = error

    context, _, _ = processing_context

    outcome = orchestrator.process_file(
        context,
        source_file,
    )

    assert outcome == FileProcessingOutcome.FAILED
    assert context.failed_count == 1

    orchestrator.collector.download.assert_not_called()
    orchestrator.storage.store.assert_not_called()
    orchestrator.repository.finish_attempt.assert_not_called()


def test_unclaimed_file_missing_from_registry(
    orchestrator,
    processing_context,
    source_file,
):
    orchestrator.repository.claim_file.return_value = None
    orchestrator.repository.get_file_status.return_value = None

    with pytest.raises(
        RepositoryError,
        match="Registered file not found",
    ):
        context, _, _ = processing_context

        orchestrator.process_file(
            context,
            source_file,
        )

    assert context.processed_count == 0

    orchestrator.storage.exists.assert_not_called()
    orchestrator.collector.download.assert_not_called()
    orchestrator.repository.finish_attempt.assert_not_called()


def test_unclaimed_file_status_lookup_failure(
    orchestrator,
    processing_context,
    source_file,
):
    orchestrator.repository.claim_file.return_value = None

    orchestrator.repository.get_file_status.side_effect = RepositoryError("Database unavailable")

    with pytest.raises(
        RepositoryError,
        match="Database unavailable",
    ):
        context, _, _ = processing_context

        orchestrator.process_file(
            context,
            source_file,
        )

    assert context.processed_count == 0

    orchestrator.storage.exists.assert_not_called()
    orchestrator.collector.download.assert_not_called()
    orchestrator.repository.finish_attempt.assert_not_called()


@pytest.mark.parametrize(
    ("http_status", "retryable", "category", "error_code"),
    [
        (
            404,
            True,
            ErrorCategory.SOURCE_AVAILABILITY,
            ErrorCode.SOURCE_NOT_FOUND,
        ),
        (
            503,
            True,
            ErrorCategory.SOURCE_AVAILABILITY,
            ErrorCode.SOURCE_UNAVAILABLE,
        ),
        (
            403,
            False,
            ErrorCategory.AUTHORIZATION,
            ErrorCode.SOURCE_ACCESS_DENIED,
        ),
        (
            429,
            True,
            ErrorCategory.RATE_LIMIT,
            ErrorCode.SOURCE_RATE_LIMITED,
        ),
        (
            408,
            True,
            ErrorCategory.TIMEOUT,
            ErrorCode.SOURCE_TIMEOUT,
        ),
        (
            400,
            False,
            ErrorCategory.INVALID_REQUEST,
            ErrorCode.SOURCE_INVALID_REQUEST,
        ),
    ],
)
def test_process_download_failure(
    orchestrator,
    source_file,
    processing_context,
    http_status,
    retryable,
    category,
    error_code,
):
    context, claim, _ = processing_context

    orchestrator.collector.download.side_effect = DownloadError(
        "Raw external error message",
        retryable=retryable,
        http_status=http_status,
    )

    before = datetime.now(UTC)

    result = orchestrator.process_file(
        context,
        source_file,
    )

    after = datetime.now(UTC)

    assert result == FileProcessingOutcome.FAILED
    assert context.failed_count == 1

    saved_claim, completion = orchestrator.repository.finish_attempt.call_args.args

    assert saved_claim == claim
    assert completion.outcome == AttemptOutcome.DOWNLOAD_FAILED
    assert completion.http_status == http_status
    assert completion.retryable == retryable
    assert completion.error_category == category.value
    assert completion.error_code == error_code.value
    assert completion.failure_number == 1

    assert completion.error_message != "Raw external error message"

    if retryable:
        assert completion.retry_reason == RetryReason.RETRY_SCHEDULED
        assert completion.retry_delay_seconds == 60.0

        assert (
            before + timedelta(seconds=60)
            <= completion.next_retry_at
            <= after + timedelta(seconds=60)
        )

        assert completion.file_status == PersistentFileStatus.RETRY_PENDING

    else:
        assert completion.retry_reason == RetryReason.NON_RETRYABLE_ERROR
        assert completion.retry_delay_seconds is None
        assert completion.next_retry_at is None
        assert completion.file_status == PersistentFileStatus.FAILED

    orchestrator.storage.store.assert_not_called()


@pytest.mark.parametrize(
    ("error", "retryable", "category", "error_code"),
    [
        (
            StorageError(
                "Storage unavailable",
                http_status=503,
                provider_code="ServiceUnavailable",
            ),
            True,
            ErrorCategory.STORAGE_AVAILABILITY,
            ErrorCode.STORAGE_UNAVAILABLE,
        ),
        (
            StorageConflictError("Object conflict"),
            False,
            ErrorCategory.STORAGE_CONFLICT,
            ErrorCode.STORAGE_CONFLICT,
        ),
        (
            StorageError(
                "Access denied",
                http_status=403,
                provider_code="AccessDenied",
            ),
            False,
            ErrorCategory.AUTHORIZATION,
            ErrorCode.STORAGE_ACCESS_DENIED,
        ),
        (
            StorageError(
                "Rate limited",
                http_status=503,
                provider_code="SlowDown",
            ),
            True,
            ErrorCategory.RATE_LIMIT,
            ErrorCode.STORAGE_THROTTLED,
        ),
        (
            StorageError(
                "Network failure",
                error_code=ErrorCode.STORAGE_NETWORK_ERROR,
            ),
            True,
            ErrorCategory.NETWORK,
            ErrorCode.STORAGE_NETWORK_ERROR,
        ),
        (
            StorageError("Unknown storage failure"),
            False,
            ErrorCategory.UNKNOWN,
            ErrorCode.UNKNOWN_STORAGE_ERROR,
        ),
    ],
)
def test_process_storage_failure(
    orchestrator,
    source_file,
    processing_context,
    error,
    retryable,
    category,
    error_code,
):
    context, claim, archive_path = processing_context

    orchestrator.storage.store.side_effect = error

    result = orchestrator.process_file(
        context,
        source_file,
    )

    assert result == FileProcessingOutcome.FAILED
    assert context.failed_count == 1
    assert archive_path.exists()

    saved_claim, completion = orchestrator.repository.finish_attempt.call_args.args

    assert saved_claim == claim
    assert completion.outcome == AttemptOutcome.STORAGE_FAILED
    assert completion.retryable == retryable
    assert completion.http_status == error.http_status
    assert completion.error_category == category.value
    assert completion.error_code == error_code.value
    assert completion.failure_number == 1

    if retryable:
        assert completion.retry_reason == RetryReason.RETRY_SCHEDULED
        assert completion.retry_delay_seconds == 60.0
        assert completion.next_retry_at is not None
        assert completion.file_status == PersistentFileStatus.RETRY_PENDING

    else:
        assert completion.retry_reason == RetryReason.NON_RETRYABLE_ERROR
        assert completion.retry_delay_seconds is None
        assert completion.next_retry_at is None
        assert completion.file_status == PersistentFileStatus.FAILED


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


@pytest.fixture
def attempt_heartbeat(orchestrator, monkeypatch):
    worker = MagicMock(spec=HeartbeatWorker)

    worker.__enter__.return_value = worker
    worker.__exit__.return_value = None

    monkeypatch.setattr(
        orchestrator,
        "_create_attempt_heartbeat",
        Mock(return_value=worker),
    )

    return worker


def test_attempt_heartbeat_stops_before_finalization(
    orchestrator,
    source_file,
    processing_context,
    attempt_heartbeat,
):
    context, claim, _ = processing_context

    def finish_attempt(saved_claim, completion):
        attempt_heartbeat.__exit__.assert_called_once()

        assert saved_claim == claim
        assert completion.outcome == AttemptOutcome.STORED

    orchestrator.repository.finish_attempt.side_effect = finish_attempt

    result = orchestrator.process_file(
        context,
        source_file,
    )

    assert result == FileProcessingOutcome.STORED

    attempt_heartbeat.__enter__.assert_called_once()
    attempt_heartbeat.__exit__.assert_called_once()


def test_attempt_heartbeat_lost_during_download(
    orchestrator,
    source_file,
    processing_context,
    attempt_heartbeat,
):
    context, _, archive_path = processing_context

    def download(*args, **kwargs):
        attempt_heartbeat.check.side_effect = LeaseLostError("File lease lost")

        return archive_path

    orchestrator.collector.download.side_effect = download

    with pytest.raises(LeaseLostError):
        orchestrator.process_file(
            context,
            source_file,
        )

    orchestrator.storage.store.assert_not_called()
    orchestrator.repository.finish_attempt.assert_not_called()

    attempt_heartbeat.__exit__.assert_called_once()

    assert context.processed_count == 0
    assert archive_path.exists()


def test_attempt_heartbeat_lost_during_upload(
    orchestrator,
    source_file,
    processing_context,
    attempt_heartbeat,
):
    context, _, archive_path = processing_context

    def store(*args, **kwargs):
        attempt_heartbeat.check.side_effect = LeaseLostError("File lease lost")

        return True

    orchestrator.storage.store.side_effect = store

    with pytest.raises(LeaseLostError):
        orchestrator.process_file(
            context,
            source_file,
        )

    orchestrator.storage.store.assert_called_once()
    orchestrator.repository.finish_attempt.assert_not_called()

    assert context.processed_count == 0
    assert archive_path.exists()


def test_attempt_heartbeat_renewal_error(
    orchestrator,
    source_file,
    processing_context,
    attempt_heartbeat,
):
    context, _, _ = processing_context

    attempt_heartbeat.check.side_effect = HeartbeatRenewalError("Database unavailable")

    with pytest.raises(HeartbeatRenewalError):
        orchestrator.process_file(
            context,
            source_file,
        )

    orchestrator.collector.download.assert_not_called()
    orchestrator.storage.store.assert_not_called()
    orchestrator.repository.finish_attempt.assert_not_called()

    assert context.processed_count == 0


def test_attempt_heartbeat_shutdown_failure(
    orchestrator,
    source_file,
    processing_context,
    attempt_heartbeat,
):
    context, _, archive_path = processing_context

    attempt_heartbeat.__exit__.side_effect = HeartbeatShutdownError("Shutdown timed out")

    with pytest.raises(HeartbeatShutdownError):
        orchestrator.process_file(
            context,
            source_file,
        )

    orchestrator.storage.store.assert_called_once()
    orchestrator.repository.finish_attempt.assert_not_called()

    assert context.processed_count == 0
    assert archive_path.exists()


def test_run_heartbeat_lost_before_claim(
    orchestrator,
    source_file,
    processing_context,
):
    context, _, _ = processing_context

    run_heartbeat = Mock(spec=HeartbeatWorker)

    run_heartbeat.check.side_effect = LeaseLostError("Run lease lost")

    with pytest.raises(LeaseLostError):
        orchestrator.process_file(
            context,
            source_file,
            run_heartbeat=run_heartbeat,
        )

    orchestrator.repository.claim_file.assert_not_called()
    orchestrator.collector.download.assert_not_called()

    assert context.processed_count == 0


def test_run_heartbeat_lost_during_download(
    orchestrator,
    source_file,
    processing_context,
    attempt_heartbeat,
):
    context, _, archive_path = processing_context

    run_heartbeat = Mock(spec=HeartbeatWorker)

    def download(*args, **kwargs):
        run_heartbeat.check.side_effect = LeaseLostError("Run lease lost")

        return archive_path

    orchestrator.collector.download.side_effect = download

    with pytest.raises(LeaseLostError):
        orchestrator.process_file(
            context,
            source_file,
            run_heartbeat=run_heartbeat,
        )

    orchestrator.storage.store.assert_not_called()
    orchestrator.repository.finish_attempt.assert_not_called()

    attempt_heartbeat.__exit__.assert_called_once()

    assert context.processed_count == 0


def test_real_heartbeat_during_download(
    orchestrator,
    source_file,
    processing_context,
    monkeypatch,
):
    context, claim, archive_path = processing_context

    download_started = Event()
    heartbeat_renewed = Event()

    def renew():
        if download_started.is_set():
            heartbeat_renewed.set()

        return True

    worker = HeartbeatWorker(
        name="test-attempt",
        renew=renew,
        interval_seconds=0.01,
    )

    monkeypatch.setattr(
        orchestrator,
        "_create_attempt_heartbeat",
        Mock(return_value=worker),
    )

    def download(*args, **kwargs):
        download_started.set()

        assert heartbeat_renewed.wait(timeout=3)

        return archive_path

    orchestrator.collector.download.side_effect = download

    def finish_attempt(saved_claim, completion):
        assert not worker.is_running
        assert saved_claim == claim

    orchestrator.repository.finish_attempt.side_effect = finish_attempt

    result = orchestrator.process_file(
        context,
        source_file,
    )

    assert result == FileProcessingOutcome.STORED
    assert heartbeat_renewed.is_set()
    assert not worker.is_running
    assert not worker.failed


@pytest.fixture
def run_heartbeat(orchestrator, monkeypatch):
    worker = MagicMock(spec=HeartbeatWorker)

    worker.__enter__.return_value = worker
    worker.__exit__.return_value = None

    monkeypatch.setattr(
        orchestrator,
        "_create_run_heartbeat",
        Mock(return_value=worker),
    )

    return worker


def test_run_completed(
    orchestrator,
    batch,
    processing_context,
    run_heartbeat,
):
    context, claim, archive_path = processing_context

    complete_batch = batch.model_copy(
        update={
            "expected_datasets": {
                DatasetType.EVENTS,
            },
        },
    )

    orchestrator.collector.discover_latest.return_value = [
        complete_batch,
    ]

    orchestrator.repository.reset_mock()

    result = orchestrator.run()

    assert result == 0

    run_heartbeat.__enter__.assert_called_once()
    run_heartbeat.__exit__.assert_called_once()

    orchestrator.repository.finish_attempt.assert_called_once()

    orchestrator.repository.finish_run.assert_called_once_with(
        context.run_id,
        status=RunStatus.COMPLETED,
        discovered_count=1,
        stored_count=1,
        skipped_count=0,
        failed_count=0,
        error_message=None,
    )

    assert not archive_path.exists()


def test_run_partial_manifest(
    orchestrator,
    batch,
    processing_context,
    run_heartbeat,
):
    orchestrator.collector.discover_latest.return_value = [
        batch,
    ]

    result = orchestrator.run()

    assert result == 1

    kwargs = orchestrator.repository.finish_run.call_args.kwargs

    assert kwargs["status"] == RunStatus.PARTIAL
    assert kwargs["discovered_count"] == 1
    assert kwargs["stored_count"] == 1
    assert kwargs["failed_count"] == 0


def test_run_discovery_failure(
    orchestrator,
    run_heartbeat,
):
    orchestrator.collector.discover_latest.side_effect = DiscoveryError("Manifest unavailable")

    result = orchestrator.run()

    assert result == 1

    orchestrator.repository.claim_file.assert_not_called()

    orchestrator.repository.finish_run.assert_called_once_with(
        orchestrator.repository.create_run.return_value,
        status=RunStatus.FAILED,
        discovered_count=0,
        stored_count=0,
        skipped_count=0,
        failed_count=0,
        error_message="Manifest unavailable",
    )

    run_heartbeat.__exit__.assert_called_once()


def test_run_empty_discovery(
    orchestrator,
    run_heartbeat,
):
    orchestrator.collector.discover_latest.return_value = []

    assert orchestrator.run() == 1

    orchestrator.repository.claim_file.assert_not_called()

    kwargs = orchestrator.repository.finish_run.call_args.kwargs

    assert kwargs["status"] == RunStatus.FAILED
    assert kwargs["discovered_count"] == 0


def test_run_heartbeat_stops_before_finalization(
    orchestrator,
    run_heartbeat,
):
    orchestrator.collector.discover_latest.return_value = []

    def finish_run(*args, **kwargs):
        run_heartbeat.__exit__.assert_called_once()

    orchestrator.repository.finish_run.side_effect = finish_run

    assert orchestrator.run() == 1

    orchestrator.repository.finish_run.assert_called_once()


def test_run_lease_lost_during_discovery(
    orchestrator,
    batch,
    run_heartbeat,
):
    def discover_latest():
        run_heartbeat.check.side_effect = LeaseLostError("Run lease lost")

        return [batch]

    orchestrator.collector.discover_latest.side_effect = discover_latest

    with pytest.raises(LeaseLostError):
        orchestrator.run()

    orchestrator.repository.register_publication.assert_not_called()
    orchestrator.repository.register_file.assert_not_called()
    orchestrator.repository.claim_file.assert_not_called()
    orchestrator.repository.finish_run.assert_not_called()

    run_heartbeat.__exit__.assert_called_once()


def test_run_lease_lost_during_registration(
    orchestrator,
    batch,
    run_heartbeat,
):
    orchestrator.collector.discover_latest.return_value = [
        batch,
    ]

    def register_publication(*args, **kwargs):
        run_heartbeat.check.side_effect = LeaseLostError("Run lease lost")

    orchestrator.repository.register_publication.side_effect = register_publication

    with pytest.raises(LeaseLostError):
        orchestrator.run()

    orchestrator.repository.register_publication.assert_called_once()
    orchestrator.repository.register_file.assert_not_called()
    orchestrator.repository.claim_file.assert_not_called()
    orchestrator.repository.finish_run.assert_not_called()


def test_run_lease_lost_during_processing(
    orchestrator,
    batch,
    processing_context,
    run_heartbeat,
):
    _, _, archive_path = processing_context

    orchestrator.collector.discover_latest.return_value = [
        batch,
    ]

    def download(*args, **kwargs):
        run_heartbeat.check.side_effect = LeaseLostError("Run lease lost")

        return archive_path

    orchestrator.collector.download.side_effect = download

    with pytest.raises(LeaseLostError):
        orchestrator.run()

    orchestrator.storage.store.assert_not_called()
    orchestrator.repository.finish_attempt.assert_not_called()
    orchestrator.repository.finish_run.assert_not_called()

    run_heartbeat.__exit__.assert_called_once()

    assert archive_path.exists()


def test_run_heartbeat_shutdown_failure(
    orchestrator,
    run_heartbeat,
):
    orchestrator.collector.discover_latest.return_value = []

    run_heartbeat.__exit__.side_effect = HeartbeatShutdownError("Shutdown timed out")

    with pytest.raises(HeartbeatShutdownError):
        orchestrator.run()

    orchestrator.repository.finish_run.assert_not_called()


def test_run_repository_failure(
    orchestrator,
    batch,
    run_heartbeat,
):
    orchestrator.collector.discover_latest.return_value = [
        batch,
    ]

    orchestrator.repository.register_file.side_effect = RuntimeError("Database unavailable")

    with pytest.raises(
        RuntimeError,
        match="Database unavailable",
    ):
        orchestrator.run()

    orchestrator.repository.claim_file.assert_not_called()
    orchestrator.repository.finish_run.assert_not_called()

    run_heartbeat.__exit__.assert_called_once()


def test_run_finalization_failure(
    orchestrator,
    run_heartbeat,
):
    orchestrator.collector.discover_latest.return_value = []

    orchestrator.repository.finish_run.side_effect = RuntimeError("Database unavailable")

    with pytest.raises(
        RuntimeError,
        match="Database unavailable",
    ):
        orchestrator.run()

    run_heartbeat.__exit__.assert_called_once()

    orchestrator.repository.finish_run.assert_called_once()


def test_run_and_attempt_heartbeats_during_download(
    orchestrator,
    batch,
    processing_context,
    monkeypatch,
):
    _, _, archive_path = processing_context

    orchestrator.collector.discover_latest.return_value = [
        batch,
    ]

    download_started = Event()
    run_renewed = Event()
    attempt_renewed = Event()

    def renew_run():
        if download_started.is_set():
            run_renewed.set()

        return True

    def renew_attempt():
        if download_started.is_set():
            attempt_renewed.set()

        return True

    run_worker = HeartbeatWorker(
        name="test-run",
        renew=renew_run,
        interval_seconds=0.01,
    )

    attempt_worker = HeartbeatWorker(
        name="test-attempt",
        renew=renew_attempt,
        interval_seconds=0.01,
    )

    monkeypatch.setattr(
        orchestrator,
        "_create_run_heartbeat",
        Mock(return_value=run_worker),
    )

    monkeypatch.setattr(
        orchestrator,
        "_create_attempt_heartbeat",
        Mock(return_value=attempt_worker),
    )

    def download(*args, **kwargs):
        download_started.set()

        assert run_renewed.wait(timeout=3)
        assert attempt_renewed.wait(timeout=3)

        return archive_path

    orchestrator.collector.download.side_effect = download

    def finish_attempt(*args, **kwargs):
        assert run_worker.is_running
        assert not attempt_worker.is_running

    def finish_run(*args, **kwargs):
        assert not run_worker.is_running
        assert not attempt_worker.is_running

    orchestrator.repository.finish_attempt.side_effect = finish_attempt

    orchestrator.repository.finish_run.side_effect = finish_run

    result = orchestrator.run()

    # The fixture contains an incomplete publication.
    assert result == 1

    assert run_renewed.is_set()
    assert attempt_renewed.is_set()

    assert not run_worker.is_running
    assert not attempt_worker.is_running

    assert not run_worker.failed
    assert not attempt_worker.failed

    orchestrator.repository.finish_attempt.assert_called_once()
    orchestrator.repository.finish_run.assert_called_once()


def test_prepare_work_queue_manifest_only(
    orchestrator,
    batch,
):
    context = orchestrator.start_run()

    files = orchestrator.prepare_work_queue(
        context,
        [batch],
    )

    assert files == batch.files
    assert context.discovered_count == len(batch.files)

    orchestrator.repository.list_pending_files.assert_called_once_with(
        source=orchestrator.source,
        target_id=context.target_id,
        limit=orchestrator.settings.backlog_batch_size,
    )


def test_prepare_work_queue_backlog_only(
    orchestrator,
    source_file,
):
    context = orchestrator.start_run()

    orchestrator.repository.list_pending_files.return_value = [source_file]

    files = orchestrator.prepare_work_queue(
        context,
        [],
    )

    assert files == [source_file]
    assert context.discovered_count == 1


def test_prepare_work_queue_deduplicates_files(
    orchestrator,
    batch,
    source_file,
):
    context = orchestrator.start_run()

    orchestrator.repository.list_pending_files.return_value = [source_file]

    files = orchestrator.prepare_work_queue(
        context,
        [batch],
    )

    assert files == [source_file]
    assert context.discovered_count == 1


def test_prepare_work_queue_preserves_missing_count(
    orchestrator,
    batch,
):
    context = orchestrator.start_run()
    context.missing_count = 2

    orchestrator.prepare_work_queue(
        context,
        [batch],
    )

    assert context.missing_count == 2


def test_prepare_work_queue_repository_failure(
    orchestrator,
):
    context = orchestrator.start_run()

    orchestrator.repository.list_pending_files.side_effect = RepositoryError("Database unavailable")

    with pytest.raises(
        RepositoryError,
        match="Database unavailable",
    ):
        orchestrator.prepare_work_queue(
            context,
            [],
        )

    assert context.processed_count == 0


def test_prepare_work_queue_after_processing(
    orchestrator,
):
    context = orchestrator.start_run()
    context.discovered_count = 1

    context.record_outcome(FileProcessingOutcome.STORED)

    with pytest.raises(
        ValueError,
        match="after processing has started",
    ):
        orchestrator.prepare_work_queue(
            context,
            [],
        )


def test_run_processes_backlog(
    orchestrator,
    source_file,
):
    orchestrator.collector.discover_latest.return_value = []

    orchestrator.repository.list_pending_files.return_value = [source_file]

    orchestrator.repository.claim_file.return_value = None

    orchestrator.repository.get_file_status.return_value = PersistentFileStatus.STORED

    orchestrator.storage.exists.return_value = True

    assert orchestrator.run() == 0

    orchestrator.repository.claim_file.assert_called_once()

    kwargs = orchestrator.repository.finish_run.call_args.kwargs

    assert kwargs["status"] == RunStatus.COMPLETED
    assert kwargs["discovered_count"] == 1
    assert kwargs["skipped_count"] == 1


def test_run_processes_backlog_after_discovery_failure(
    orchestrator,
    source_file,
):
    orchestrator.collector.discover_latest.side_effect = DiscoveryError("Manifest unavailable")

    orchestrator.repository.list_pending_files.return_value = [source_file]

    orchestrator.repository.claim_file.return_value = None

    orchestrator.repository.get_file_status.return_value = PersistentFileStatus.STORED

    orchestrator.storage.exists.return_value = True

    assert orchestrator.run() == 1

    kwargs = orchestrator.repository.finish_run.call_args.kwargs

    assert kwargs["status"] == RunStatus.PARTIAL
    assert kwargs["discovered_count"] == 1
    assert kwargs["skipped_count"] == 1
    assert kwargs["error_message"] is not None


def test_run_deduplicates_manifest_and_backlog(
    orchestrator,
    batch,
    source_file,
):
    orchestrator.collector.discover_latest.return_value = [batch]

    orchestrator.repository.list_pending_files.return_value = [source_file]

    orchestrator.repository.claim_file.return_value = None

    orchestrator.repository.get_file_status.return_value = PersistentFileStatus.STORED

    orchestrator.storage.exists.return_value = True

    orchestrator.run()

    orchestrator.repository.claim_file.assert_called_once()

    kwargs = orchestrator.repository.finish_run.call_args.kwargs

    assert kwargs["discovered_count"] == 1
    assert kwargs["skipped_count"] == 1


@pytest.mark.parametrize(
    ("attempt_number", "previous_failure_count", "expected_delay"),
    [
        (1, 0, 60.0),
        (2, 1, 120.0),
        (3, 2, 240.0),
        (5, 4, 960.0),
        (8, 2, 240.0),
        (15, 0, 60.0),
        (20, 8, 3600.0),
    ],
)
def test_retry_uses_persistent_failure_count(
    orchestrator,
    source_file,
    processing_context,
    attempt_number,
    previous_failure_count,
    expected_delay,
):
    context, original_claim, _ = processing_context

    claim = AttemptClaim.model_validate(
        {
            **original_claim.model_dump(),
            "attempt_number": attempt_number,
            "previous_failure_count": previous_failure_count,
        }
    )

    orchestrator.repository.claim_file.return_value = claim

    orchestrator.collector.download.side_effect = DownloadError(
        "Source unavailable",
        retryable=True,
        http_status=404,
    )

    result = orchestrator.process_file(
        context,
        source_file,
    )

    assert result == FileProcessingOutcome.FAILED

    saved_claim, completion = orchestrator.repository.finish_attempt.call_args.args

    assert saved_claim == claim
    assert completion.failure_number == previous_failure_count + 1
    assert completion.retryable is True
    assert completion.retry_delay_seconds == expected_delay
    assert completion.retry_reason == RetryReason.RETRY_SCHEDULED
    assert completion.file_status == PersistentFileStatus.RETRY_PENDING


@pytest.mark.parametrize(
    "failure_stage",
    ["download", "storage"],
)
def test_retry_budget_exhaustion(
    orchestrator,
    source_file,
    processing_context,
    failure_stage,
):
    context, original_claim, archive_path = processing_context

    max_failures = orchestrator.settings.retry_max_failures

    claim = AttemptClaim.model_validate(
        {
            **original_claim.model_dump(),
            "attempt_number": max_failures + 5,
            "previous_failure_count": max_failures - 1,
        }
    )

    orchestrator.repository.claim_file.return_value = claim

    if failure_stage == "download":
        orchestrator.collector.download.side_effect = DownloadError(
            "Source unavailable",
            retryable=True,
            http_status=404,
        )

        expected_outcome = AttemptOutcome.DOWNLOAD_FAILED

    else:
        orchestrator.storage.store.side_effect = StorageError(
            "Storage unavailable",
            http_status=503,
            provider_code="ServiceUnavailable",
        )

        expected_outcome = AttemptOutcome.STORAGE_FAILED

    result = orchestrator.process_file(
        context,
        source_file,
    )

    assert result == FileProcessingOutcome.FAILED
    assert context.failed_count == 1

    completion = orchestrator.repository.finish_attempt.call_args.args[1]

    assert completion.outcome == expected_outcome
    assert completion.failure_number == max_failures
    assert completion.retryable is False
    assert completion.retry_reason == RetryReason.RETRY_BUDGET_EXHAUSTED
    assert completion.retry_delay_seconds is None
    assert completion.next_retry_at is None
    assert completion.file_status == PersistentFileStatus.FAILED

    if failure_stage == "storage":
        assert archive_path.exists()


@pytest.mark.parametrize(
    ("http_status", "legacy_retryable", "expected_retryable"),
    [
        (404, False, True),
        (403, True, False),
        (429, False, True),
    ],
)
def test_classifier_controls_retry_eligibility(
    orchestrator,
    source_file,
    processing_context,
    http_status,
    legacy_retryable,
    expected_retryable,
):
    context, _, _ = processing_context

    orchestrator.collector.download.side_effect = DownloadError(
        "Download failed",
        retryable=legacy_retryable,
        http_status=http_status,
    )

    orchestrator.process_file(
        context,
        source_file,
    )

    completion = orchestrator.repository.finish_attempt.call_args.args[1]

    assert completion.retryable == expected_retryable


def test_storage_inspection_failure_is_classified(
    orchestrator,
    source_file,
    processing_context,
):
    context, _, _ = processing_context

    orchestrator.storage.exists.side_effect = StorageError(
        "Storage unavailable",
        http_status=503,
        provider_code="ServiceUnavailable",
    )

    result = orchestrator.process_file(
        context,
        source_file,
    )

    assert result == FileProcessingOutcome.FAILED

    completion = orchestrator.repository.finish_attempt.call_args.args[1]

    assert completion.outcome == AttemptOutcome.STORAGE_FAILED
    assert completion.error_code == ErrorCode.STORAGE_UNAVAILABLE
    assert completion.retry_reason == RetryReason.RETRY_SCHEDULED
    assert completion.retryable is True
    assert completion.failure_number == 1

    orchestrator.collector.download.assert_not_called()
    orchestrator.storage.store.assert_not_called()


def test_retry_delay_is_independent_of_lease_recovery(
    orchestrator,
    source_file,
    processing_context,
):
    context, _, _ = processing_context

    orchestrator.settings.lease_recovery_delay_seconds = 5

    orchestrator.collector.download.side_effect = DownloadError(
        "Source unavailable",
        retryable=True,
        http_status=404,
    )

    orchestrator.process_file(
        context,
        source_file,
    )

    completion = orchestrator.repository.finish_attempt.call_args.args[1]

    assert completion.retry_delay_seconds == 60.0
    assert completion.retry_reason == RetryReason.RETRY_SCHEDULED


def test_orchestrator_accepts_custom_retry_dependencies(
    orchestrator,
):
    classifier = Mock()
    policy = Mock(spec=RetryPolicy)

    custom_orchestrator = IngestionOrchestrator(
        collector=orchestrator.collector,
        storage=orchestrator.storage,
        repository=orchestrator.repository,
        settings=orchestrator.settings,
        target=orchestrator.target,
        error_classifier=classifier,
        retry_policy=policy,
    )

    assert custom_orchestrator.error_classifier is classifier
    assert custom_orchestrator.retry_policy is policy


# Cache-aware retry integration


CACHE_TEST_NOW = datetime(2026, 12, 16, 14, 0, tzinfo=UTC)


@pytest.fixture
def frozen_retry_clock(monkeypatch):
    class FrozenDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            if tz is None:
                return CACHE_TEST_NOW.replace(tzinfo=None)

            return CACHE_TEST_NOW.astimezone(tz)

    monkeypatch.setattr(
        "services.ingestion.orchestration.orchestrator.datetime",
        FrozenDatetime,
    )

    return CACHE_TEST_NOW


def make_cache_observation(
    *,
    age=600,
    max_age=3600,
    elapsed=0,
):
    cache_info = parse_http_cache(
        {
            "Cache-Control": f"public, max-age={max_age}",
            "Age": str(age),
        },
        received_at=(CACHE_TEST_NOW - timedelta(seconds=elapsed)),
    )

    assert cache_info is not None

    return cache_info


def assert_no_cache_observation(completion):
    assert completion.cache_expires_at is None
    assert completion.cache_age_seconds is None
    assert completion.cache_freshness_lifetime_seconds is None
    assert completion.cache_freshness_source is None


def assert_cache_observation(completion, cache_info):
    assert completion.cache_expires_at == cache_info.expires_at
    assert completion.cache_age_seconds == cache_info.age_seconds

    assert completion.cache_freshness_lifetime_seconds == cache_info.freshness_lifetime_seconds

    assert completion.cache_freshness_source == cache_info.source.value


@pytest.mark.parametrize(
    (
        "age",
        "elapsed",
        "failure_number",
        "expected_backoff",
        "expected_cache_delay",
        "expected_final_delay",
        "expected_cache_applied",
    ),
    [
        (600, 0, 1, 60.0, 3030.0, 3030.0, True),
        (3500, 0, 3, 240.0, 130.0, 240.0, False),
        (3570, 0, 1, 60.0, 60.0, 60.0, False),
        (3600, 0, 1, 60.0, None, 60.0, False),
        (4000, 0, 1, 60.0, None, 60.0, False),
        (600, 3000, 1, 60.0, None, 60.0, False),
        (600, 120, 1, 60.0, 2910.0, 2910.0, True),
    ],
    ids=[
        "cache-dominant",
        "backoff-dominant",
        "equal-delays",
        "cache-expired-at-reception",
        "cache-stale-at-reception",
        "cache-expired-before-decision",
        "elapsed-time-subtracted",
    ],
)
def test_process_cache_aware_download_failure(
    orchestrator,
    source_file,
    processing_context,
    attempt_heartbeat,
    frozen_retry_clock,
    age,
    elapsed,
    failure_number,
    expected_backoff,
    expected_cache_delay,
    expected_final_delay,
    expected_cache_applied,
):
    context, original_claim, _ = processing_context

    claim = AttemptClaim.model_validate(
        {
            **original_claim.model_dump(),
            "attempt_number": failure_number,
            "previous_failure_count": failure_number - 1,
        }
    )

    orchestrator.repository.claim_file.return_value = claim

    cache_info = make_cache_observation(
        age=age,
        elapsed=elapsed,
    )

    orchestrator.collector.download.side_effect = DownloadError(
        "HTTP 404",
        http_status=404,
        cache_info=cache_info,
    )

    result = orchestrator.process_file(
        context,
        source_file,
    )

    assert result == FileProcessingOutcome.FAILED
    assert context.failed_count == 1
    assert context.processed_count == 1

    orchestrator.repository.finish_attempt.assert_called_once()

    saved_claim, completion = orchestrator.repository.finish_attempt.call_args.args

    assert saved_claim == claim

    assert completion.outcome == AttemptOutcome.DOWNLOAD_FAILED
    assert completion.http_status == 404
    assert completion.error_code == ErrorCode.SOURCE_NOT_FOUND
    assert completion.error_category == ErrorCategory.SOURCE_AVAILABILITY
    assert completion.failure_number == failure_number

    assert completion.retryable is True
    assert completion.retry_reason == RetryReason.RETRY_SCHEDULED

    assert completion.retry_backoff_seconds == expected_backoff
    assert completion.retry_cache_delay_seconds == expected_cache_delay
    assert completion.retry_delay_seconds == expected_final_delay

    assert completion.cache_applied is expected_cache_applied

    assert completion.next_retry_at == (
        frozen_retry_clock + timedelta(seconds=expected_final_delay)
    )

    assert completion.file_status == PersistentFileStatus.RETRY_PENDING

    assert_cache_observation(completion, cache_info)

    orchestrator.storage.store.assert_not_called()


def test_disabled_cache_policy_preserves_observation(
    orchestrator,
    source_file,
    processing_context,
    attempt_heartbeat,
    frozen_retry_clock,
):
    context, _, _ = processing_context

    orchestrator.settings.retry_cache_aware_enabled = False

    orchestrator.retry_policy = RetryPolicy(orchestrator.settings)

    cache_info = make_cache_observation()

    orchestrator.collector.download.side_effect = DownloadError(
        "HTTP 404",
        http_status=404,
        cache_info=cache_info,
    )

    result = orchestrator.process_file(
        context,
        source_file,
    )

    assert result == FileProcessingOutcome.FAILED

    completion = orchestrator.repository.finish_attempt.call_args.args[1]

    assert completion.retryable is True
    assert completion.retry_backoff_seconds == 60.0
    assert completion.retry_cache_delay_seconds is None
    assert completion.retry_delay_seconds == 60.0
    assert completion.cache_applied is False

    assert completion.next_retry_at == (frozen_retry_clock + timedelta(seconds=60))

    assert_cache_observation(completion, cache_info)


def test_exhausted_retry_budget_preserves_cache_observation(
    orchestrator,
    source_file,
    processing_context,
    attempt_heartbeat,
    frozen_retry_clock,
):
    context, original_claim, _ = processing_context

    claim = AttemptClaim.model_validate(
        {
            **original_claim.model_dump(),
            "attempt_number": 15,
            "previous_failure_count": 9,
        }
    )

    orchestrator.repository.claim_file.return_value = claim

    cache_info = make_cache_observation()

    orchestrator.collector.download.side_effect = DownloadError(
        "HTTP 404",
        http_status=404,
        cache_info=cache_info,
    )

    result = orchestrator.process_file(
        context,
        source_file,
    )

    assert result == FileProcessingOutcome.FAILED

    completion = orchestrator.repository.finish_attempt.call_args.args[1]

    assert completion.failure_number == 10
    assert completion.retryable is False
    assert completion.retry_reason == RetryReason.RETRY_BUDGET_EXHAUSTED

    assert completion.retry_backoff_seconds is None
    assert completion.retry_cache_delay_seconds is None
    assert completion.retry_delay_seconds is None
    assert completion.next_retry_at is None

    assert completion.cache_applied is False
    assert completion.file_status == PersistentFileStatus.FAILED

    assert_cache_observation(completion, cache_info)


@pytest.mark.parametrize(
    ("http_status", "with_cache", "expected_backoff"),
    [
        (404, False, 60.0),
        (408, True, 60.0),
        (429, True, 60.0),
        (503, True, 60.0),
        (400, True, None),
        (403, True, None),
    ],
)
def test_download_failure_without_persistable_cache(
    orchestrator,
    source_file,
    processing_context,
    attempt_heartbeat,
    frozen_retry_clock,
    http_status,
    with_cache,
    expected_backoff,
):
    context, _, _ = processing_context

    cache_info = make_cache_observation() if with_cache else None

    orchestrator.collector.download.side_effect = DownloadError(
        f"HTTP {http_status}",
        http_status=http_status,
        cache_info=cache_info,
    )

    result = orchestrator.process_file(
        context,
        source_file,
    )

    assert result == FileProcessingOutcome.FAILED

    completion = orchestrator.repository.finish_attempt.call_args.args[1]

    assert completion.outcome == AttemptOutcome.DOWNLOAD_FAILED
    assert completion.http_status == http_status

    assert completion.retry_backoff_seconds == expected_backoff
    assert completion.retry_delay_seconds == expected_backoff
    assert completion.retry_cache_delay_seconds is None
    assert completion.cache_applied is False

    assert_no_cache_observation(completion)

    if expected_backoff is not None:
        assert completion.retryable is True
        assert completion.retry_reason == RetryReason.RETRY_SCHEDULED

        assert completion.next_retry_at == (
            frozen_retry_clock + timedelta(seconds=expected_backoff)
        )

        assert completion.file_status == PersistentFileStatus.RETRY_PENDING

    else:
        assert completion.retryable is False
        assert completion.retry_reason == RetryReason.NON_RETRYABLE_ERROR
        assert completion.next_retry_at is None
        assert completion.file_status == PersistentFileStatus.FAILED


@pytest.mark.parametrize(
    ("error", "expected_backoff"),
    [
        (
            StorageError(
                "Storage unavailable",
                http_status=503,
                provider_code="ServiceUnavailable",
            ),
            60.0,
        ),
        (
            StorageError(
                "Access denied",
                http_status=403,
                provider_code="AccessDenied",
            ),
            None,
        ),
        (
            StorageConflictError("Object conflict"),
            None,
        ),
    ],
)
def test_storage_failure_has_no_http_cache_observation(
    orchestrator,
    source_file,
    processing_context,
    attempt_heartbeat,
    frozen_retry_clock,
    error,
    expected_backoff,
):
    context, _, archive_path = processing_context

    orchestrator.storage.store.side_effect = error

    result = orchestrator.process_file(
        context,
        source_file,
    )

    assert result == FileProcessingOutcome.FAILED
    assert archive_path.exists()

    completion = orchestrator.repository.finish_attempt.call_args.args[1]

    assert completion.outcome == AttemptOutcome.STORAGE_FAILED

    assert completion.retry_backoff_seconds == expected_backoff
    assert completion.retry_delay_seconds == expected_backoff
    assert completion.retry_cache_delay_seconds is None
    assert completion.cache_applied is False

    assert_no_cache_observation(completion)

    if expected_backoff is not None:
        assert completion.retryable is True

        assert completion.next_retry_at == (
            frozen_retry_clock + timedelta(seconds=expected_backoff)
        )

        assert completion.file_status == PersistentFileStatus.RETRY_PENDING

    else:
        assert completion.retryable is False
        assert completion.next_retry_at is None
        assert completion.file_status == PersistentFileStatus.FAILED


@pytest.mark.parametrize(
    ("age", "expected_cache_applied", "expected_cache_delay"),
    [
        (600, True, 3030.0),
        (3599, False, 31.0),
        (3600, False, None),
    ],
)
def test_cache_aware_failure_logging(
    orchestrator,
    source_file,
    processing_context,
    attempt_heartbeat,
    frozen_retry_clock,
    caplog,
    age,
    expected_cache_applied,
    expected_cache_delay,
):
    context, claim, _ = processing_context

    cache_info = make_cache_observation(age=age)

    orchestrator.collector.download.side_effect = DownloadError(
        "HTTP 404",
        http_status=404,
        cache_info=cache_info,
    )

    caplog.clear()

    def finish_attempt(saved_claim, completion):
        assert saved_claim == claim
        assert "Attempt failure persisted:" not in caplog.text

    orchestrator.repository.finish_attempt.side_effect = finish_attempt

    result = orchestrator.process_file(
        context,
        source_file,
    )

    assert result == FileProcessingOutcome.FAILED

    records = [
        record.getMessage()
        for record in caplog.records
        if record.getMessage().startswith("Attempt failure persisted:")
    ]

    assert len(records) == 1

    message = records[0]

    expected_final_delay = max(
        60.0,
        expected_cache_delay or 0.0,
    )

    expected_next_retry = frozen_retry_clock + timedelta(seconds=expected_final_delay)

    assert f"run_id={claim.run_id}" in message
    assert f"file_id={claim.file_id}" in message

    assert "error_code=SOURCE_NOT_FOUND" in message
    assert "http_status=404" in message
    assert "retry_reason=retry_scheduled" in message

    assert "retry_backoff_seconds=60.0" in message

    assert f"retry_cache_delay_seconds={expected_cache_delay}" in message

    assert f"retry_delay_seconds={expected_final_delay}" in message

    assert f"cache_applied={expected_cache_applied}" in message
    assert f"cache_age_seconds={float(age)}" in message

    assert "cache_freshness_lifetime_seconds=3600.0" in message
    assert "cache_freshness_source=max-age" in message

    assert f"cache_expires_at={cache_info.expires_at}" in message
    assert f"next_retry_at={expected_next_retry}" in message

    assert "file_status=retry_pending" in message


def test_failed_cache_decision_persistence_is_not_logged_as_success(
    orchestrator,
    source_file,
    processing_context,
    attempt_heartbeat,
    frozen_retry_clock,
    caplog,
):
    context, _, _ = processing_context

    orchestrator.collector.download.side_effect = DownloadError(
        "HTTP 404",
        http_status=404,
        cache_info=make_cache_observation(),
    )

    orchestrator.repository.finish_attempt.side_effect = RepositoryError("Database unavailable")

    caplog.clear()

    with pytest.raises(
        RepositoryError,
        match="Database unavailable",
    ):
        orchestrator.process_file(
            context,
            source_file,
        )

    orchestrator.repository.finish_attempt.assert_called_once()

    assert context.processed_count == 0
    assert context.failed_count == 0

    assert "Attempt failure persisted:" not in caplog.text

    completion = orchestrator.repository.finish_attempt.call_args.args[1]

    assert completion.retry_cache_delay_seconds == 3030.0
    assert completion.cache_applied is True


@pytest.mark.parametrize(
    ("already_exists", "store_result", "expected_outcome"),
    [
        (False, True, AttemptOutcome.STORED),
        (True, True, AttemptOutcome.SKIPPED),
        (False, False, AttemptOutcome.SKIPPED),
    ],
    ids=[
        "new-archive",
        "existing-archive",
        "concurrent-upload",
    ],
)
def test_successful_attempt_has_no_cache_retry_metadata(
    orchestrator,
    source_file,
    processing_context,
    attempt_heartbeat,
    caplog,
    already_exists,
    store_result,
    expected_outcome,
):
    context, _, _ = processing_context

    orchestrator.storage.exists.return_value = already_exists
    orchestrator.storage.store.return_value = store_result

    caplog.clear()

    result = orchestrator.process_file(
        context,
        source_file,
    )

    assert result == FileProcessingOutcome(expected_outcome.value)

    completion = orchestrator.repository.finish_attempt.call_args.args[1]

    assert completion.outcome == expected_outcome
    assert completion.successful is True
    assert completion.retryable is False

    assert completion.retry_reason is None
    assert completion.retry_delay_seconds is None
    assert completion.retry_backoff_seconds is None
    assert completion.retry_cache_delay_seconds is None
    assert completion.next_retry_at is None

    assert completion.cache_applied is False

    assert_no_cache_observation(completion)

    assert "Attempt failure persisted:" not in caplog.text
