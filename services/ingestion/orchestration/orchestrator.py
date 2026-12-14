import logging
from datetime import UTC, datetime, timedelta
from pathlib import Path

from services.ingestion.collectors.base import BaseCollector
from services.ingestion.config import IngestionSettings
from services.ingestion.exceptions import (
    DownloadError,
    InvalidAttemptError,
    StorageConflictError,
    StorageError,
)
from services.ingestion.orchestration.context import RunContext
from services.ingestion.orchestration.outcomes import (
    FileProcessingOutcome,
)
from services.ingestion.orchestration.target import IngestionTarget
from services.ingestion.repositories.base import IngestionRepository
from services.ingestion.storage.base import StorageBackend
from shared.contracts.ingestion import DataSource, PublicationBatch, SourceFile
from shared.contracts.persistence import (
    AttemptClaim,
    AttemptCompletion,
    AttemptOutcome,
)

logger = logging.getLogger(__name__)


class IngestionOrchestrator:
    """Coordinate ingestion components and execution lifecycle."""

    def __init__(
        self,
        *,
        collector: BaseCollector,
        storage: StorageBackend,
        repository: IngestionRepository,
        settings: IngestionSettings,
        target: IngestionTarget,
        source: DataSource = DataSource.GDELT,
    ) -> None:
        self.collector = collector
        self.storage = storage
        self.repository = repository
        self.settings = settings
        self.target = target
        self.source = source

    def recover(self) -> tuple[int, int]:
        """Recover abandoned runs and expired file attempts."""

        recovered_runs = self.repository.recover_expired_runs(
            target_id=self.target.target_id,
            limit=self.settings.run_recovery_batch_size,
        )

        recovered_attempts = self.repository.recover_expired_attempts(
            target_id=self.target.target_id,
            limit=self.settings.lease_recovery_batch_size,
        )

        logger.info(
            "Recovery completed: target=%s runs=%d attempts=%d",
            self.target.target_id,
            recovered_runs,
            recovered_attempts,
        )

        return recovered_runs, recovered_attempts

    def start_run(self) -> RunContext:
        """Recover previous executions and create a new run."""

        self.recover()

        run_id = self.repository.create_run(
            source=self.source,
            target_id=self.target.target_id,
        )

        context = RunContext(
            run_id=run_id,
            target_id=self.target.target_id,
        )

        logger.info(
            "Ingestion run started: run_id=%s target=%s",
            context.run_id,
            context.target_id,
        )

        return context

    def discover(
        self,
        context: RunContext,
    ) -> list[PublicationBatch]:
        """Discover and register source publications and files."""

        if context.target_id != self.target.target_id:
            raise ValueError("Run target mismatch")

        batches = self.collector.discover_latest()

        for batch in batches:
            if batch.source != self.source:
                raise ValueError("Publication source mismatch")

        context.discovered_count = sum(len(batch.files) for batch in batches)

        context.missing_count = sum(len(batch.missing_datasets) for batch in batches)

        for batch in batches:
            self.repository.register_publication(
                source=batch.source,
                publication_timestamp=batch.publication_timestamp,
            )

            for source_file in batch.files:
                self.repository.register_file(
                    source_file,
                    target_id=self.target.target_id,
                    storage_backend=self.target.backend,
                    storage_bucket=self.target.bucket,
                )

        logger.info(
            "Discovery completed: run_id=%s publications=%d files=%d missing=%d",
            context.run_id,
            len(batches),
            context.discovered_count,
            context.missing_count,
        )

        return batches

    def finish_run(self, context: RunContext) -> int:
        """Persist the terminal execution state."""

        if context.target_id != self.target.target_id:
            raise ValueError("Run target mismatch")

        status = context.final_status()

        self.repository.finish_run(
            context.run_id,
            status=status,
            discovered_count=context.discovered_count,
            stored_count=context.stored_count,
            skipped_count=context.skipped_count,
            failed_count=context.failed_count,
            error_message=context.error_message,
        )

        logger.info(
            "Ingestion run finished: run_id=%s status=%s "
            "discovered=%d stored=%d skipped=%d failed=%d "
            "deferred=%d missing=%d",
            context.run_id,
            status.value,
            context.discovered_count,
            context.stored_count,
            context.skipped_count,
            context.failed_count,
            context.deferred_count,
            context.missing_count,
        )

        return 0 if status.value == "completed" else 1

    def _attempt_directory(
        self,
        claim: AttemptClaim,
    ) -> Path:
        """Return an isolated download directory for an attempt."""

        return self.settings.download_directory / str(claim.run_id) / str(claim.attempt_id)

    def _ensure_attempt_ownership(
        self,
        claim: AttemptClaim,
    ) -> None:
        """Verify and renew ownership before external operations."""

        if not self.repository.renew_lease(claim):
            raise InvalidAttemptError(f"Attempt ownership lost: {claim.attempt_id}")

    def _download_failure(
        self,
        error: DownloadError,
    ) -> AttemptCompletion:
        """Convert a download error into an attempt completion."""

        next_retry_at = None

        if error.retryable:
            next_retry_at = datetime.now(UTC) + timedelta(
                seconds=self.settings.lease_recovery_delay_seconds
            )

        return AttemptCompletion(
            outcome=AttemptOutcome.DOWNLOAD_FAILED,
            retryable=error.retryable,
            next_retry_at=next_retry_at,
            http_status=error.http_status,
            error_code=type(error).__name__,
            error_message=str(error) or "Download failed",
        )

    def _storage_failure(
        self,
        error: StorageError,
    ) -> AttemptCompletion:
        """Convert a storage error into an attempt completion."""

        retryable = not isinstance(
            error,
            StorageConflictError,
        )

        next_retry_at = None

        if retryable:
            next_retry_at = datetime.now(UTC) + timedelta(
                seconds=self.settings.lease_recovery_delay_seconds
            )

        return AttemptCompletion(
            outcome=AttemptOutcome.STORAGE_FAILED,
            retryable=retryable,
            next_retry_at=next_retry_at,
            error_code=type(error).__name__,
            error_message=str(error) or "Storage operation failed",
        )

    def _execute_attempt(
        self,
        source_file: SourceFile,
        claim: AttemptClaim,
    ) -> tuple[AttemptCompletion, Path | None]:
        """Download and store an archive under an active claim."""

        archive_path: Path | None = None

        try:
            self._ensure_attempt_ownership(claim)

            if self.storage.exists(source_file):
                return (
                    AttemptCompletion(
                        outcome=AttemptOutcome.SKIPPED,
                    ),
                    None,
                )

            archive_path = self.collector.download(
                source_file,
                self._attempt_directory(claim),
            )

            self._ensure_attempt_ownership(claim)

            created = self.storage.store(
                source_file,
                archive_path,
            )

            outcome = AttemptOutcome.STORED if created else AttemptOutcome.SKIPPED

            return (
                AttemptCompletion(outcome=outcome),
                archive_path,
            )

        except DownloadError as error:
            return self._download_failure(error), archive_path

        except StorageError as error:
            return self._storage_failure(error), archive_path

    def _cleanup_archive(
        self,
        archive_path: Path,
    ) -> None:
        """Remove a successfully persisted local archive."""

        if not self.settings.delete_after_upload:
            return

        try:
            archive_path.unlink(missing_ok=True)

        except OSError as error:
            logger.warning(
                "Archive cleanup failed: path=%s error=%s",
                archive_path,
                type(error).__name__,
            )

    def process_file(
        self,
        context: RunContext,
        source_file: SourceFile,
    ) -> FileProcessingOutcome:
        """Process one registered source file."""

        if context.target_id != self.target.target_id:
            raise ValueError("Run target mismatch")

        if source_file.source != self.source:
            raise ValueError("File source mismatch")

        if context.processed_count >= context.discovered_count:
            raise ValueError("No remaining discovered files")

        claim = self.repository.claim_file(
            file_id=source_file.file_id,
            target_id=context.target_id,
            run_id=context.run_id,
        )

        if claim is None:
            outcome = self._process_unclaimed_file(source_file)

            context.record_outcome(outcome)

            return outcome

        completion, archive_path = self._execute_attempt(
            source_file,
            claim,
        )

        self.repository.finish_attempt(
            claim,
            completion,
        )

        match completion.outcome:
            case AttemptOutcome.STORED:
                outcome = FileProcessingOutcome.STORED

            case AttemptOutcome.SKIPPED:
                outcome = FileProcessingOutcome.SKIPPED

            case _:
                outcome = FileProcessingOutcome.FAILED

        context.record_outcome(outcome)

        if completion.successful and archive_path is not None:
            self._cleanup_archive(archive_path)

        logger.info(
            "File processing completed: run_id=%s file_id=%s attempt_id=%d outcome=%s",
            context.run_id,
            source_file.file_id,
            claim.attempt_id,
            outcome.value,
        )

        return outcome

    def _process_unclaimed_file(
        self,
        source_file: SourceFile,
    ) -> FileProcessingOutcome:
        """Inspect an archive without acquiring a new attempt."""

        try:
            if self.storage.exists(source_file):
                return FileProcessingOutcome.SKIPPED

        except StorageError as error:
            logger.warning(
                "Unable to verify unclaimed file: file_id=%s error=%s",
                source_file.file_id,
                type(error).__name__,
            )

            return FileProcessingOutcome.FAILED

        return FileProcessingOutcome.DEFERRED
