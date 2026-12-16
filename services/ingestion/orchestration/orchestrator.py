import logging
from datetime import UTC, datetime
from pathlib import Path

from services.ingestion.collectors.base import BaseCollector
from services.ingestion.config import IngestionSettings
from services.ingestion.exceptions import (
    DiscoveryError,
    DownloadError,
    InvalidAttemptError,
    RepositoryError,
    StorageError,
)
from services.ingestion.orchestration.context import RunContext
from services.ingestion.orchestration.heartbeat import (
    HeartbeatWorker,
)
from services.ingestion.orchestration.outcomes import (
    FileProcessingOutcome,
)
from services.ingestion.orchestration.target import IngestionTarget
from services.ingestion.orchestration.work_queue import (
    build_work_queue,
)
from services.ingestion.reliability.error_classifier import (
    ErrorClassifier,
)
from services.ingestion.reliability.retry_policy import (
    RetryPolicy,
)
from services.ingestion.repositories.base import IngestionRepository
from services.ingestion.storage.base import StorageBackend
from shared.contracts.ingestion import DataSource, PublicationBatch, SourceFile
from shared.contracts.persistence import (
    AttemptClaim,
    AttemptCompletion,
    AttemptOutcome,
    PersistentFileStatus,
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
        error_classifier: ErrorClassifier | None = None,
        retry_policy: RetryPolicy | None = None,
    ) -> None:
        self.collector = collector
        self.storage = storage
        self.repository = repository
        self.settings = settings
        self.target = target
        self.source = source

        self.error_classifier = (
            error_classifier if error_classifier is not None else ErrorClassifier()
        )

        self.retry_policy = retry_policy if retry_policy is not None else RetryPolicy(settings)

    @staticmethod
    def _check_heartbeats(
        *heartbeats: HeartbeatWorker | None,
    ) -> None:
        """Raise if any associated heartbeat has failed."""

        for heartbeat in heartbeats:
            if heartbeat is not None:
                heartbeat.check()

    def run(self) -> int:
        """Execute a complete ingestion run under active leases."""

        context = self.start_run()

        run_heartbeat = self._create_run_heartbeat(context)

        try:
            with run_heartbeat:
                self._check_heartbeats(run_heartbeat)

                batches: list[PublicationBatch] = []

                try:
                    batches = self.discover(
                        context,
                        run_heartbeat=run_heartbeat,
                    )

                except DiscoveryError as error:
                    context.discovery_failed = True
                    context.error_message = str(error)

                    logger.warning(
                        "Manifest discovery failed: run_id=%s error=%s",
                        context.run_id,
                        type(error).__name__,
                    )

                run_heartbeat.check()

                work_queue = self.prepare_work_queue(
                    context,
                    batches,
                )

                run_heartbeat.check()

                for source_file in work_queue:
                    run_heartbeat.check()

                    self.process_file(
                        context,
                        source_file,
                        run_heartbeat=run_heartbeat,
                    )

                    run_heartbeat.check()

            return self.finish_run(context)

        except Exception:
            logger.exception(
                "Ingestion execution interrupted: run_id=%s target=%s",
                context.run_id,
                context.target_id,
            )

            raise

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
        *,
        run_heartbeat: HeartbeatWorker | None = None,
    ) -> list[PublicationBatch]:
        """Discover and register source publications and files."""

        if context.target_id != self.target.target_id:
            raise ValueError("Run target mismatch")

        self._check_heartbeats(run_heartbeat)

        batches = self.collector.discover_latest()

        self._check_heartbeats(run_heartbeat)

        for batch in batches:
            if batch.source != self.source:
                raise ValueError("Publication source mismatch")

        context.discovered_count = sum(len(batch.files) for batch in batches)

        context.missing_count = sum(len(batch.missing_datasets) for batch in batches)

        for batch in batches:
            self._check_heartbeats(run_heartbeat)

            self.repository.register_publication(
                source=batch.source,
                publication_timestamp=batch.publication_timestamp,
            )

            self._check_heartbeats(run_heartbeat)

            for source_file in batch.files:
                self._check_heartbeats(run_heartbeat)

                self.repository.register_file(
                    source_file,
                    target_id=self.target.target_id,
                    storage_backend=self.target.backend,
                    storage_bucket=self.target.bucket,
                )

                self._check_heartbeats(run_heartbeat)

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

    def _build_failure_completion(
        self,
        error: DownloadError | StorageError,
        claim: AttemptClaim,
    ) -> AttemptCompletion:
        """Classify a failure and preserve its retry decision and cache observation."""

        classified_error = self.error_classifier.classify(error)

        decision = self.retry_policy.evaluate(
            classified_error,
            failure_count=claim.failure_number,
            now=datetime.now(UTC),
        )

        outcome = (
            AttemptOutcome.DOWNLOAD_FAILED
            if isinstance(error, DownloadError)
            else AttemptOutcome.STORAGE_FAILED
        )

        # Cache observations are currently persisted only for
        # HTTP 404 responses received during source downloads.
        cache_info = (
            classified_error.cache_info
            if (outcome == AttemptOutcome.DOWNLOAD_FAILED and classified_error.http_status == 404)
            else None
        )

        return AttemptCompletion(
            outcome=outcome,
            retryable=decision.should_retry,
            next_retry_at=decision.next_retry_at,
            http_status=classified_error.http_status,
            error_code=classified_error.code.value,
            error_message=classified_error.message,
            error_category=classified_error.category.value,
            failure_number=decision.failure_count,
            retry_reason=decision.reason.value,
            retry_delay_seconds=decision.delay_seconds,
            retry_backoff_seconds=decision.backoff_delay_seconds,
            retry_cache_delay_seconds=decision.cache_delay_seconds,
            cache_expires_at=(cache_info.expires_at if cache_info is not None else None),
            cache_age_seconds=(cache_info.age_seconds if cache_info is not None else None),
            cache_freshness_lifetime_seconds=(
                cache_info.freshness_lifetime_seconds if cache_info is not None else None
            ),
            cache_freshness_source=(cache_info.source.value if cache_info is not None else None),
        )

    def _execute_attempt(
        self,
        source_file: SourceFile,
        claim: AttemptClaim,
        *,
        run_heartbeat: HeartbeatWorker | None = None,
        attempt_heartbeat: HeartbeatWorker | None = None,
    ) -> tuple[AttemptCompletion, Path | None]:
        """Download and store an archive under active leases."""

        archive_path: Path | None = None

        try:
            self._check_heartbeats(
                run_heartbeat,
                attempt_heartbeat,
            )

            self._ensure_attempt_ownership(claim)

            self._check_heartbeats(
                run_heartbeat,
                attempt_heartbeat,
            )

            object_exists = self.storage.exists(source_file)

            self._check_heartbeats(
                run_heartbeat,
                attempt_heartbeat,
            )

            if object_exists:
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

            self._check_heartbeats(
                run_heartbeat,
                attempt_heartbeat,
            )

            self._ensure_attempt_ownership(claim)

            self._check_heartbeats(
                run_heartbeat,
                attempt_heartbeat,
            )

            created = self.storage.store(
                source_file,
                archive_path,
            )

            self._check_heartbeats(
                run_heartbeat,
                attempt_heartbeat,
            )

            outcome = AttemptOutcome.STORED if created else AttemptOutcome.SKIPPED

            return (
                AttemptCompletion(outcome=outcome),
                archive_path,
            )

        except (DownloadError, StorageError) as error:
            self._check_heartbeats(
                run_heartbeat,
                attempt_heartbeat,
            )

            return (
                self._build_failure_completion(
                    error,
                    claim,
                ),
                archive_path,
            )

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
        *,
        run_heartbeat: HeartbeatWorker | None = None,
    ) -> FileProcessingOutcome:
        """Process one registered source file."""

        if context.target_id != self.target.target_id:
            raise ValueError("Run target mismatch")

        if source_file.source != self.source:
            raise ValueError("File source mismatch")

        if context.processed_count >= context.discovered_count:
            raise ValueError("No remaining discovered files")

        self._check_heartbeats(run_heartbeat)

        claim = self.repository.claim_file(
            file_id=source_file.file_id,
            target_id=context.target_id,
            run_id=context.run_id,
        )

        self._check_heartbeats(run_heartbeat)

        if claim is None:
            outcome = self._process_unclaimed_file(source_file)

            self._check_heartbeats(run_heartbeat)

            context.record_outcome(outcome)

            return outcome

        attempt_heartbeat = self._create_attempt_heartbeat(claim)

        with attempt_heartbeat:
            completion, archive_path = self._execute_attempt(
                source_file,
                claim,
                run_heartbeat=run_heartbeat,
                attempt_heartbeat=attempt_heartbeat,
            )

        self._check_heartbeats(
            run_heartbeat,
            attempt_heartbeat,
        )

        self.repository.finish_attempt(
            claim,
            completion,
        )

        if not completion.successful:
            self._log_failure_completion(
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
        status = self.repository.get_file_status(
            file_id=source_file.file_id,
            target_id=self.target.target_id,
        )

        if status is None:
            raise RepositoryError(f"Registered file not found: {source_file.file_id}")

        if status == PersistentFileStatus.FAILED:
            logger.warning(
                "File has permanently failed: file_id=%s",
                source_file.file_id,
            )
            return FileProcessingOutcome.FAILED

        if status != PersistentFileStatus.STORED:
            logger.info(
                "File processing deferred: file_id=%s status=%s",
                source_file.file_id,
                status.value,
            )
            return FileProcessingOutcome.DEFERRED

        try:
            exists = self.storage.exists(source_file)

        except StorageError as error:
            logger.warning(
                "Stored file verification failed: file_id=%s error=%s",
                source_file.file_id,
                type(error).__name__,
            )
            return FileProcessingOutcome.FAILED

        if not exists:
            logger.error(
                "Storage inconsistency: registered object is missing: file_id=%s object_key=%s",
                source_file.file_id,
                source_file.object_key,
            )
            return FileProcessingOutcome.FAILED

        return FileProcessingOutcome.SKIPPED

    def _create_run_heartbeat(
        self,
        context: RunContext,
    ) -> HeartbeatWorker:
        """Create a heartbeat for an active ingestion run."""

        return HeartbeatWorker(
            name=f"run-heartbeat-{context.run_id}",
            renew=lambda: self.repository.renew_run_lease(context.run_id),
            interval_seconds=(self.settings.run_lease_heartbeat_seconds),
            shutdown_timeout_seconds=(self.settings.heartbeat_shutdown_timeout_seconds),
        )

    def _create_attempt_heartbeat(
        self,
        claim: AttemptClaim,
    ) -> HeartbeatWorker:
        """Create a heartbeat for an active file attempt."""

        return HeartbeatWorker(
            name=f"file-heartbeat-{claim.attempt_id}",
            renew=lambda: self.repository.renew_lease(claim),
            interval_seconds=(self.settings.lease_heartbeat_seconds),
            shutdown_timeout_seconds=(self.settings.heartbeat_shutdown_timeout_seconds),
        )

    def prepare_work_queue(
        self,
        context: RunContext,
        batches: list[PublicationBatch],
    ) -> list[SourceFile]:
        """Build the work queue for the current ingestion run."""
        if context.target_id != self.target.target_id:
            raise ValueError("Run target mismatch")

        if context.processed_count != 0:
            raise ValueError("Cannot prepare work queue after processing has started")

        discovered_files = [source_file for batch in batches for source_file in batch.files]

        pending_files = self.repository.list_pending_files(
            source=self.source,
            target_id=self.target.target_id,
            limit=self.settings.backlog_batch_size,
        )

        work_queue = build_work_queue(
            discovered_files=discovered_files,
            pending_files=pending_files,
        )

        context.discovered_count = len(work_queue)

        logger.info(
            "Work queue prepared: run_id=%s manifest_files=%s "
            "backlog_candidates=%s unique_files=%s",
            context.run_id,
            len(discovered_files),
            len(pending_files),
            len(work_queue),
        )

        return work_queue

    @staticmethod
    def _log_failure_completion(
        claim: AttemptClaim,
        completion: AttemptCompletion,
    ) -> None:
        """Log a successfully persisted failure decision."""

        cache_applied = completion.cache_applied

        logger.warning(
            "Attempt failure persisted: "
            "run_id=%s target=%s file_id=%s "
            "attempt_id=%d attempt_number=%d "
            "failure_number=%s category=%s "
            "error_code=%s http_status=%s "
            "retryable=%s retry_reason=%s "
            "retry_backoff_seconds=%s "
            "retry_cache_delay_seconds=%s "
            "retry_delay_seconds=%s "
            "cache_applied=%s "
            "cache_age_seconds=%s "
            "cache_freshness_lifetime_seconds=%s "
            "cache_freshness_source=%s "
            "cache_expires_at=%s "
            "next_retry_at=%s "
            "file_status=%s",
            claim.run_id,
            claim.target_id,
            claim.file_id,
            claim.attempt_id,
            claim.attempt_number,
            completion.failure_number,
            completion.error_category,
            completion.error_code,
            completion.http_status,
            completion.retryable,
            completion.retry_reason,
            completion.retry_backoff_seconds,
            completion.retry_cache_delay_seconds,
            completion.retry_delay_seconds,
            cache_applied,
            completion.cache_age_seconds,
            completion.cache_freshness_lifetime_seconds,
            completion.cache_freshness_source,
            completion.cache_expires_at,
            completion.next_retry_at,
            completion.file_status.value,
        )
