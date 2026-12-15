"""Ingestion metadata repository interface."""

from abc import ABC, abstractmethod
from datetime import datetime
from uuid import UUID

from shared.contracts.ingestion import DataSource, SourceFile
from shared.contracts.persistence import (
    AttemptClaim,
    AttemptCompletion,
    PersistentFileStatus,
)


class IngestionRepository(ABC):
    """Persistence interface for ingestion metadata."""

    @abstractmethod
    def create_run(
        self,
        *,
        source: str,
        target_id: str,
    ) -> UUID:
        """Register a new ingestion run."""
        raise NotImplementedError

    @abstractmethod
    def register_publication(
        self,
        *,
        source: str,
        publication_timestamp: datetime,
    ) -> None:
        """Register or rediscover a publication."""
        raise NotImplementedError

    @abstractmethod
    def register_file(
        self,
        source_file: SourceFile,
        *,
        target_id: str,
        storage_backend: str,
        storage_bucket: str,
    ) -> None:
        """Register a source archive without resetting its state."""
        raise NotImplementedError

    @abstractmethod
    def finish_run(
        self,
        run_id: UUID,
        *,
        status: str,
        discovered_count: int,
        stored_count: int,
        skipped_count: int,
        failed_count: int,
        error_message: str | None = None,
    ) -> None:
        """Finalize an ingestion run."""
        raise NotImplementedError

    @abstractmethod
    def claim_file(
        self,
        *,
        file_id: str,
        target_id: str,
        run_id: UUID,
    ) -> AttemptClaim | None:
        """Atomically reserve a file and create an attempt."""
        raise NotImplementedError

    @abstractmethod
    def finish_attempt(
        self,
        claim: AttemptClaim,
        completion: AttemptCompletion,
    ) -> None:
        """Atomically finalize an attempt and update the file."""
        raise NotImplementedError

    @abstractmethod
    def renew_lease(
        self,
        claim: AttemptClaim,
    ) -> bool:
        """Extend an active and unexpired file lease."""
        raise NotImplementedError

    @abstractmethod
    def recover_expired_attempts(
        self,
        *,
        target_id: str,
        limit: int = 100,
    ) -> int:
        """Recover expired ingestion attempts."""
        raise NotImplementedError

    @abstractmethod
    def renew_run_lease(
        self,
        run_id: UUID,
    ) -> bool:
        """Renew the lease of an active ingestion run."""
        raise NotImplementedError

    @abstractmethod
    def recover_expired_runs(
        self,
        *,
        target_id: str,
        limit: int = 100,
    ) -> int:
        """Recover expired ingestion runs.

        Return the number of runs successfully recovered.
        """
        raise NotImplementedError

    @abstractmethod
    def get_file_status(
        self,
        *,
        file_id: str,
        target_id: str,
    ) -> PersistentFileStatus | None:
        """Return the current persistent status of a registered file."""
        raise NotImplementedError

    @abstractmethod
    def list_pending_files(
        self,
        *,
        source: DataSource,
        target_id: str,
        limit: int = 100,
    ) -> list[SourceFile]:
        """Return registered files eligible for ingestion."""
        raise NotImplementedError
