from abc import ABC, abstractmethod
from pathlib import Path

from shared.contracts.ingestion import SourceFile


class StorageBackend(ABC):
    """Interface for immutable raw data storage."""

    @abstractmethod
    def exists(self, source_file: SourceFile) -> bool:
        """Check whether a matching object exists."""
        raise NotImplementedError

    @abstractmethod
    def store(
        self,
        source_file: SourceFile,
        path: Path,
    ) -> bool:
        """Store an archive.

        Return True if created, False if already stored.
        """
        raise NotImplementedError

    @abstractmethod
    def close(self) -> None:
        """Release storage resources."""
        raise NotImplementedError
