from abc import ABC, abstractmethod
from pathlib import Path

from shared.contracts.ingestion import (
    PublicationBatch,
    SourceFile,
)


class BaseCollector(ABC):
    """Interface implemented by source-specific collectors."""

    @abstractmethod
    def discover_latest(self) -> list[PublicationBatch]:
        """Discover the latest available publications."""
        raise NotImplementedError

    @abstractmethod
    def download(
        self,
        source_file: SourceFile,
        destination: Path,
    ) -> Path:
        """Download and validate a source archive."""
        raise NotImplementedError
