from enum import StrEnum


class FileProcessingOutcome(StrEnum):
    """Result of processing a file within an ingestion run."""

    STORED = "stored"
    SKIPPED = "skipped"
    FAILED = "failed"
    DEFERRED = "deferred"
