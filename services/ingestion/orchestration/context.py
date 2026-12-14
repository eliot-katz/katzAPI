from dataclasses import dataclass
from uuid import UUID

from services.ingestion.orchestration.outcomes import (
    FileProcessingOutcome,
)
from shared.contracts.persistence import RunStatus


@dataclass(slots=True)
class RunContext:
    """Runtime state of a single ingestion execution."""

    run_id: UUID
    target_id: str

    discovered_count: int = 0
    stored_count: int = 0
    skipped_count: int = 0
    failed_count: int = 0
    deferred_count: int = 0
    missing_count: int = 0

    discovery_failed: bool = False
    error_message: str | None = None

    @property
    def successful_count(self) -> int:
        return self.stored_count + self.skipped_count

    @property
    def processed_count(self) -> int:
        return self.successful_count + self.failed_count + self.deferred_count

    @property
    def unresolved_count(self) -> int:
        return self.failed_count + self.deferred_count + self.missing_count

    def final_status(self) -> RunStatus:
        """Determine the terminal status of the execution."""

        if self.processed_count != self.discovered_count:
            raise ValueError("Cannot finalize a run with unprocessed files")

        if self.discovery_failed:
            return RunStatus.FAILED

        if self.successful_count == 0:
            return RunStatus.FAILED

        if self.unresolved_count > 0 or self.error_message:
            return RunStatus.PARTIAL

        return RunStatus.COMPLETED

    def record_outcome(
        self,
        outcome: FileProcessingOutcome,
    ) -> None:
        """Record the result of processing one discovered file."""

        if self.processed_count >= self.discovered_count:
            raise ValueError("Cannot record more outcomes than discovered files")

        match outcome:
            case FileProcessingOutcome.STORED:
                self.stored_count += 1

            case FileProcessingOutcome.SKIPPED:
                self.skipped_count += 1

            case FileProcessingOutcome.FAILED:
                self.failed_count += 1

            case FileProcessingOutcome.DEFERRED:
                self.deferred_count += 1

            case _:
                raise ValueError(f"Unsupported outcome: {outcome}")
