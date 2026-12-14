from dataclasses import dataclass
from typing import Literal


@dataclass(frozen=True, slots=True)
class IngestionTarget:
    """Stable logical identity of an ingestion storage destination."""

    backend: Literal["local", "aws"]
    environment: str
    bucket: str

    def __post_init__(self) -> None:
        if self.backend not in {"local", "aws"}:
            raise ValueError("Unsupported storage backend")

        for name, value in (
            ("environment", self.environment),
            ("bucket", self.bucket),
        ):
            if not value or value != value.strip() or ":" in value:
                raise ValueError(f"Invalid target {name}")

    @property
    def target_id(self) -> str:
        """Return the stable target identifier."""
        return f"{self.backend}:{self.environment}:{self.bucket}"
