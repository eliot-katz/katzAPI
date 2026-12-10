from datetime import UTC, datetime
from enum import StrEnum

from pydantic import (
    BaseModel,
    Field,
    HttpUrl,
    field_validator,
    model_validator,
)


class DataSource(StrEnum):
    GDELT = "gdelt"


class DatasetType(StrEnum):
    EVENTS = "events"
    MENTIONS = "mentions"
    GKG = "gkg"


class IngestionStatus(StrEnum):
    DISCOVERED = "discovered"
    DOWNLOADING = "downloading"
    RETRY_PENDING = "retry_pending"
    VALIDATED = "validated"
    STORED = "stored"
    FAILED = "failed"


class BatchStatus(StrEnum):
    PENDING = "pending"
    PARTIAL = "partial"
    COMPLETE = "complete"
    INCOMPLETE = "incomplete"


class SourceFile(BaseModel):
    source: DataSource
    dataset: DatasetType
    publication_timestamp: datetime

    filename: str = Field(min_length=1)
    url: HttpUrl

    expected_size: int = Field(gt=0)

    checksum: str = Field(pattern=r"^[a-fA-F0-9]{32}$")

    @field_validator("publication_timestamp")
    @classmethod
    def validate_timestamp(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("Publication timestamp must be timezone-aware")

        return value.astimezone(UTC)

    @field_validator("filename")
    @classmethod
    def validate_filename(cls, value: str) -> str:
        if "/" in value or "\\" in value or value in {".", ".."}:
            raise ValueError("Invalid filename")

        return value

    @field_validator("checksum")
    @classmethod
    def normalize_checksum(cls, value: str) -> str:
        return value.lower()

    @property
    def file_id(self) -> str:
        timestamp = self.publication_timestamp.strftime("%Y%m%d%H%M%S")

        return f"{self.source.value}:{self.dataset.value}:{timestamp}"

    @property
    def object_key(self) -> str:
        timestamp = self.publication_timestamp

        return (
            f"{self.source.value}/"
            f"{self.dataset.value}/"
            f"year={timestamp:%Y}/"
            f"month={timestamp:%m}/"
            f"day={timestamp:%d}/"
            f"hour={timestamp:%H}/"
            f"{self.filename}"
        )


class PublicationBatch(BaseModel):
    source: DataSource
    publication_timestamp: datetime

    files: list[SourceFile] = Field(default_factory=list)

    expected_datasets: set[DatasetType] = Field(
        default_factory=lambda: {
            DatasetType.EVENTS,
            DatasetType.MENTIONS,
            DatasetType.GKG,
        }
    )

    @field_validator("publication_timestamp")
    @classmethod
    def validate_timestamp(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("Publication timestamp must be timezone-aware")

        return value.astimezone(UTC)

    @model_validator(mode="after")
    def validate_files(self):
        datasets = set()

        for file in self.files:
            if file.source != self.source:
                raise ValueError("Inconsistent source")

            if file.publication_timestamp != self.publication_timestamp:
                raise ValueError("Inconsistent timestamp")

            if file.dataset not in self.expected_datasets:
                raise ValueError("Unexpected dataset")

            if file.dataset in datasets:
                raise ValueError("Duplicate dataset")

            datasets.add(file.dataset)

        return self

    @property
    def discovered_datasets(self) -> set[DatasetType]:
        return {file.dataset for file in self.files}

    @property
    def missing_datasets(self) -> set[DatasetType]:
        return self.expected_datasets - self.discovered_datasets

    @property
    def is_manifest_complete(self) -> bool:
        return not self.missing_datasets


class IngestionResult(BaseModel):
    file: SourceFile
    status: IngestionStatus

    started_at: datetime
    finished_at: datetime

    bytes_downloaded: int = Field(default=0, ge=0)

    object_key: str | None = None

    error_type: str | None = None
    error_message: str | None = None
    http_status: int | None = Field(
        default=None,
        ge=100,
        le=599,
    )

    @field_validator("started_at", "finished_at")
    @classmethod
    def validate_timestamp(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("Timestamp must be timezone-aware")

        return value.astimezone(UTC)

    @model_validator(mode="after")
    def validate_result(self):
        if self.finished_at < self.started_at:
            raise ValueError("Invalid ingestion duration")

        if self.status == IngestionStatus.STORED:
            if self.object_key != self.file.object_key:
                raise ValueError("Invalid object key")

            if self.bytes_downloaded != self.file.expected_size:
                raise ValueError("Unexpected downloaded size")

        return self

    @property
    def duration_seconds(self) -> float:
        return (self.finished_at - self.started_at).total_seconds()

    @property
    def successful(self) -> bool:
        return self.status == IngestionStatus.STORED
