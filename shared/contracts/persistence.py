from datetime import UTC, datetime
from enum import StrEnum
from typing import Literal
from uuid import UUID

from pydantic import (
    AwareDatetime,
    BaseModel,
    Field,
    field_validator,
    model_validator,
)


class PersistentFileStatus(StrEnum):
    DISCOVERED = "discovered"
    IN_PROGRESS = "in_progress"
    STORED = "stored"
    RETRY_PENDING = "retry_pending"
    FAILED = "failed"


class AttemptOutcome(StrEnum):
    RUNNING = "running"
    STORED = "stored"
    SKIPPED = "skipped"
    DOWNLOAD_FAILED = "download_failed"
    STORAGE_FAILED = "storage_failed"
    ABANDONED = "abandoned"


class RunStatus(StrEnum):
    RUNNING = "running"
    COMPLETED = "completed"
    PARTIAL = "partial"
    FAILED = "failed"
    ABANDONED = "abandoned"


class AttemptClaim(BaseModel):
    attempt_id: int = Field(gt=0)
    attempt_number: int = Field(gt=0)
    previous_failure_count: int = Field(default=0, ge=0)

    file_id: str = Field(min_length=1)
    target_id: str = Field(min_length=1)

    run_id: UUID
    started_at: datetime
    lease_expires_at: datetime

    @property
    def failure_number(self) -> int:
        """Return the failure number if this attempt fails."""
        return self.previous_failure_count + 1

    @field_validator("started_at", "lease_expires_at")
    @classmethod
    def validate_timestamp(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("Timestamp must be timezone-aware")

        return value.astimezone(UTC)

    @model_validator(mode="after")
    def validate_lease(self):
        if self.lease_expires_at <= self.started_at:
            raise ValueError("Lease expiration must be later than attempt start")

        if self.previous_failure_count >= self.attempt_number:
            raise ValueError("Previous failure count must be lower than attempt number")

        return self


class AttemptCompletion(BaseModel):
    outcome: AttemptOutcome

    retryable: bool = False
    next_retry_at: datetime | None = None

    http_status: int | None = Field(
        default=None,
        ge=100,
        le=599,
    )

    error_code: str | None = None
    error_message: str | None = None

    error_category: str | None = Field(
        default=None,
        min_length=1,
    )

    failure_number: int | None = Field(
        default=None,
        gt=0,
    )

    retry_reason: str | None = None

    retry_delay_seconds: float | None = Field(
        default=None,
        gt=0,
        allow_inf_nan=False,
    )

    retry_backoff_seconds: float | None = Field(
        default=None,
        gt=0,
        allow_inf_nan=False,
    )

    retry_cache_delay_seconds: float | None = Field(
        default=None,
        gt=0,
        allow_inf_nan=False,
    )

    cache_expires_at: AwareDatetime | None = None

    cache_age_seconds: float | None = Field(
        default=None,
        ge=0,
        allow_inf_nan=False,
    )

    cache_freshness_lifetime_seconds: float | None = Field(
        default=None,
        ge=0,
        allow_inf_nan=False,
    )

    cache_freshness_source: (
        Literal[
            "s-maxage",
            "max-age",
            "expires",
        ]
        | None
    ) = None

    @field_validator("next_retry_at")
    @classmethod
    def validate_retry_timestamp(
        cls,
        value: datetime | None,
    ) -> datetime | None:
        if value is None:
            return None

        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("Retry timestamp must be timezone-aware")

        return value.astimezone(UTC)

    @model_validator(mode="after")
    def validate_retry_decision(self):
        decision_fields = (
            self.error_category,
            self.failure_number,
            self.retry_reason,
            self.retry_delay_seconds,
        )

        # Preserve compatibility with legacy completions.
        if all(value is None for value in decision_fields):
            return self

        if self.successful:
            raise ValueError("Successful attempts cannot contain retry decisions")

        if self.error_category is None or self.failure_number is None or self.retry_reason is None:
            raise ValueError("Retry decision metadata must be complete")

        if not self.error_category.strip():
            raise ValueError("Error category cannot be blank")

        if (
            not self.error_code
            or not self.error_code.strip()
            or not self.error_message
            or not self.error_message.strip()
        ):
            raise ValueError("Retry decisions require valid error details")

        if self.retry_reason == "retry_scheduled":
            if not self.retryable:
                raise ValueError("Scheduled retry must be retryable")

            if self.retry_delay_seconds is None:
                raise ValueError("Scheduled retry requires a delay")

        elif self.retry_reason in {
            "non_retryable_error",
            "retry_budget_exhausted",
        }:
            if self.retryable:
                raise ValueError("Rejected retry cannot be retryable")

            if self.retry_delay_seconds is not None:
                raise ValueError("Rejected retry cannot contain a delay")

        else:
            raise ValueError("Unknown retry decision reason")

        return self

    @property
    def successful(self) -> bool:
        return self.outcome in {
            AttemptOutcome.STORED,
            AttemptOutcome.SKIPPED,
        }

    @model_validator(mode="after")
    def validate_completion(self):
        if self.outcome == AttemptOutcome.RUNNING:
            raise ValueError("Running is not a completion outcome")

        if self.outcome == AttemptOutcome.ABANDONED:
            raise ValueError("Abandoned attempts must be finalized by lease recovery")

        if self.successful:
            if self.retryable or self.next_retry_at is not None:
                raise ValueError("Successful attempts cannot be retried")

            if self.error_code is not None or self.error_message is not None:
                raise ValueError("Successful attempts cannot contain errors")

        else:
            if not self.error_code or not self.error_message:
                raise ValueError("Failed attempts must contain error details")

        if self.retryable and self.next_retry_at is None:
            raise ValueError("Retryable attempts require a retry timestamp")

        if not self.retryable and self.next_retry_at is not None:
            raise ValueError("Non-retryable attempts cannot schedule a retry")

        return self

    @property
    def file_status(self) -> PersistentFileStatus:
        if self.successful:
            return PersistentFileStatus.STORED

        if self.retryable:
            return PersistentFileStatus.RETRY_PENDING

        return PersistentFileStatus.FAILED

    @model_validator(mode="after")
    def validate_cache_observation(self):
        """Validate optional HTTP cache observations."""

        observation_fields = (
            self.cache_expires_at,
            self.cache_age_seconds,
            self.cache_freshness_lifetime_seconds,
            self.cache_freshness_source,
        )

        if all(value is None for value in observation_fields):
            return self

        if any(value is None for value in observation_fields):
            raise ValueError("Cache observation must be complete")

        if self.outcome != AttemptOutcome.DOWNLOAD_FAILED or self.http_status != 404:
            raise ValueError("Cache observation requires an HTTP 404 download failure")

        self.cache_expires_at = self.cache_expires_at.astimezone(UTC)

        return self

    @model_validator(mode="after")
    def validate_retry_backoff(self):
        """Validate the classical retry delay component."""

        if self.retry_backoff_seconds is None:
            return self

        if self.outcome not in (
            AttemptOutcome.DOWNLOAD_FAILED,
            AttemptOutcome.STORAGE_FAILED,
        ):
            raise ValueError("Retry backoff requires a technical failure")

        if not self.retryable or self.retry_reason != "retry_scheduled":
            raise ValueError("Retry backoff requires a scheduled retry")

        if self.retry_delay_seconds is None or self.next_retry_at is None:
            raise ValueError("Retry backoff requires scheduling information")

        expected_delay = max(
            self.retry_backoff_seconds,
            self.retry_cache_delay_seconds or 0.0,
        )

        if self.retry_delay_seconds != expected_delay:
            raise ValueError("Final retry delay must match the maximum component delay")

        return self

    @model_validator(mode="after")
    def validate_cache_retry_delay(self):
        """Validate the cache-aware retry delay component."""

        if self.retry_cache_delay_seconds is None:
            return self

        if (
            self.outcome != AttemptOutcome.DOWNLOAD_FAILED
            or self.http_status != 404
            or self.error_code != "SOURCE_NOT_FOUND"
        ):
            raise ValueError("Cache retry delay requires a source-not-found failure")

        if not self.retryable or self.retry_reason != "retry_scheduled":
            raise ValueError("Cache retry delay requires a scheduled retry")

        if self.retry_backoff_seconds is None:
            raise ValueError("Cache retry delay requires a backoff component")

        if (
            self.cache_expires_at is None
            or self.cache_age_seconds is None
            or self.cache_freshness_lifetime_seconds is None
            or self.cache_freshness_source is None
        ):
            raise ValueError("Cache retry delay requires a complete cache observation")

        if self.cache_age_seconds >= self.cache_freshness_lifetime_seconds:
            raise ValueError("Cache retry delay requires a fresh cache observation")

        return self

    @property
    def cache_applied(self) -> bool:
        """Whether HTTP cache freshness increased the retry delay."""

        return (
            self.retry_cache_delay_seconds is not None
            and self.retry_backoff_seconds is not None
            and self.retry_cache_delay_seconds > self.retry_backoff_seconds
        )
