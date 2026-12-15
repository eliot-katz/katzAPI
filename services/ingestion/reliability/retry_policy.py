import math
import random
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum

from services.ingestion.config import IngestionSettings
from services.ingestion.reliability.error_classifier import (
    ClassifiedError,
)


class RetryReason(StrEnum):
    """Reason behind a retry decision."""

    RETRY_SCHEDULED = "retry_scheduled"
    NON_RETRYABLE_ERROR = "non_retryable_error"
    RETRY_BUDGET_EXHAUSTED = "retry_budget_exhausted"


@dataclass(frozen=True, slots=True)
class RetryDecision:
    """Immutable result of a retry policy evaluation."""

    should_retry: bool
    reason: RetryReason
    failure_count: int
    delay_seconds: float | None = None
    next_retry_at: datetime | None = None

    def __post_init__(self):
        if self.failure_count < 1:
            raise ValueError("Failure count must be positive")

        if self.should_retry:
            if self.reason != RetryReason.RETRY_SCHEDULED:
                raise ValueError("Scheduled retry requires a matching reason")

            if self.delay_seconds is None:
                raise ValueError("Scheduled retry requires a delay")

            if not math.isfinite(self.delay_seconds) or self.delay_seconds <= 0:
                raise ValueError("Retry delay must be finite and positive")

            if self.next_retry_at is None or self.next_retry_at.utcoffset() is None:
                raise ValueError("Scheduled retry requires a timezone-aware timestamp")

        else:
            if self.reason == RetryReason.RETRY_SCHEDULED:
                raise ValueError("Rejected retry cannot have a scheduled reason")

            if self.delay_seconds is not None or self.next_retry_at is not None:
                raise ValueError("Rejected retry cannot contain scheduling information")


class RetryPolicy:
    """Evaluate retry eligibility and calculate bounded backoff."""

    def __init__(
        self,
        settings: IngestionSettings,
        *,
        random_uniform: Callable[[float, float], float] | None = None,
    ):
        self.max_failures = settings.retry_max_failures
        self.initial_delay = settings.retry_initial_delay_seconds
        self.max_delay = settings.retry_max_delay_seconds
        self.backoff_factor = settings.retry_backoff_factor
        self.jitter_ratio = settings.retry_jitter_ratio

        self._random_uniform = random_uniform if random_uniform is not None else random.uniform

    @staticmethod
    def _validate_failure_count(failure_count: int) -> None:
        if (
            isinstance(failure_count, bool)
            or not isinstance(failure_count, int)
            or failure_count < 1
        ):
            raise ValueError("Failure count must be a positive integer")

    def calculate_base_delay(
        self,
        failure_count: int,
    ) -> float:
        """Calculate exponential backoff without jitter."""

        self._validate_failure_count(failure_count)

        delay = float(self.initial_delay)

        if delay >= self.max_delay:
            return float(self.max_delay)

        for _ in range(failure_count - 1):
            delay *= self.backoff_factor

            if delay >= self.max_delay:
                return float(self.max_delay)

        return delay

    def calculate_delay(
        self,
        failure_count: int,
    ) -> float:
        """Calculate bounded exponential backoff with jitter."""

        base_delay = self.calculate_base_delay(failure_count)

        if self.jitter_ratio == 0:
            return base_delay

        lower_bound = base_delay * (1 - self.jitter_ratio)

        upper_bound = min(
            float(self.max_delay),
            base_delay * (1 + self.jitter_ratio),
        )

        delay = self._random_uniform(
            lower_bound,
            upper_bound,
        )

        if not math.isfinite(delay) or not lower_bound <= delay <= upper_bound:
            raise ValueError("Random jitter produced an invalid delay")

        return delay

    def evaluate(
        self,
        error: ClassifiedError,
        *,
        failure_count: int,
        now: datetime,
    ) -> RetryDecision:
        """Evaluate a failure and optionally schedule its next retry."""

        self._validate_failure_count(failure_count)

        if now.utcoffset() is None:
            raise ValueError("Current timestamp must be timezone-aware")

        now = now.astimezone(UTC)

        if not error.retryable:
            return RetryDecision(
                should_retry=False,
                reason=RetryReason.NON_RETRYABLE_ERROR,
                failure_count=failure_count,
            )

        if failure_count >= self.max_failures:
            return RetryDecision(
                should_retry=False,
                reason=RetryReason.RETRY_BUDGET_EXHAUSTED,
                failure_count=failure_count,
            )

        delay = self.calculate_delay(failure_count)

        return RetryDecision(
            should_retry=True,
            reason=RetryReason.RETRY_SCHEDULED,
            failure_count=failure_count,
            delay_seconds=delay,
            next_retry_at=now + timedelta(seconds=delay),
        )
