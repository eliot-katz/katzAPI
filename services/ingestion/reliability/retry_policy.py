import math
import random
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum

from services.ingestion.config import IngestionSettings
from services.ingestion.reliability.error_classifier import (
    ClassifiedError,
    ErrorCode,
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

    backoff_delay_seconds: float | None = None
    cache_delay_seconds: float | None = None
    cache_expires_at: datetime | None = None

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

            self._validate_delay_breakdown()

        else:
            if self.reason == RetryReason.RETRY_SCHEDULED:
                raise ValueError("Rejected retry cannot have a scheduled reason")

            if (
                self.delay_seconds is not None
                or self.next_retry_at is not None
                or self.backoff_delay_seconds is not None
                or self.cache_delay_seconds is not None
                or self.cache_expires_at is not None
            ):
                raise ValueError("Rejected retry cannot contain scheduling information")

    def _validate_delay_breakdown(self) -> None:
        """Validate optional retry delay diagnostics."""

        if self.backoff_delay_seconds is not None:
            if not math.isfinite(self.backoff_delay_seconds) or self.backoff_delay_seconds <= 0:
                raise ValueError("Backoff delay must be finite and positive")

        if self.cache_delay_seconds is not None:
            if not math.isfinite(self.cache_delay_seconds) or self.cache_delay_seconds <= 0:
                raise ValueError("Cache delay must be finite and positive")

            if self.backoff_delay_seconds is None:
                raise ValueError("Cache delay requires a backoff delay")

            if self.cache_expires_at is None:
                raise ValueError("Cache delay requires an expiration timestamp")

        if self.cache_expires_at is not None:
            if self.cache_expires_at.utcoffset() is None:
                raise ValueError("Cache expiration must be timezone-aware")

            if self.cache_delay_seconds is None:
                raise ValueError("Cache expiration requires a cache delay")

        if self.backoff_delay_seconds is not None:
            expected_delay = max(
                self.backoff_delay_seconds,
                self.cache_delay_seconds or 0.0,
            )

            if self.delay_seconds != expected_delay:
                raise ValueError("Final delay must match the maximum component delay")

    @property
    def cache_applied(self) -> bool:
        """Whether HTTP cache information increased the retry delay."""

        return (
            self.cache_delay_seconds is not None
            and self.backoff_delay_seconds is not None
            and self.cache_delay_seconds > self.backoff_delay_seconds
        )


class RetryPolicy:
    """Evaluate retry eligibility and calculate cache-aware backoff."""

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
        self.cache_aware_enabled = settings.retry_cache_aware_enabled
        self.cache_safety_margin = settings.retry_cache_safety_margin_seconds
        self.cache_max_delay = settings.retry_cache_max_delay_seconds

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

    def calculate_cache_delay(
        self,
        error: ClassifiedError,
        *,
        now: datetime,
    ) -> float | None:
        """Calculate a bounded retry delay from HTTP cache freshness."""

        if now.utcoffset() is None:
            raise ValueError("Current timestamp must be timezone-aware")

        if not self.cache_aware_enabled:
            return None

        if not error.retryable:
            return None

        if error.http_status != 404 or error.code != ErrorCode.SOURCE_NOT_FOUND:
            return None

        cache_info = error.cache_info

        if cache_info is None:
            return None

        if not cache_info.is_fresh:
            return None

        remaining_seconds = (cache_info.expires_at - now.astimezone(UTC)).total_seconds()

        if remaining_seconds <= 0:
            return None

        delay = remaining_seconds + self.cache_safety_margin

        return min(
            delay,
            float(self.cache_max_delay),
        )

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

        backoff_delay = self.calculate_delay(failure_count)

        cache_delay = self.calculate_cache_delay(
            error,
            now=now,
        )

        final_delay = max(
            backoff_delay,
            cache_delay or 0.0,
        )

        cache_expires_at = (
            error.cache_info.expires_at
            if cache_delay is not None and error.cache_info is not None
            else None
        )

        return RetryDecision(
            should_retry=True,
            reason=RetryReason.RETRY_SCHEDULED,
            failure_count=failure_count,
            delay_seconds=final_delay,
            next_retry_at=now + timedelta(seconds=final_delay),
            backoff_delay_seconds=backoff_delay,
            cache_delay_seconds=cache_delay,
            cache_expires_at=cache_expires_at,
        )
