from dataclasses import FrozenInstanceError
from datetime import UTC, datetime, timedelta, timezone
from unittest.mock import Mock

import pytest

from services.ingestion.config import IngestionSettings
from services.ingestion.exceptions import DownloadError, StorageError
from services.ingestion.reliability.error_classifier import (
    ErrorClassifier,
)
from services.ingestion.reliability.retry_policy import (
    RetryDecision,
    RetryPolicy,
    RetryReason,
)


@pytest.fixture
def now():
    return datetime(2026, 12, 15, 12, 0, tzinfo=UTC)


@pytest.fixture
def settings():
    return IngestionSettings(
        retry_max_failures=10,
        retry_initial_delay_seconds=60,
        retry_max_delay_seconds=3600,
        retry_backoff_factor=2.0,
        retry_jitter_ratio=0.0,
    )


@pytest.fixture
def policy(settings):
    return RetryPolicy(settings)


@pytest.fixture
def retryable_error():
    return ErrorClassifier.classify(
        DownloadError(
            "Source unavailable",
            http_status=404,
        )
    )


@pytest.fixture
def permanent_error():
    return ErrorClassifier.classify(
        StorageError(
            "Access denied",
            http_status=403,
            provider_code="AccessDenied",
        )
    )


@pytest.mark.parametrize(
    ("failure_count", "expected_delay"),
    [
        (1, 60),
        (2, 120),
        (3, 240),
        (4, 480),
        (5, 960),
        (6, 1920),
        (7, 3600),
        (8, 3600),
        (9, 3600),
        (100, 3600),
        (1_000_000, 3600),
    ],
)
def test_exponential_backoff(
    policy,
    failure_count,
    expected_delay,
):
    assert policy.calculate_base_delay(failure_count) == expected_delay


@pytest.mark.parametrize(
    "failure_count",
    [0, -1, -100, 1.5, True, "2"],
)
def test_invalid_failure_count(policy, failure_count):
    with pytest.raises(
        ValueError,
        match="Failure count must be a positive integer",
    ):
        policy.calculate_base_delay(failure_count)


def test_initial_delay_equals_maximum():
    settings = IngestionSettings(
        retry_initial_delay_seconds=60,
        retry_max_delay_seconds=60,
        retry_jitter_ratio=0,
    )

    policy = RetryPolicy(settings)

    assert policy.calculate_base_delay(1) == 60
    assert policy.calculate_base_delay(100) == 60


def test_custom_backoff_factor():
    settings = IngestionSettings(
        retry_initial_delay_seconds=10,
        retry_backoff_factor=3.0,
        retry_jitter_ratio=0,
    )

    policy = RetryPolicy(settings)

    assert policy.calculate_base_delay(1) == 10
    assert policy.calculate_base_delay(2) == 30
    assert policy.calculate_base_delay(3) == 90


def test_retry_scheduled(
    policy,
    retryable_error,
    now,
):
    decision = policy.evaluate(
        retryable_error,
        failure_count=3,
        now=now,
    )

    assert decision.should_retry is True
    assert decision.reason == RetryReason.RETRY_SCHEDULED
    assert decision.failure_count == 3
    assert decision.delay_seconds == 240
    assert decision.next_retry_at == now + timedelta(seconds=240)


def test_permanent_error_is_not_retried(
    policy,
    permanent_error,
    now,
):
    decision = policy.evaluate(
        permanent_error,
        failure_count=1,
        now=now,
    )

    assert decision.should_retry is False
    assert decision.reason == RetryReason.NON_RETRYABLE_ERROR
    assert decision.delay_seconds is None
    assert decision.next_retry_at is None


@pytest.mark.parametrize("failure_count", [10, 11, 100])
def test_retry_budget_exhausted(
    policy,
    retryable_error,
    now,
    failure_count,
):
    decision = policy.evaluate(
        retryable_error,
        failure_count=failure_count,
        now=now,
    )

    assert decision.should_retry is False
    assert decision.reason == RetryReason.RETRY_BUDGET_EXHAUSTED
    assert decision.delay_seconds is None
    assert decision.next_retry_at is None


def test_last_allowed_retry(
    policy,
    retryable_error,
    now,
):
    decision = policy.evaluate(
        retryable_error,
        failure_count=9,
        now=now,
    )

    assert decision.should_retry is True
    assert decision.delay_seconds == 3600


def test_single_failure_budget(
    retryable_error,
    now,
):
    policy = RetryPolicy(IngestionSettings(retry_max_failures=1))

    decision = policy.evaluate(
        retryable_error,
        failure_count=1,
        now=now,
    )

    assert decision.should_retry is False
    assert decision.reason == RetryReason.RETRY_BUDGET_EXHAUSTED


def test_permanent_error_has_priority_over_budget(
    policy,
    permanent_error,
    now,
):
    decision = policy.evaluate(
        permanent_error,
        failure_count=10,
        now=now,
    )

    assert decision.reason == RetryReason.NON_RETRYABLE_ERROR


def test_no_jitter_does_not_use_random_generator(settings):
    generator = Mock()

    policy = RetryPolicy(
        settings,
        random_uniform=generator,
    )

    assert policy.calculate_delay(1) == 60

    generator.assert_not_called()


@pytest.mark.parametrize(
    ("failure_count", "lower", "upper"),
    [
        (1, 48, 72),
        (2, 96, 144),
        (6, 1536, 2304),
        (7, 2880, 3600),
        (9, 2880, 3600),
    ],
)
def test_jitter_bounds(
    failure_count,
    lower,
    upper,
):
    settings = IngestionSettings(
        retry_initial_delay_seconds=60,
        retry_max_delay_seconds=3600,
        retry_backoff_factor=2.0,
        retry_jitter_ratio=0.2,
    )

    generator = Mock(return_value=(lower + upper) / 2)

    policy = RetryPolicy(
        settings,
        random_uniform=generator,
    )

    delay = policy.calculate_delay(failure_count)

    generator.assert_called_once_with(
        pytest.approx(lower),
        pytest.approx(upper),
    )

    assert lower <= delay <= upper


@pytest.mark.parametrize(
    ("use_upper_bound", "expected_delay"),
    [
        (False, 48),
        (True, 72),
    ],
)
def test_jitter_boundary_values(
    use_upper_bound,
    expected_delay,
):
    settings = IngestionSettings(
        retry_initial_delay_seconds=60,
        retry_max_delay_seconds=3600,
        retry_jitter_ratio=0.2,
    )

    policy = RetryPolicy(
        settings,
        random_uniform=lambda low, high: high if use_upper_bound else low,
    )

    assert policy.calculate_delay(1) == pytest.approx(expected_delay)


@pytest.mark.parametrize(
    "invalid_delay",
    [-1, 0, 1000, float("nan"), float("inf")],
)
def test_invalid_random_generator_result(invalid_delay):
    policy = RetryPolicy(
        IngestionSettings(
            retry_initial_delay_seconds=60,
            retry_max_delay_seconds=3600,
            retry_jitter_ratio=0.2,
        ),
        random_uniform=lambda low, high: invalid_delay,
    )

    with pytest.raises(
        ValueError,
        match="Random jitter produced an invalid delay",
    ):
        policy.calculate_delay(1)


def test_default_random_generator():
    policy = RetryPolicy(
        IngestionSettings(
            retry_initial_delay_seconds=60,
            retry_max_delay_seconds=3600,
            retry_jitter_ratio=0.2,
        )
    )

    for _ in range(100):
        delay = policy.calculate_delay(1)

        assert 48 <= delay <= 72


def test_no_randomness_when_retry_rejected(
    retryable_error,
    permanent_error,
    now,
):
    generator = Mock()

    policy = RetryPolicy(
        IngestionSettings(
            retry_max_failures=10,
            retry_jitter_ratio=0.2,
        ),
        random_uniform=generator,
    )

    policy.evaluate(
        permanent_error,
        failure_count=1,
        now=now,
    )

    policy.evaluate(
        retryable_error,
        failure_count=10,
        now=now,
    )

    generator.assert_not_called()


def test_naive_timestamp_rejected(
    policy,
    retryable_error,
):
    with pytest.raises(
        ValueError,
        match="Current timestamp must be timezone-aware",
    ):
        policy.evaluate(
            retryable_error,
            failure_count=1,
            now=datetime(2026, 12, 15, 12, 0),
        )


def test_timestamp_normalized_to_utc(
    policy,
    retryable_error,
):
    local_time = datetime(
        2026,
        12,
        15,
        13,
        0,
        tzinfo=timezone(timedelta(hours=1)),
    )

    decision = policy.evaluate(
        retryable_error,
        failure_count=1,
        now=local_time,
    )

    assert decision.next_retry_at == datetime(
        2026,
        12,
        15,
        12,
        1,
        tzinfo=UTC,
    )

    assert decision.next_retry_at.tzinfo == UTC


def test_invalid_failure_count_in_evaluate(
    policy,
    retryable_error,
    now,
):
    with pytest.raises(ValueError, match="Failure count"):
        policy.evaluate(
            retryable_error,
            failure_count=0,
            now=now,
        )


def test_retry_decision_is_immutable(
    policy,
    retryable_error,
    now,
):
    decision = policy.evaluate(
        retryable_error,
        failure_count=1,
        now=now,
    )

    with pytest.raises(FrozenInstanceError):
        decision.should_retry = False


def test_decision_rejects_invalid_failure_count():
    with pytest.raises(ValueError, match="Failure count"):
        RetryDecision(
            should_retry=False,
            reason=RetryReason.NON_RETRYABLE_ERROR,
            failure_count=0,
        )


def test_decision_requires_matching_reason(now):
    with pytest.raises(ValueError, match="matching reason"):
        RetryDecision(
            should_retry=True,
            reason=RetryReason.NON_RETRYABLE_ERROR,
            failure_count=1,
            delay_seconds=60,
            next_retry_at=now,
        )


def test_scheduled_decision_requires_delay(now):
    with pytest.raises(ValueError, match="requires a delay"):
        RetryDecision(
            should_retry=True,
            reason=RetryReason.RETRY_SCHEDULED,
            failure_count=1,
            next_retry_at=now,
        )


@pytest.mark.parametrize(
    "delay",
    [0, -1, float("nan"), float("inf")],
)
def test_scheduled_decision_rejects_invalid_delay(
    now,
    delay,
):
    with pytest.raises(ValueError, match="finite and positive"):
        RetryDecision(
            should_retry=True,
            reason=RetryReason.RETRY_SCHEDULED,
            failure_count=1,
            delay_seconds=delay,
            next_retry_at=now,
        )


@pytest.mark.parametrize(
    "timestamp",
    [None, datetime(2026, 12, 15, 12, 0)],
)
def test_scheduled_decision_requires_aware_timestamp(
    timestamp,
):
    with pytest.raises(ValueError, match="timezone-aware"):
        RetryDecision(
            should_retry=True,
            reason=RetryReason.RETRY_SCHEDULED,
            failure_count=1,
            delay_seconds=60,
            next_retry_at=timestamp,
        )


def test_rejected_decision_cannot_have_scheduled_reason():
    with pytest.raises(ValueError, match="scheduled reason"):
        RetryDecision(
            should_retry=False,
            reason=RetryReason.RETRY_SCHEDULED,
            failure_count=1,
        )


@pytest.mark.parametrize(
    ("delay", "timestamp"),
    [
        (60, None),
        (None, datetime(2026, 12, 15, 12, 0, tzinfo=UTC)),
    ],
)
def test_rejected_decision_cannot_have_schedule(
    delay,
    timestamp,
):
    with pytest.raises(ValueError, match="scheduling information"):
        RetryDecision(
            should_retry=False,
            reason=RetryReason.RETRY_BUDGET_EXHAUSTED,
            failure_count=10,
            delay_seconds=delay,
            next_retry_at=timestamp,
        )
