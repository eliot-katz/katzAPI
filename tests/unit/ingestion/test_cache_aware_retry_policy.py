from dataclasses import replace
from datetime import UTC, datetime, timedelta, timezone

import pytest

from services.ingestion.config import IngestionSettings
from services.ingestion.exceptions import DownloadError
from services.ingestion.reliability.error_classifier import (
    ErrorClassifier,
    ErrorCode,
)
from services.ingestion.reliability.http_cache import parse_http_cache
from services.ingestion.reliability.retry_policy import (
    RetryDecision,
    RetryPolicy,
    RetryReason,
)

NOW = datetime(2026, 12, 16, 11, 0, tzinfo=UTC)


@pytest.fixture
def settings():
    return IngestionSettings(
        _env_file=None,
        retry_max_failures=10,
        retry_initial_delay_seconds=60,
        retry_max_delay_seconds=3600,
        retry_backoff_factor=2.0,
        retry_jitter_ratio=0.0,
        retry_cache_aware_enabled=True,
        retry_cache_safety_margin_seconds=30,
        retry_cache_max_delay_seconds=86400,
    )


@pytest.fixture
def policy(settings):
    return RetryPolicy(settings)


def make_error(
    *,
    status=404,
    max_age=3600,
    age=600,
    received_at=NOW,
    with_cache=True,
):
    cache_info = None

    if with_cache:
        cache_info = parse_http_cache(
            {
                "Cache-Control": f"public, max-age={max_age}",
                "Age": str(age),
            },
            received_at=received_at,
        )

        assert cache_info is not None

    return ErrorClassifier.classify(
        DownloadError(
            f"HTTP {status}",
            http_status=status,
            cache_info=cache_info,
        )
    )


# Cache delay calculation


def test_cache_delay_includes_safety_margin(policy):
    error = make_error()

    delay = policy.calculate_cache_delay(error, now=NOW)

    assert delay == 3030


@pytest.mark.parametrize(
    ("age", "expected_delay"),
    [
        (0, 3630),
        (600, 3030),
        (1729, 1901),
        (2400, 1230),
        (3494, 136),
        (3599, 31),
        (3600, None),
        (4000, None),
    ],
)
def test_cache_delay_for_different_ages(
    policy,
    age,
    expected_delay,
):
    error = make_error(age=age)

    assert policy.calculate_cache_delay(error, now=NOW) == expected_delay


def test_elapsed_time_is_subtracted(policy):
    error = make_error()

    now = NOW + timedelta(seconds=120)

    delay = policy.calculate_cache_delay(error, now=now)

    assert delay == 2910


def test_fractional_remaining_freshness(policy):
    error = make_error()

    now = NOW + timedelta(seconds=120.5)

    delay = policy.calculate_cache_delay(error, now=now)

    assert delay == 2909.5


@pytest.mark.parametrize("elapsed", [3000, 3001, 3600])
def test_cache_expires_before_retry_evaluation(policy, elapsed):
    error = make_error()

    now = NOW + timedelta(seconds=elapsed)

    assert policy.calculate_cache_delay(error, now=now) is None


def test_expired_cache_does_not_add_safety_margin(policy):
    error = make_error(age=4000)

    assert policy.calculate_cache_delay(error, now=NOW) is None


def test_cache_expired_at_reception_stays_expired(policy):
    error = make_error(age=4000)

    earlier_time = NOW - timedelta(seconds=60)

    assert policy.calculate_cache_delay(error, now=earlier_time) is None


def test_cache_delay_without_metadata(policy):
    error = make_error(with_cache=False)

    assert policy.calculate_cache_delay(error, now=NOW) is None


@pytest.mark.parametrize("status", [400, 403, 408, 429, 500, 503])
def test_cache_delay_is_restricted_to_source_not_found(
    policy,
    status,
):
    error = make_error(status=status)

    assert policy.calculate_cache_delay(error, now=NOW) is None


def test_cache_delay_requires_matching_error_code(policy):
    error = replace(
        make_error(),
        code=ErrorCode.SOURCE_UNAVAILABLE,
    )

    assert policy.calculate_cache_delay(error, now=NOW) is None


def test_cache_delay_requires_retryable_error(policy):
    error = replace(make_error(), retryable=False)

    assert policy.calculate_cache_delay(error, now=NOW) is None


def test_cache_delay_can_be_disabled(settings):
    policy = RetryPolicy(settings.model_copy(update={"retry_cache_aware_enabled": False}))

    assert policy.calculate_cache_delay(make_error(), now=NOW) is None


def test_cache_delay_without_safety_margin(settings):
    policy = RetryPolicy(settings.model_copy(update={"retry_cache_safety_margin_seconds": 0}))

    assert policy.calculate_cache_delay(make_error(), now=NOW) == 3000


def test_cache_delay_is_bounded(settings):
    policy = RetryPolicy(settings.model_copy(update={"retry_cache_max_delay_seconds": 600}))

    assert policy.calculate_cache_delay(make_error(), now=NOW) == 600


def test_default_cache_limit(policy):
    error = make_error(max_age=172800, age=0)

    assert policy.calculate_cache_delay(error, now=NOW) == 86400


def test_cache_delay_rejects_naive_timestamp(policy):
    with pytest.raises(ValueError, match="timezone-aware"):
        policy.calculate_cache_delay(
            make_error(),
            now=NOW.replace(tzinfo=None),
        )


def test_cache_delay_accepts_non_utc_timestamp(policy):
    local_now = NOW.astimezone(timezone(timedelta(hours=2)))

    assert (
        policy.calculate_cache_delay(
            make_error(),
            now=local_now,
        )
        == 3030
    )


# Retry evaluation


def test_cache_increases_final_retry_delay(policy):
    decision = policy.evaluate(
        make_error(),
        failure_count=1,
        now=NOW,
    )

    assert decision.should_retry is True
    assert decision.reason == RetryReason.RETRY_SCHEDULED
    assert decision.backoff_delay_seconds == 60
    assert decision.cache_delay_seconds == 3030
    assert decision.delay_seconds == 3030
    assert decision.next_retry_at == (NOW + timedelta(seconds=3030))
    assert decision.cache_expires_at == (NOW + timedelta(seconds=3000))
    assert decision.cache_applied is True


def test_backoff_remains_minimum_retry_delay(policy):
    error = make_error(age=3500)

    decision = policy.evaluate(
        error,
        failure_count=3,
        now=NOW,
    )

    assert decision.backoff_delay_seconds == 240
    assert decision.cache_delay_seconds == 130
    assert decision.delay_seconds == 240
    assert decision.cache_applied is False


def test_equal_backoff_and_cache_delay(policy):
    error = make_error(age=3510)

    decision = policy.evaluate(
        error,
        failure_count=2,
        now=NOW,
    )

    assert decision.backoff_delay_seconds == 120
    assert decision.cache_delay_seconds == 120
    assert decision.delay_seconds == 120
    assert decision.cache_applied is False


def test_cache_can_exceed_classical_backoff_limit(policy):
    error = make_error(max_age=7200, age=0)

    decision = policy.evaluate(
        error,
        failure_count=1,
        now=NOW,
    )

    assert decision.delay_seconds == 7230
    assert decision.delay_seconds > policy.max_delay


def test_cache_limit_does_not_reduce_backoff(settings):
    policy = RetryPolicy(settings.model_copy(update={"retry_cache_max_delay_seconds": 120}))

    decision = policy.evaluate(
        make_error(),
        failure_count=5,
        now=NOW,
    )

    assert decision.backoff_delay_seconds == 960
    assert decision.cache_delay_seconds == 120
    assert decision.delay_seconds == 960
    assert decision.cache_applied is False


def test_classical_retry_without_cache(policy):
    decision = policy.evaluate(
        make_error(with_cache=False),
        failure_count=2,
        now=NOW,
    )

    assert decision.backoff_delay_seconds == 120
    assert decision.delay_seconds == 120
    assert decision.cache_delay_seconds is None
    assert decision.cache_expires_at is None
    assert decision.cache_applied is False


def test_classical_retry_with_expired_cache(policy):
    decision = policy.evaluate(
        make_error(age=4000),
        failure_count=1,
        now=NOW,
    )

    assert decision.delay_seconds == 60
    assert decision.cache_delay_seconds is None
    assert decision.cache_expires_at is None
    assert decision.cache_applied is False


def test_classical_retry_when_cache_is_disabled(settings):
    policy = RetryPolicy(settings.model_copy(update={"retry_cache_aware_enabled": False}))

    decision = policy.evaluate(
        make_error(),
        failure_count=1,
        now=NOW,
    )

    assert decision.delay_seconds == 60
    assert decision.cache_delay_seconds is None
    assert decision.cache_expires_at is None


@pytest.mark.parametrize("status", [408, 429, 500, 503])
def test_other_retryable_errors_use_classical_backoff(
    policy,
    status,
):
    decision = policy.evaluate(
        make_error(status=status),
        failure_count=1,
        now=NOW,
    )

    assert decision.should_retry is True
    assert decision.delay_seconds == 60
    assert decision.cache_delay_seconds is None


def test_permanent_error_with_cache_is_not_retried(policy):
    decision = policy.evaluate(
        make_error(status=403),
        failure_count=1,
        now=NOW,
    )

    assert decision.should_retry is False
    assert decision.reason == RetryReason.NON_RETRYABLE_ERROR
    assert decision.delay_seconds is None
    assert decision.next_retry_at is None
    assert decision.backoff_delay_seconds is None
    assert decision.cache_delay_seconds is None
    assert decision.cache_expires_at is None


def test_cache_does_not_override_retry_budget(policy):
    decision = policy.evaluate(
        make_error(),
        failure_count=10,
        now=NOW,
    )

    assert decision.should_retry is False
    assert decision.reason == RetryReason.RETRY_BUDGET_EXHAUSTED
    assert decision.delay_seconds is None
    assert decision.next_retry_at is None
    assert decision.backoff_delay_seconds is None
    assert decision.cache_delay_seconds is None
    assert decision.cache_expires_at is None


def test_last_allowed_retry_with_cache(policy):
    decision = policy.evaluate(
        make_error(max_age=7200, age=0),
        failure_count=9,
        now=NOW,
    )

    assert decision.should_retry is True
    assert decision.backoff_delay_seconds == 3600
    assert decision.delay_seconds == 7230


# Jitter interaction


@pytest.mark.parametrize(
    ("use_upper_bound", "expected_backoff"),
    [(False, 48), (True, 72)],
)
def test_jitter_cannot_reduce_cache_delay(
    settings,
    use_upper_bound,
    expected_backoff,
):
    def random_uniform(lower, upper):
        return upper if use_upper_bound else lower

    policy = RetryPolicy(
        settings.model_copy(update={"retry_jitter_ratio": 0.2}),
        random_uniform=random_uniform,
    )

    decision = policy.evaluate(
        make_error(),
        failure_count=1,
        now=NOW,
    )

    assert decision.backoff_delay_seconds == expected_backoff
    assert decision.cache_delay_seconds == 3030
    assert decision.delay_seconds == 3030


def test_jitter_can_dominate_short_cache_delay(settings):
    policy = RetryPolicy(
        settings.model_copy(update={"retry_jitter_ratio": 0.2}),
        random_uniform=lambda lower, upper: upper,
    )

    decision = policy.evaluate(
        make_error(age=3590),
        failure_count=1,
        now=NOW,
    )

    assert decision.backoff_delay_seconds == 72
    assert decision.cache_delay_seconds == 40
    assert decision.delay_seconds == 72


def test_rejected_retry_does_not_calculate_jitter(settings):
    def random_uniform(lower, upper):
        pytest.fail("Jitter must not be evaluated")

    policy = RetryPolicy(
        settings.model_copy(update={"retry_jitter_ratio": 0.2}),
        random_uniform=random_uniform,
    )

    decision = policy.evaluate(
        make_error(),
        failure_count=10,
        now=NOW,
    )

    assert decision.should_retry is False


# RetryDecision contract validation


@pytest.fixture
def valid_decision(policy):
    return policy.evaluate(
        make_error(),
        failure_count=1,
        now=NOW,
    )


@pytest.mark.parametrize(
    "value",
    [0, -1, float("nan"), float("inf")],
)
def test_invalid_backoff_delay(valid_decision, value):
    with pytest.raises(
        ValueError,
        match="Backoff delay must be finite and positive",
    ):
        replace(
            valid_decision,
            backoff_delay_seconds=value,
        )


@pytest.mark.parametrize(
    "value",
    [0, -1, float("nan"), float("inf")],
)
def test_invalid_cache_delay(valid_decision, value):
    with pytest.raises(
        ValueError,
        match="Cache delay must be finite and positive",
    ):
        replace(
            valid_decision,
            cache_delay_seconds=value,
        )


def test_cache_delay_requires_backoff(valid_decision):
    with pytest.raises(
        ValueError,
        match="Cache delay requires a backoff delay",
    ):
        replace(
            valid_decision,
            backoff_delay_seconds=None,
        )


def test_cache_delay_requires_expiration(valid_decision):
    with pytest.raises(
        ValueError,
        match="Cache delay requires an expiration timestamp",
    ):
        replace(
            valid_decision,
            cache_expires_at=None,
        )


def test_cache_expiration_requires_timezone(valid_decision):
    with pytest.raises(
        ValueError,
        match="Cache expiration must be timezone-aware",
    ):
        replace(
            valid_decision,
            cache_expires_at=NOW.replace(tzinfo=None),
        )


def test_cache_expiration_requires_cache_delay(valid_decision):
    with pytest.raises(
        ValueError,
        match="Cache expiration requires a cache delay",
    ):
        replace(
            valid_decision,
            cache_delay_seconds=None,
        )


@pytest.mark.parametrize("delay", [60, 3029, 3031])
def test_final_delay_must_match_components(
    valid_decision,
    delay,
):
    with pytest.raises(
        ValueError,
        match="Final delay must match",
    ):
        replace(
            valid_decision,
            delay_seconds=delay,
        )


@pytest.mark.parametrize(
    "metadata",
    [
        {"backoff_delay_seconds": 60},
        {"cache_delay_seconds": 120},
        {"cache_expires_at": NOW},
    ],
)
def test_rejected_decision_cannot_contain_delay_metadata(
    metadata,
):
    with pytest.raises(
        ValueError,
        match="Rejected retry cannot contain scheduling information",
    ):
        RetryDecision(
            should_retry=False,
            reason=RetryReason.RETRY_BUDGET_EXHAUSTED,
            failure_count=10,
            **metadata,
        )


def test_legacy_retry_decision_remains_valid():
    decision = RetryDecision(
        should_retry=True,
        reason=RetryReason.RETRY_SCHEDULED,
        failure_count=1,
        delay_seconds=60,
        next_retry_at=NOW + timedelta(seconds=60),
    )

    assert decision.backoff_delay_seconds is None
    assert decision.cache_delay_seconds is None
    assert decision.cache_expires_at is None
    assert decision.cache_applied is False
