from datetime import UTC, datetime, timedelta, timezone

import pytest
from pydantic import ValidationError

from shared.contracts.persistence import (
    AttemptCompletion,
    AttemptOutcome,
    PersistentFileStatus,
)

NOW = datetime(2026, 12, 16, 10, 0, tzinfo=UTC)


@pytest.fixture
def scheduled_retry():
    return {
        "outcome": AttemptOutcome.DOWNLOAD_FAILED,
        "retryable": True,
        "next_retry_at": NOW + timedelta(seconds=3030),
        "http_status": 404,
        "error_code": "SOURCE_NOT_FOUND",
        "error_message": "Source archive is unavailable",
        "error_category": "source_availability",
        "failure_number": 1,
        "retry_reason": "retry_scheduled",
        "retry_delay_seconds": 3030.0,
        "retry_backoff_seconds": 60.0,
        "retry_cache_delay_seconds": 3030.0,
        "cache_expires_at": NOW + timedelta(seconds=3000),
        "cache_age_seconds": 600.0,
        "cache_freshness_lifetime_seconds": 3600.0,
        "cache_freshness_source": "max-age",
    }


def test_cache_aware_completion(scheduled_retry):
    completion = AttemptCompletion(**scheduled_retry)

    assert completion.retryable
    assert completion.retry_backoff_seconds == 60.0
    assert completion.retry_cache_delay_seconds == 3030.0
    assert completion.retry_delay_seconds == 3030.0
    assert completion.cache_age_seconds == 600.0
    assert completion.cache_freshness_lifetime_seconds == 3600.0
    assert completion.cache_freshness_source == "max-age"
    assert completion.cache_applied
    assert completion.file_status == PersistentFileStatus.RETRY_PENDING


@pytest.mark.parametrize(
    "source",
    ["s-maxage", "max-age", "expires"],
)
def test_supported_freshness_sources(scheduled_retry, source):
    scheduled_retry["cache_freshness_source"] = source

    completion = AttemptCompletion(**scheduled_retry)

    assert completion.cache_freshness_source == source


@pytest.mark.parametrize(
    ("backoff", "cache_delay", "expected_applied"),
    [
        (60.0, 3030.0, True),
        (240.0, 130.0, False),
        (60.0, 60.0, False),
    ],
)
def test_cache_applied(
    scheduled_retry,
    backoff,
    cache_delay,
    expected_applied,
):
    final_delay = max(backoff, cache_delay)

    scheduled_retry.update(
        retry_backoff_seconds=backoff,
        retry_cache_delay_seconds=cache_delay,
        retry_delay_seconds=final_delay,
        next_retry_at=NOW + timedelta(seconds=final_delay),
    )

    completion = AttemptCompletion(**scheduled_retry)

    assert completion.cache_applied is expected_applied


def test_classical_backoff_without_cache(scheduled_retry):
    scheduled_retry.update(
        retry_delay_seconds=60.0,
        next_retry_at=NOW + timedelta(seconds=60),
        retry_cache_delay_seconds=None,
        cache_expires_at=None,
        cache_age_seconds=None,
        cache_freshness_lifetime_seconds=None,
        cache_freshness_source=None,
    )

    completion = AttemptCompletion(**scheduled_retry)

    assert completion.retry_backoff_seconds == 60.0
    assert completion.retry_cache_delay_seconds is None
    assert not completion.cache_applied


def test_classical_storage_retry(scheduled_retry):
    scheduled_retry.update(
        outcome=AttemptOutcome.STORAGE_FAILED,
        http_status=503,
        error_code="STORAGE_UNAVAILABLE",
        error_category="storage_availability",
        retry_delay_seconds=60.0,
        next_retry_at=NOW + timedelta(seconds=60),
        retry_cache_delay_seconds=None,
        cache_expires_at=None,
        cache_age_seconds=None,
        cache_freshness_lifetime_seconds=None,
        cache_freshness_source=None,
    )

    completion = AttemptCompletion(**scheduled_retry)

    assert completion.retry_backoff_seconds == 60.0
    assert not completion.cache_applied


def test_observation_without_cache_delay(scheduled_retry):
    scheduled_retry.update(
        retry_delay_seconds=60.0,
        next_retry_at=NOW + timedelta(seconds=60),
        retry_cache_delay_seconds=None,
    )

    completion = AttemptCompletion(**scheduled_retry)

    assert completion.cache_age_seconds == 600.0
    assert completion.cache_expires_at is not None
    assert completion.retry_cache_delay_seconds is None
    assert not completion.cache_applied


@pytest.mark.parametrize("age", [3600.0, 4000.0])
def test_expired_cache_observation(scheduled_retry, age):
    scheduled_retry.update(
        retry_delay_seconds=60.0,
        next_retry_at=NOW + timedelta(seconds=60),
        retry_cache_delay_seconds=None,
        cache_age_seconds=age,
        cache_expires_at=NOW,
    )

    completion = AttemptCompletion(**scheduled_retry)

    assert completion.cache_age_seconds == age
    assert completion.retry_cache_delay_seconds is None
    assert not completion.cache_applied


def test_zero_freshness_lifetime(scheduled_retry):
    scheduled_retry.update(
        retry_delay_seconds=60.0,
        next_retry_at=NOW + timedelta(seconds=60),
        retry_cache_delay_seconds=None,
        cache_age_seconds=0.0,
        cache_freshness_lifetime_seconds=0.0,
        cache_expires_at=NOW,
    )

    completion = AttemptCompletion(**scheduled_retry)

    assert completion.cache_freshness_lifetime_seconds == 0.0


@pytest.mark.parametrize(
    "reason",
    ["non_retryable_error", "retry_budget_exhausted"],
)
def test_rejected_retry_preserves_observation(
    scheduled_retry,
    reason,
):
    scheduled_retry.update(
        retryable=False,
        retry_reason=reason,
        retry_delay_seconds=None,
        next_retry_at=None,
        retry_backoff_seconds=None,
        retry_cache_delay_seconds=None,
    )

    completion = AttemptCompletion(**scheduled_retry)

    assert completion.cache_age_seconds == 600.0
    assert completion.cache_expires_at is not None
    assert completion.retry_backoff_seconds is None
    assert completion.retry_cache_delay_seconds is None
    assert completion.file_status == PersistentFileStatus.FAILED
    assert not completion.cache_applied


@pytest.mark.parametrize(
    "field",
    [
        "cache_expires_at",
        "cache_age_seconds",
        "cache_freshness_lifetime_seconds",
        "cache_freshness_source",
    ],
)
def test_incomplete_cache_observation(scheduled_retry, field):
    scheduled_retry.update(
        retry_cache_delay_seconds=None,
        retry_delay_seconds=60.0,
        next_retry_at=NOW + timedelta(seconds=60),
    )
    scheduled_retry[field] = None

    with pytest.raises(ValidationError):
        AttemptCompletion(**scheduled_retry)


@pytest.mark.parametrize(
    "field",
    ["retry_backoff_seconds", "retry_cache_delay_seconds"],
)
@pytest.mark.parametrize(
    "value",
    [0.0, -1.0, float("inf"), float("-inf"), float("nan")],
)
def test_invalid_delay_component(scheduled_retry, field, value):
    scheduled_retry[field] = value

    with pytest.raises(ValidationError):
        AttemptCompletion(**scheduled_retry)


@pytest.mark.parametrize(
    "field",
    ["cache_age_seconds", "cache_freshness_lifetime_seconds"],
)
@pytest.mark.parametrize(
    "value",
    [-1.0, float("inf"), float("-inf"), float("nan")],
)
def test_invalid_cache_observation_value(
    scheduled_retry,
    field,
    value,
):
    scheduled_retry[field] = value

    with pytest.raises(ValidationError):
        AttemptCompletion(**scheduled_retry)


@pytest.mark.parametrize("source", ["", "unknown", "MAX-AGE"])
def test_invalid_freshness_source(scheduled_retry, source):
    scheduled_retry["cache_freshness_source"] = source

    with pytest.raises(ValidationError):
        AttemptCompletion(**scheduled_retry)


def test_naive_cache_expiration(scheduled_retry):
    scheduled_retry["cache_expires_at"] = NOW.replace(tzinfo=None)

    with pytest.raises(ValidationError):
        AttemptCompletion(**scheduled_retry)


def test_cache_expiration_normalized_to_utc(scheduled_retry):
    expected = scheduled_retry["cache_expires_at"]

    scheduled_retry["cache_expires_at"] = expected.astimezone(timezone(timedelta(hours=2)))

    completion = AttemptCompletion(**scheduled_retry)

    assert completion.cache_expires_at == expected
    assert completion.cache_expires_at.tzinfo == UTC


@pytest.mark.parametrize("status", [400, 403, 408, 429, 500, 503, None])
def test_cache_observation_requires_http_404(
    scheduled_retry,
    status,
):
    scheduled_retry.update(
        http_status=status,
        retry_cache_delay_seconds=None,
        retry_delay_seconds=60.0,
        next_retry_at=NOW + timedelta(seconds=60),
    )

    with pytest.raises(ValidationError):
        AttemptCompletion(**scheduled_retry)


def test_storage_failure_cannot_contain_cache_observation(
    scheduled_retry,
):
    scheduled_retry.update(
        outcome=AttemptOutcome.STORAGE_FAILED,
        retry_cache_delay_seconds=None,
        retry_delay_seconds=60.0,
        next_retry_at=NOW + timedelta(seconds=60),
    )

    with pytest.raises(ValidationError):
        AttemptCompletion(**scheduled_retry)


def test_cache_delay_requires_source_not_found(scheduled_retry):
    scheduled_retry["error_code"] = "UNKNOWN_DOWNLOAD_ERROR"

    with pytest.raises(ValidationError):
        AttemptCompletion(**scheduled_retry)


def test_cache_delay_requires_backoff(scheduled_retry):
    scheduled_retry["retry_backoff_seconds"] = None

    with pytest.raises(ValidationError):
        AttemptCompletion(**scheduled_retry)


def test_cache_delay_requires_observation(scheduled_retry):
    scheduled_retry.update(
        cache_expires_at=None,
        cache_age_seconds=None,
        cache_freshness_lifetime_seconds=None,
        cache_freshness_source=None,
    )

    with pytest.raises(ValidationError):
        AttemptCompletion(**scheduled_retry)


@pytest.mark.parametrize("age", [3600.0, 4000.0])
def test_cache_delay_requires_fresh_observation(
    scheduled_retry,
    age,
):
    scheduled_retry["cache_age_seconds"] = age

    with pytest.raises(ValidationError):
        AttemptCompletion(**scheduled_retry)


@pytest.mark.parametrize("delay", [60.0, 3029.0, 3031.0])
def test_inconsistent_final_delay(scheduled_retry, delay):
    scheduled_retry["retry_delay_seconds"] = delay

    with pytest.raises(ValidationError):
        AttemptCompletion(**scheduled_retry)


def test_rejected_retry_cannot_have_backoff(scheduled_retry):
    scheduled_retry.update(
        retryable=False,
        retry_reason="retry_budget_exhausted",
        retry_delay_seconds=None,
        next_retry_at=None,
        retry_cache_delay_seconds=None,
    )

    with pytest.raises(ValidationError):
        AttemptCompletion(**scheduled_retry)


def test_rejected_retry_cannot_have_cache_delay(scheduled_retry):
    scheduled_retry.update(
        retryable=False,
        retry_reason="retry_budget_exhausted",
        retry_delay_seconds=None,
        next_retry_at=None,
        retry_backoff_seconds=None,
    )

    with pytest.raises(ValidationError):
        AttemptCompletion(**scheduled_retry)


@pytest.mark.parametrize(
    "outcome",
    [AttemptOutcome.STORED, AttemptOutcome.SKIPPED],
)
def test_success_cannot_contain_backoff(outcome):
    with pytest.raises(ValidationError):
        AttemptCompletion(
            outcome=outcome,
            retry_backoff_seconds=60.0,
        )


@pytest.mark.parametrize(
    "outcome",
    [AttemptOutcome.STORED, AttemptOutcome.SKIPPED],
)
def test_success_cannot_contain_cache_observation(outcome):
    with pytest.raises(ValidationError):
        AttemptCompletion(
            outcome=outcome,
            cache_expires_at=NOW,
            cache_age_seconds=600.0,
            cache_freshness_lifetime_seconds=3600.0,
            cache_freshness_source="max-age",
        )


def test_legacy_completion_without_cache_metadata():
    completion = AttemptCompletion(
        outcome=AttemptOutcome.DOWNLOAD_FAILED,
        retryable=True,
        next_retry_at=NOW,
        error_code="DownloadError",
        error_message="Legacy failure",
    )

    assert completion.retry_backoff_seconds is None
    assert completion.retry_cache_delay_seconds is None
    assert completion.cache_expires_at is None
    assert completion.cache_age_seconds is None
    assert completion.cache_freshness_lifetime_seconds is None
    assert completion.cache_freshness_source is None
    assert not completion.cache_applied


def test_cache_metadata_serialization(scheduled_retry):
    completion = AttemptCompletion(**scheduled_retry)

    restored = AttemptCompletion.model_validate_json(completion.model_dump_json())

    assert restored == completion
    assert restored.cache_applied
