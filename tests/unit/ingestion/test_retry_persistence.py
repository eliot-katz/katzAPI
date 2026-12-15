from datetime import UTC, datetime, timedelta

import pytest
from pydantic import ValidationError

from shared.contracts.persistence import (
    AttemptCompletion,
    AttemptOutcome,
    PersistentFileStatus,
)


@pytest.fixture
def scheduled_retry():
    return {
        "outcome": AttemptOutcome.DOWNLOAD_FAILED,
        "retryable": True,
        "next_retry_at": datetime.now(UTC) + timedelta(seconds=60),
        "http_status": 404,
        "error_code": "SOURCE_NOT_FOUND",
        "error_message": "Source archive is unavailable",
        "error_category": "source_availability",
        "failure_number": 1,
        "retry_reason": "retry_scheduled",
        "retry_delay_seconds": 60.0,
    }


def test_scheduled_retry_completion(scheduled_retry):
    completion = AttemptCompletion(**scheduled_retry)

    assert completion.retryable
    assert completion.failure_number == 1
    assert completion.retry_delay_seconds == 60.0
    assert completion.retry_reason == "retry_scheduled"
    assert completion.file_status == (PersistentFileStatus.RETRY_PENDING)


@pytest.mark.parametrize(
    "reason",
    [
        "non_retryable_error",
        "retry_budget_exhausted",
    ],
)
def test_rejected_retry_completion(scheduled_retry, reason):
    scheduled_retry.update(
        retryable=False,
        next_retry_at=None,
        retry_reason=reason,
        retry_delay_seconds=None,
    )

    completion = AttemptCompletion(**scheduled_retry)

    assert not completion.retryable
    assert completion.next_retry_at is None
    assert completion.file_status == PersistentFileStatus.FAILED

    # Preserve the original technical error.
    assert completion.error_code == "SOURCE_NOT_FOUND"


@pytest.mark.parametrize(
    "field",
    [
        "error_category",
        "failure_number",
        "retry_reason",
        "retry_delay_seconds",
        "next_retry_at",
    ],
)
def test_incomplete_retry_decision(scheduled_retry, field):
    scheduled_retry[field] = None

    with pytest.raises(ValidationError):
        AttemptCompletion(**scheduled_retry)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("error_category", ""),
        ("error_category", " "),
        ("error_code", " "),
        ("error_message", " "),
        ("failure_number", 0),
        ("failure_number", -1),
        ("retry_reason", "unknown_reason"),
        ("retry_delay_seconds", 0),
        ("retry_delay_seconds", -1),
        ("retry_delay_seconds", float("inf")),
        ("retry_delay_seconds", float("nan")),
        ("retryable", False),
    ],
)
def test_invalid_retry_decision(
    scheduled_retry,
    field,
    value,
):
    scheduled_retry[field] = value

    with pytest.raises(ValidationError):
        AttemptCompletion(**scheduled_retry)


def test_rejected_retry_cannot_be_scheduled(scheduled_retry):
    scheduled_retry["retry_reason"] = "retry_budget_exhausted"

    with pytest.raises(ValidationError):
        AttemptCompletion(**scheduled_retry)


def test_rejected_retry_cannot_have_delay(scheduled_retry):
    scheduled_retry.update(
        retryable=False,
        next_retry_at=None,
        retry_reason="retry_budget_exhausted",
    )

    with pytest.raises(ValidationError):
        AttemptCompletion(**scheduled_retry)


@pytest.mark.parametrize(
    "outcome",
    [
        AttemptOutcome.STORED,
        AttemptOutcome.SKIPPED,
    ],
)
def test_success_cannot_contain_retry_metadata(outcome):
    with pytest.raises(ValidationError):
        AttemptCompletion(
            outcome=outcome,
            failure_number=1,
        )


def test_legacy_completion_remains_valid():
    completion = AttemptCompletion(
        outcome=AttemptOutcome.DOWNLOAD_FAILED,
        retryable=True,
        next_retry_at=datetime.now(UTC),
        error_code="DownloadError",
        error_message="Legacy failure",
    )

    assert completion.error_category is None
    assert completion.failure_number is None
    assert completion.retry_reason is None
    assert completion.retry_delay_seconds is None


def test_retry_decision_serialization(scheduled_retry):
    completion = AttemptCompletion(**scheduled_retry)

    restored = AttemptCompletion.model_validate_json(completion.model_dump_json())

    assert restored == completion
