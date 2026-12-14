from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from pydantic import ValidationError

from shared.contracts.persistence import (
    AttemptClaim,
    AttemptCompletion,
    AttemptOutcome,
    PersistentFileStatus,
)


def test_attempt_claim():
    started_at = datetime.now(UTC)
    claim = AttemptClaim(
        attempt_id=1,
        attempt_number=1,
        file_id="gdelt:events:20261214100000",
        target_id="local-bronze",
        run_id=uuid4(),
        started_at=started_at,
        lease_expires_at=started_at + timedelta(minutes=15),
    )

    assert claim.attempt_id == 1
    assert claim.attempt_number == 1
    assert claim.started_at.tzinfo == UTC


@pytest.mark.parametrize(
    "outcome",
    [
        AttemptOutcome.STORED,
        AttemptOutcome.SKIPPED,
    ],
)
def test_successful_completion(outcome):
    completion = AttemptCompletion(outcome=outcome)

    assert completion.successful
    assert completion.file_status == PersistentFileStatus.STORED


@pytest.mark.parametrize(
    "outcome",
    [
        AttemptOutcome.DOWNLOAD_FAILED,
        AttemptOutcome.STORAGE_FAILED,
    ],
)
def test_retryable_completion(outcome):
    completion = AttemptCompletion(
        outcome=outcome,
        retryable=True,
        next_retry_at=datetime.now(UTC) + timedelta(minutes=2),
        error_code="TemporaryError",
        error_message="Temporary service failure",
    )

    assert not completion.successful
    assert completion.file_status == PersistentFileStatus.RETRY_PENDING


def test_permanent_failure():
    completion = AttemptCompletion(
        outcome=AttemptOutcome.DOWNLOAD_FAILED,
        error_code="PermissionDenied",
        error_message="HTTP 403",
        http_status=403,
    )

    assert completion.file_status == PersistentFileStatus.FAILED


def test_running_is_not_completion():
    with pytest.raises(ValidationError):
        AttemptCompletion(
            outcome=AttemptOutcome.RUNNING,
        )


def test_retry_requires_timestamp():
    with pytest.raises(ValidationError):
        AttemptCompletion(
            outcome=AttemptOutcome.DOWNLOAD_FAILED,
            retryable=True,
            error_code="Timeout",
            error_message="Network timeout",
        )


def test_success_cannot_schedule_retry():
    with pytest.raises(ValidationError):
        AttemptCompletion(
            outcome=AttemptOutcome.STORED,
            retryable=True,
            next_retry_at=datetime.now(UTC),
        )


def test_failure_requires_error_details():
    with pytest.raises(ValidationError):
        AttemptCompletion(
            outcome=AttemptOutcome.STORAGE_FAILED,
        )


def test_non_retryable_cannot_schedule_retry():
    with pytest.raises(ValidationError):
        AttemptCompletion(
            outcome=AttemptOutcome.DOWNLOAD_FAILED,
            retryable=False,
            next_retry_at=datetime.now(UTC),
            error_code="PermissionDenied",
            error_message="Access denied",
        )


def test_naive_retry_timestamp():
    with pytest.raises(ValidationError):
        AttemptCompletion(
            outcome=AttemptOutcome.DOWNLOAD_FAILED,
            retryable=True,
            next_retry_at=datetime(2026, 12, 14, 10, 0),
            error_code="Timeout",
            error_message="Network timeout",
        )


def test_success_cannot_contain_error():
    with pytest.raises(ValidationError):
        AttemptCompletion(
            outcome=AttemptOutcome.STORED,
            error_code="UnexpectedError",
        )


@pytest.mark.parametrize("offset", [-1, 0])
def test_invalid_lease_expiration(offset):
    started_at = datetime.now(UTC)

    with pytest.raises(ValidationError):
        AttemptClaim(
            attempt_id=1,
            attempt_number=1,
            file_id="test-file",
            target_id="test-target",
            run_id=uuid4(),
            started_at=started_at,
            lease_expires_at=started_at + timedelta(seconds=offset),
        )


def test_naive_lease_expiration():
    started_at = datetime.now(UTC)

    lease_expires_at = (started_at + timedelta(minutes=15)).replace(tzinfo=None)

    with pytest.raises(ValidationError):
        AttemptClaim(
            attempt_id=1,
            attempt_number=1,
            file_id="test-file",
            target_id="test-target",
            run_id=uuid4(),
            started_at=started_at,
            lease_expires_at=lease_expires_at,
        )


def test_abandoned_is_not_worker_completion():
    with pytest.raises(
        ValidationError,
        match="Abandoned attempts must be finalized by lease recovery",
    ):
        AttemptCompletion(
            outcome=AttemptOutcome.ABANDONED,
            retryable=True,
            next_retry_at=datetime.now(UTC) + timedelta(seconds=30),
            error_code="LEASE_EXPIRED",
            error_message="Ingestion lease expired",
        )
