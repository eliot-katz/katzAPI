"""Tests for technical failure counting in attempt claims."""

from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from pydantic import ValidationError

from shared.contracts.persistence import AttemptClaim


def build_claim(
    *,
    attempt_number: int = 1,
    previous_failure_count: int = 0,
) -> AttemptClaim:
    now = datetime.now(UTC)

    return AttemptClaim(
        attempt_id=1,
        attempt_number=attempt_number,
        previous_failure_count=previous_failure_count,
        file_id="gdelt:events:20261215120000",
        target_id="local:dev:bronze",
        run_id=uuid4(),
        started_at=now,
        lease_expires_at=now + timedelta(minutes=15),
    )


def test_first_attempt_has_no_previous_failures():
    claim = build_claim()

    assert claim.attempt_number == 1
    assert claim.previous_failure_count == 0
    assert claim.failure_number == 1


@pytest.mark.parametrize(
    ("attempt_number", "previous_failure_count", "failure_number"),
    [
        (1, 0, 1),
        (2, 1, 2),
        (3, 1, 2),
        (5, 0, 1),
        (5, 2, 3),
        (8, 7, 8),
        (15, 3, 4),
        (100, 0, 1),
    ],
)
def test_failure_number_is_independent_of_attempt_number(
    attempt_number,
    previous_failure_count,
    failure_number,
):
    claim = build_claim(
        attempt_number=attempt_number,
        previous_failure_count=previous_failure_count,
    )

    assert claim.failure_number == failure_number


@pytest.mark.parametrize(
    ("attempt_number", "previous_failure_count"),
    [
        (1, -1),
        (1, 1),
        (2, 2),
        (2, 3),
        (5, 10),
    ],
)
def test_invalid_previous_failure_count(
    attempt_number,
    previous_failure_count,
):
    with pytest.raises(ValidationError):
        build_claim(
            attempt_number=attempt_number,
            previous_failure_count=previous_failure_count,
        )


def test_previous_failure_count_defaults_to_zero():
    now = datetime.now(UTC)

    claim = AttemptClaim(
        attempt_id=1,
        attempt_number=1,
        file_id="gdelt:events:20261215120000",
        target_id="local:dev:bronze",
        run_id=uuid4(),
        started_at=now,
        lease_expires_at=now + timedelta(minutes=15),
    )

    assert claim.previous_failure_count == 0
    assert claim.failure_number == 1


def test_previous_failure_count_survives_serialization():
    claim = build_claim(
        attempt_number=5,
        previous_failure_count=2,
    )

    restored = AttemptClaim.model_validate_json(claim.model_dump_json())

    assert restored == claim
    assert restored.previous_failure_count == 2
    assert restored.failure_number == 3
