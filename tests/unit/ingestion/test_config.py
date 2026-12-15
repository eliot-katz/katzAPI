"""Tests for ingestion service configuration."""

import pytest
from pydantic import ValidationError

from services.ingestion.config import IngestionSettings


def test_valid_lease_configuration():
    settings = IngestionSettings(
        lease_duration_seconds=900,
        lease_heartbeat_seconds=60,
        lease_recovery_delay_seconds=30,
        lease_recovery_batch_size=100,
    )

    assert settings.lease_duration_seconds == 900
    assert settings.lease_heartbeat_seconds == 60
    assert settings.lease_recovery_delay_seconds == 30
    assert settings.lease_recovery_batch_size == 100


@pytest.mark.parametrize(
    ("duration", "heartbeat"),
    [
        (60, 60),
        (60, 120),
    ],
)
def test_invalid_heartbeat_interval(duration, heartbeat):
    with pytest.raises(
        ValidationError,
        match="Lease heartbeat must be shorter than lease duration",
    ):
        IngestionSettings(
            lease_duration_seconds=duration,
            lease_heartbeat_seconds=heartbeat,
        )


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("lease_duration_seconds", 0),
        ("lease_heartbeat_seconds", 0),
        ("lease_recovery_delay_seconds", -1),
        ("lease_recovery_batch_size", 0),
        ("lease_recovery_batch_size", 1001),
    ],
)
def test_invalid_lease_configuration(field, value):
    with pytest.raises(ValidationError):
        IngestionSettings(**{field: value})


def test_valid_run_lease_configuration():
    settings = IngestionSettings(
        run_lease_duration_seconds=900,
        run_lease_heartbeat_seconds=60,
        run_recovery_batch_size=100,
    )

    assert settings.run_lease_duration_seconds == 900
    assert settings.run_lease_heartbeat_seconds == 60
    assert settings.run_recovery_batch_size == 100


@pytest.mark.parametrize(
    ("duration", "heartbeat"),
    [
        (60, 60),
        (60, 120),
    ],
)
def test_invalid_run_heartbeat_interval(
    duration,
    heartbeat,
):
    with pytest.raises(ValidationError):
        IngestionSettings(
            run_lease_duration_seconds=duration,
            run_lease_heartbeat_seconds=heartbeat,
        )


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("run_lease_duration_seconds", 0),
        ("run_lease_heartbeat_seconds", 0),
        ("run_recovery_batch_size", 0),
        ("run_recovery_batch_size", 1001),
    ],
)
def test_invalid_run_lease_configuration(
    field,
    value,
):
    with pytest.raises(ValidationError):
        IngestionSettings(
            **{field: value},
        )


def test_valid_heartbeat_shutdown_timeout():
    settings = IngestionSettings(
        heartbeat_shutdown_timeout_seconds=5.0,
    )

    assert settings.heartbeat_shutdown_timeout_seconds == 5.0


@pytest.mark.parametrize(
    "timeout",
    [0, -1],
)
def test_invalid_heartbeat_shutdown_timeout(timeout):
    with pytest.raises(ValidationError):
        IngestionSettings(
            heartbeat_shutdown_timeout_seconds=timeout,
        )


def test_valid_backlog_batch_size():
    settings = IngestionSettings(
        backlog_batch_size=50,
    )

    assert settings.backlog_batch_size == 50


@pytest.mark.parametrize("limit", [0, -1, 1001])
def test_invalid_backlog_batch_size(limit):
    with pytest.raises(ValidationError):
        IngestionSettings(
            backlog_batch_size=limit,
        )
