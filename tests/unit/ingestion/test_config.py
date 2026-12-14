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
