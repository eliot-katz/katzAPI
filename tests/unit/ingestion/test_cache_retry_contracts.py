from dataclasses import FrozenInstanceError
from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from services.ingestion.config import IngestionSettings
from services.ingestion.exceptions import (
    DownloadError,
    IntegrityError,
    StorageError,
)
from services.ingestion.reliability.error_classifier import (
    ClassifiedError,
    ErrorCategory,
    ErrorClassifier,
    ErrorCode,
)
from services.ingestion.reliability.http_cache import parse_http_cache

NOW = datetime(2026, 12, 16, 10, 0, tzinfo=UTC)


@pytest.fixture
def cache_info():
    result = parse_http_cache(
        {
            "Cache-Control": "public, max-age=3600",
            "Age": "600",
        },
        received_at=NOW,
    )

    assert result is not None

    return result


# Configuration tests


def test_default_cache_retry_configuration(monkeypatch):
    for name in (
        "INGESTION_RETRY_CACHE_AWARE_ENABLED",
        "INGESTION_RETRY_CACHE_SAFETY_MARGIN_SECONDS",
        "INGESTION_RETRY_CACHE_MAX_DELAY_SECONDS",
    ):
        monkeypatch.delenv(name, raising=False)

    settings = IngestionSettings(_env_file=None)

    assert settings.retry_cache_aware_enabled is True
    assert settings.retry_cache_safety_margin_seconds == 30
    assert settings.retry_cache_max_delay_seconds == 86400


def test_custom_cache_retry_configuration():
    settings = IngestionSettings(
        retry_cache_aware_enabled=False,
        retry_cache_safety_margin_seconds=60,
        retry_cache_max_delay_seconds=7200,
    )

    assert settings.retry_cache_aware_enabled is False
    assert settings.retry_cache_safety_margin_seconds == 60
    assert settings.retry_cache_max_delay_seconds == 7200


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("retry_cache_safety_margin_seconds", -1),
        ("retry_cache_safety_margin_seconds", 3601),
        ("retry_cache_max_delay_seconds", 0),
        ("retry_cache_max_delay_seconds", -1),
        ("retry_cache_max_delay_seconds", 604801),
    ],
)
def test_invalid_cache_retry_configuration(field, value):
    with pytest.raises(ValidationError):
        IngestionSettings(**{field: value})


def test_cache_safety_margin_cannot_exceed_maximum_delay():
    with pytest.raises(
        ValidationError,
        match="Cache safety margin cannot exceed maximum cache delay",
    ):
        IngestionSettings(
            retry_cache_safety_margin_seconds=120,
            retry_cache_max_delay_seconds=60,
        )


def test_cache_safety_margin_can_equal_maximum_delay():
    settings = IngestionSettings(
        retry_cache_safety_margin_seconds=60,
        retry_cache_max_delay_seconds=60,
    )

    assert settings.retry_cache_safety_margin_seconds == 60
    assert settings.retry_cache_max_delay_seconds == 60


def test_zero_cache_safety_margin():
    settings = IngestionSettings(
        retry_cache_safety_margin_seconds=0,
    )

    assert settings.retry_cache_safety_margin_seconds == 0


def test_cache_and_backoff_limits_are_independent():
    settings = IngestionSettings(
        retry_initial_delay_seconds=60,
        retry_max_delay_seconds=3600,
        retry_cache_safety_margin_seconds=30,
        retry_cache_max_delay_seconds=120,
    )

    assert settings.retry_max_delay_seconds == 3600
    assert settings.retry_cache_max_delay_seconds == 120


def test_cache_configuration_from_environment(monkeypatch):
    monkeypatch.setenv(
        "INGESTION_RETRY_CACHE_AWARE_ENABLED",
        "false",
    )
    monkeypatch.setenv(
        "INGESTION_RETRY_CACHE_SAFETY_MARGIN_SECONDS",
        "45",
    )
    monkeypatch.setenv(
        "INGESTION_RETRY_CACHE_MAX_DELAY_SECONDS",
        "7200",
    )

    settings = IngestionSettings(_env_file=None)

    assert settings.retry_cache_aware_enabled is False
    assert settings.retry_cache_safety_margin_seconds == 45
    assert settings.retry_cache_max_delay_seconds == 7200


# Exception contract tests


def test_download_error_without_cache_metadata():
    error = DownloadError(
        "Download failed",
        retryable=True,
        http_status=404,
    )

    assert error.cache_info is None
    assert error.retryable is True
    assert error.http_status == 404


def test_download_error_with_cache_metadata(cache_info):
    error = DownloadError(
        "Source archive unavailable",
        retryable=True,
        http_status=404,
        error_code="SOURCE_NOT_FOUND",
        cache_info=cache_info,
    )

    assert error.cache_info is cache_info
    assert error.cache_info.remaining_seconds == 3000
    assert error.http_status == 404
    assert error.error_code == "SOURCE_NOT_FOUND"
    assert error.retryable is True


def test_integrity_error_has_no_cache_metadata():
    error = IntegrityError("Invalid archive checksum")

    assert error.cache_info is None
    assert error.retryable is True


# Classified error contract tests


def test_classified_error_without_cache_metadata():
    error = ClassifiedError(
        category=ErrorCategory.SOURCE_AVAILABILITY,
        code=ErrorCode.SOURCE_NOT_FOUND,
        retryable=True,
        message="Source archive unavailable",
        http_status=404,
    )

    assert error.cache_info is None


def test_classified_error_with_cache_metadata(cache_info):
    error = ClassifiedError(
        category=ErrorCategory.SOURCE_AVAILABILITY,
        code=ErrorCode.SOURCE_NOT_FOUND,
        retryable=True,
        message="Source archive unavailable",
        http_status=404,
        cache_info=cache_info,
    )

    assert error.cache_info is cache_info


def test_classified_cache_metadata_is_immutable(cache_info):
    error = ClassifiedError(
        category=ErrorCategory.SOURCE_AVAILABILITY,
        code=ErrorCode.SOURCE_NOT_FOUND,
        retryable=True,
        message="Source archive unavailable",
        http_status=404,
        cache_info=cache_info,
    )

    with pytest.raises(FrozenInstanceError):
        error.cache_info = None

    with pytest.raises(FrozenInstanceError):
        error.cache_info.remaining_seconds = 0


# Error classification tests


@pytest.mark.parametrize(
    ("status", "code", "retryable"),
    [
        (404, ErrorCode.SOURCE_NOT_FOUND, True),
        (408, ErrorCode.SOURCE_TIMEOUT, True),
        (429, ErrorCode.SOURCE_RATE_LIMITED, True),
        (503, ErrorCode.SOURCE_UNAVAILABLE, True),
        (403, ErrorCode.SOURCE_ACCESS_DENIED, False),
        (400, ErrorCode.SOURCE_INVALID_REQUEST, False),
    ],
)
def test_classification_preserves_cache_metadata(
    cache_info,
    status,
    code,
    retryable,
):
    error = DownloadError(
        "Raw upstream error",
        http_status=status,
        cache_info=cache_info,
    )

    classified = ErrorClassifier.classify(error)

    assert classified.cache_info is cache_info
    assert classified.http_status == status
    assert classified.code == code
    assert classified.retryable is retryable


def test_classification_without_cache_metadata():
    error = DownloadError(
        "Source unavailable",
        http_status=404,
    )

    classified = ErrorClassifier.classify(error)

    assert classified.cache_info is None
    assert classified.code == ErrorCode.SOURCE_NOT_FOUND
    assert classified.retryable is True


def test_network_error_without_cache_metadata():
    error = DownloadError(
        "Connection failed",
        retryable=True,
        error_code="SOURCE_NETWORK_ERROR",
    )

    classified = ErrorClassifier.classify(error)

    assert classified.cache_info is None
    assert classified.code == ErrorCode.SOURCE_NETWORK_ERROR
    assert classified.retryable is True


def test_storage_error_without_cache_metadata():
    error = StorageError(
        "Storage unavailable",
        http_status=503,
        provider_code="ServiceUnavailable",
    )

    classified = ErrorClassifier.classify(error)

    assert classified.cache_info is None
    assert classified.code == ErrorCode.STORAGE_UNAVAILABLE
    assert classified.retryable is True


def test_integrity_classification_without_cache_metadata():
    error = IntegrityError("Invalid checksum")

    classified = ErrorClassifier.classify(error)

    assert classified.cache_info is None
    assert classified.code == ErrorCode.INTEGRITY_ERROR
    assert classified.retryable is True


def test_cache_metadata_does_not_expose_raw_error_message(cache_info):
    error = DownloadError(
        "Sensitive upstream diagnostic",
        http_status=404,
        cache_info=cache_info,
    )

    classified = ErrorClassifier.classify(error)

    assert "Sensitive upstream diagnostic" not in classified.message
    assert classified.cache_info is cache_info
