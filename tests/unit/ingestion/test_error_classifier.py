from dataclasses import FrozenInstanceError

import pytest

from services.ingestion.exceptions import (
    DownloadError,
    IntegrityError,
    RepositoryError,
    StorageConflictError,
    StorageError,
)
from services.ingestion.reliability.error_classifier import (
    ErrorCategory,
    ErrorClassifier,
    ErrorCode,
)


@pytest.mark.parametrize(
    ("status", "category", "code", "retryable"),
    [
        (404, "source_availability", "SOURCE_NOT_FOUND", True),
        (408, "timeout", "SOURCE_TIMEOUT", True),
        (429, "rate_limit", "SOURCE_RATE_LIMITED", True),
        (401, "authorization", "SOURCE_ACCESS_DENIED", False),
        (403, "authorization", "SOURCE_ACCESS_DENIED", False),
        (400, "invalid_request", "SOURCE_INVALID_REQUEST", False),
        (422, "invalid_request", "SOURCE_INVALID_REQUEST", False),
        (302, "invalid_request", "SOURCE_INVALID_REQUEST", False),
        (500, "source_availability", "SOURCE_UNAVAILABLE", True),
        (502, "source_availability", "SOURCE_UNAVAILABLE", True),
        (503, "source_availability", "SOURCE_UNAVAILABLE", True),
        (504, "source_availability", "SOURCE_UNAVAILABLE", True),
    ],
)
def test_classify_download_http_error(
    status,
    category,
    code,
    retryable,
):
    error = DownloadError(
        "HTTP failure",
        http_status=status,
    )

    result = ErrorClassifier.classify(error)

    assert result.category == category
    assert result.code == code
    assert result.retryable is retryable
    assert result.http_status == status


@pytest.mark.parametrize(
    ("code", "category", "retryable"),
    [
        (ErrorCode.SOURCE_NETWORK_ERROR, ErrorCategory.NETWORK, True),
        (ErrorCode.SOURCE_TIMEOUT, ErrorCategory.TIMEOUT, True),
        (ErrorCode.LOCAL_IO_ERROR, ErrorCategory.LOCAL_IO, False),
        (
            ErrorCode.ARCHIVE_SIZE_LIMIT,
            ErrorCategory.CONFIGURATION,
            False,
        ),
    ],
)
def test_classify_structured_download_error(
    code,
    category,
    retryable,
):
    error = DownloadError(
        "Download failure",
        error_code=code,
    )

    result = ErrorClassifier.classify(error)

    assert result.code == code
    assert result.category == category
    assert result.retryable is retryable


@pytest.mark.parametrize("retryable", [True, False])
def test_classify_integrity_error(retryable):
    error = IntegrityError(
        "Checksum mismatch",
        retryable=retryable,
    )

    result = ErrorClassifier.classify(error)

    assert result.category == ErrorCategory.INTEGRITY
    assert result.code == ErrorCode.INTEGRITY_ERROR
    assert result.retryable is retryable


def test_classify_uncompressed_size_limit():
    error = IntegrityError(
        "Archive too large",
        retryable=False,
        error_code=ErrorCode.ARCHIVE_SIZE_LIMIT,
    )

    result = ErrorClassifier.classify(error)

    assert result.code == ErrorCode.ARCHIVE_SIZE_LIMIT
    assert result.category == ErrorCategory.CONFIGURATION
    assert not result.retryable


@pytest.mark.parametrize("retryable", [True, False])
def test_classify_unknown_download_error(retryable):
    result = ErrorClassifier.classify(DownloadError("Unknown", retryable=retryable))

    assert result.category == ErrorCategory.UNKNOWN
    assert result.code == ErrorCode.UNKNOWN_DOWNLOAD_ERROR
    assert result.retryable is retryable


@pytest.mark.parametrize(
    ("provider_code", "status", "expected_code", "retryable"),
    [
        ("AccessDenied", 403, "STORAGE_ACCESS_DENIED", False),
        ("InvalidAccessKeyId", 403, "STORAGE_ACCESS_DENIED", False),
        ("ExpiredToken", 400, "STORAGE_ACCESS_DENIED", False),
        ("NoSuchBucket", 404, "STORAGE_CONFIGURATION_ERROR", False),
        ("InvalidBucketName", 400, "STORAGE_CONFIGURATION_ERROR", False),
        ("PermanentRedirect", 301, "STORAGE_CONFIGURATION_ERROR", False),
        ("SlowDown", 503, "STORAGE_THROTTLED", True),
        ("Throttling", 400, "STORAGE_THROTTLED", True),
        ("ServiceUnavailable", 503, "STORAGE_UNAVAILABLE", True),
        ("InternalError", 500, "STORAGE_UNAVAILABLE", True),
        ("RequestTimeout", 400, "STORAGE_UNAVAILABLE", True),
        (
            "ConditionalRequestConflict",
            409,
            "STORAGE_CONDITIONAL_CONFLICT",
            True,
        ),
        (
            "PreconditionFailed",
            412,
            "STORAGE_CONDITIONAL_CONFLICT",
            True,
        ),
        ("InvalidArgument", 400, "STORAGE_INVALID_REQUEST", False),
        (None, 401, "STORAGE_ACCESS_DENIED", False),
        (None, 429, "STORAGE_THROTTLED", True),
        (None, 408, "STORAGE_UNAVAILABLE", True),
        (None, 502, "STORAGE_UNAVAILABLE", True),
        (None, 404, "STORAGE_INVALID_REQUEST", False),
        (None, None, "UNKNOWN_STORAGE_ERROR", False),
    ],
)
def test_classify_storage_provider_error(
    provider_code,
    status,
    expected_code,
    retryable,
):
    error = StorageError(
        "Storage operation failed",
        http_status=status,
        provider_code=provider_code,
    )

    result = ErrorClassifier.classify(error)

    assert result.code == expected_code
    assert result.retryable is retryable
    assert result.http_status == status


@pytest.mark.parametrize(
    ("code", "category", "retryable"),
    [
        (
            ErrorCode.STORAGE_NETWORK_ERROR,
            ErrorCategory.NETWORK,
            True,
        ),
        (
            ErrorCode.STORAGE_CONFIGURATION_ERROR,
            ErrorCategory.CONFIGURATION,
            False,
        ),
        (
            ErrorCode.STORAGE_INTEGRITY_ERROR,
            ErrorCategory.INTEGRITY,
            True,
        ),
        (
            ErrorCode.LOCAL_IO_ERROR,
            ErrorCategory.LOCAL_IO,
            False,
        ),
    ],
)
def test_classify_structured_storage_error(
    code,
    category,
    retryable,
):
    result = ErrorClassifier.classify(StorageError("Storage failure", error_code=code))

    assert result.code == code
    assert result.category == category
    assert result.retryable is retryable


def test_storage_conflict_is_permanent():
    result = ErrorClassifier.classify(StorageConflictError("Object metadata mismatch"))

    assert result.category == ErrorCategory.STORAGE_CONFLICT
    assert result.code == ErrorCode.STORAGE_CONFLICT
    assert not result.retryable


def test_classification_does_not_expose_raw_error_message():
    error = StorageError(
        "Sensitive diagnostic information",
        http_status=403,
        provider_code="AccessDenied",
    )

    result = ErrorClassifier.classify(error)

    assert "Sensitive" not in result.message
    assert result.message == "Object storage access denied"


def test_classified_error_is_immutable():
    result = ErrorClassifier.classify(DownloadError("Unavailable", http_status=404))

    with pytest.raises(FrozenInstanceError):
        result.retryable = False


def test_unsupported_error_type():
    with pytest.raises(TypeError, match="Unsupported error type"):
        ErrorClassifier.classify(RepositoryError("Database unavailable"))
