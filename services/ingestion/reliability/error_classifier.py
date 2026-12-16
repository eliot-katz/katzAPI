from dataclasses import dataclass
from enum import StrEnum

from services.ingestion.exceptions import (
    DownloadError,
    IntegrityError,
    StorageConflictError,
    StorageError,
)
from services.ingestion.reliability.http_cache import HttpCacheInfo


class ErrorCategory(StrEnum):
    """High-level ingestion error categories."""

    SOURCE_AVAILABILITY = "source_availability"
    NETWORK = "network"
    TIMEOUT = "timeout"
    RATE_LIMIT = "rate_limit"
    AUTHORIZATION = "authorization"
    INVALID_REQUEST = "invalid_request"
    INTEGRITY = "integrity"
    CONFIGURATION = "configuration"
    LOCAL_IO = "local_io"
    STORAGE_AVAILABILITY = "storage_availability"
    STORAGE_CONFLICT = "storage_conflict"
    UNKNOWN = "unknown"


class ErrorCode(StrEnum):
    """Stable internal ingestion error codes."""

    SOURCE_NOT_FOUND = "SOURCE_NOT_FOUND"
    SOURCE_UNAVAILABLE = "SOURCE_UNAVAILABLE"
    SOURCE_TIMEOUT = "SOURCE_TIMEOUT"
    SOURCE_RATE_LIMITED = "SOURCE_RATE_LIMITED"
    SOURCE_ACCESS_DENIED = "SOURCE_ACCESS_DENIED"
    SOURCE_INVALID_REQUEST = "SOURCE_INVALID_REQUEST"
    SOURCE_NETWORK_ERROR = "SOURCE_NETWORK_ERROR"

    INTEGRITY_ERROR = "INTEGRITY_ERROR"
    ARCHIVE_SIZE_LIMIT = "ARCHIVE_SIZE_LIMIT"
    LOCAL_IO_ERROR = "LOCAL_IO_ERROR"

    STORAGE_ACCESS_DENIED = "STORAGE_ACCESS_DENIED"
    STORAGE_CONFIGURATION_ERROR = "STORAGE_CONFIGURATION_ERROR"
    STORAGE_INVALID_REQUEST = "STORAGE_INVALID_REQUEST"
    STORAGE_THROTTLED = "STORAGE_THROTTLED"
    STORAGE_UNAVAILABLE = "STORAGE_UNAVAILABLE"
    STORAGE_NETWORK_ERROR = "STORAGE_NETWORK_ERROR"
    STORAGE_CONFLICT = "STORAGE_CONFLICT"
    STORAGE_INTEGRITY_ERROR = "STORAGE_INTEGRITY_ERROR"
    STORAGE_CONDITIONAL_CONFLICT = "STORAGE_CONDITIONAL_CONFLICT"

    UNKNOWN_DOWNLOAD_ERROR = "UNKNOWN_DOWNLOAD_ERROR"
    UNKNOWN_STORAGE_ERROR = "UNKNOWN_STORAGE_ERROR"


@dataclass(frozen=True, slots=True)
class ClassifiedError:
    """Normalized error information used by the retry policy."""

    category: ErrorCategory
    code: ErrorCode
    retryable: bool
    message: str
    http_status: int | None = None
    cache_info: HttpCacheInfo | None = None


class ErrorClassifier:
    """Classify ingestion errors without external side effects."""

    @staticmethod
    def classify(error: DownloadError | StorageError) -> ClassifiedError:
        if isinstance(error, DownloadError):
            return ErrorClassifier.classify_download(error)

        if isinstance(error, StorageError):
            return ErrorClassifier.classify_storage(error)

        raise TypeError(f"Unsupported error type: {type(error).__name__}")

    @staticmethod
    def classify_download(error: DownloadError) -> ClassifiedError:
        status = error.http_status

        def result(
            category: ErrorCategory,
            code: ErrorCode,
            retryable: bool,
            message: str,
        ) -> ClassifiedError:
            return ClassifiedError(
                category=category,
                code=code,
                retryable=retryable,
                message=message,
                http_status=status,
                cache_info=error.cache_info,
            )

        if error.error_code == ErrorCode.ARCHIVE_SIZE_LIMIT:
            return result(
                ErrorCategory.CONFIGURATION,
                ErrorCode.ARCHIVE_SIZE_LIMIT,
                False,
                "Archive exceeds configured size limit",
            )

        if isinstance(error, IntegrityError):
            return result(
                ErrorCategory.INTEGRITY,
                ErrorCode.INTEGRITY_ERROR,
                error.retryable,
                "Archive integrity validation failed",
            )

        if status == 404:
            return result(
                ErrorCategory.SOURCE_AVAILABILITY,
                ErrorCode.SOURCE_NOT_FOUND,
                True,
                "Source archive is unavailable",
            )

        if status == 408:
            return result(
                ErrorCategory.TIMEOUT,
                ErrorCode.SOURCE_TIMEOUT,
                True,
                "Source request timed out",
            )

        if status == 429:
            return result(
                ErrorCategory.RATE_LIMIT,
                ErrorCode.SOURCE_RATE_LIMITED,
                True,
                "Source request rate limit exceeded",
            )

        if status in {401, 403}:
            return result(
                ErrorCategory.AUTHORIZATION,
                ErrorCode.SOURCE_ACCESS_DENIED,
                False,
                "Source access denied",
            )

        if status is not None and 500 <= status < 600:
            return result(
                ErrorCategory.SOURCE_AVAILABILITY,
                ErrorCode.SOURCE_UNAVAILABLE,
                True,
                "Source service unavailable",
            )

        if status is not None:
            return result(
                ErrorCategory.INVALID_REQUEST,
                ErrorCode.SOURCE_INVALID_REQUEST,
                False,
                "Unexpected source HTTP response",
            )

        if error.error_code == ErrorCode.SOURCE_TIMEOUT:
            return result(
                ErrorCategory.TIMEOUT,
                ErrorCode.SOURCE_TIMEOUT,
                True,
                "Source request timed out",
            )

        if error.error_code == ErrorCode.SOURCE_NETWORK_ERROR:
            return result(
                ErrorCategory.NETWORK,
                ErrorCode.SOURCE_NETWORK_ERROR,
                True,
                "Source network operation failed",
            )

        if error.error_code == ErrorCode.LOCAL_IO_ERROR:
            return result(
                ErrorCategory.LOCAL_IO,
                ErrorCode.LOCAL_IO_ERROR,
                False,
                "Local file operation failed",
            )

        return result(
            ErrorCategory.UNKNOWN,
            ErrorCode.UNKNOWN_DOWNLOAD_ERROR,
            error.retryable,
            "Unclassified download failure",
        )

    @staticmethod
    def classify_storage(error: StorageError) -> ClassifiedError:
        status = error.http_status
        provider_code = error.provider_code

        def result(
            category: ErrorCategory,
            code: ErrorCode,
            retryable: bool,
            message: str,
        ) -> ClassifiedError:
            return ClassifiedError(
                category=category,
                code=code,
                retryable=retryable,
                message=message,
                http_status=status,
            )

        if isinstance(error, StorageConflictError):
            return result(
                ErrorCategory.STORAGE_CONFLICT,
                ErrorCode.STORAGE_CONFLICT,
                False,
                "Stored object conflicts with source metadata",
            )

        if error.error_code == ErrorCode.LOCAL_IO_ERROR:
            return result(
                ErrorCategory.LOCAL_IO,
                ErrorCode.LOCAL_IO_ERROR,
                False,
                "Local archive operation failed",
            )

        if error.error_code == ErrorCode.STORAGE_INTEGRITY_ERROR:
            return result(
                ErrorCategory.INTEGRITY,
                ErrorCode.STORAGE_INTEGRITY_ERROR,
                True,
                "Local archive failed storage integrity validation",
            )

        if error.error_code == ErrorCode.STORAGE_CONFIGURATION_ERROR or provider_code in {
            "NoSuchBucket",
            "InvalidBucketName",
            "PermanentRedirect",
            "AuthorizationHeaderMalformed",
        }:
            return result(
                ErrorCategory.CONFIGURATION,
                ErrorCode.STORAGE_CONFIGURATION_ERROR,
                False,
                "Object storage configuration is invalid",
            )

        if provider_code in {
            "AccessDenied",
            "InvalidAccessKeyId",
            "SignatureDoesNotMatch",
            "InvalidToken",
            "ExpiredToken",
        } or status in {401, 403}:
            return result(
                ErrorCategory.AUTHORIZATION,
                ErrorCode.STORAGE_ACCESS_DENIED,
                False,
                "Object storage access denied",
            )

        if (
            provider_code
            in {
                "SlowDown",
                "Throttling",
                "ThrottlingException",
                "TooManyRequestsException",
                "RequestLimitExceeded",
            }
            or status == 429
        ):
            return result(
                ErrorCategory.RATE_LIMIT,
                ErrorCode.STORAGE_THROTTLED,
                True,
                "Object storage rate limit exceeded",
            )

        if provider_code == "ConditionalRequestConflict" or status in {409, 412}:
            return result(
                ErrorCategory.STORAGE_CONFLICT,
                ErrorCode.STORAGE_CONDITIONAL_CONFLICT,
                True,
                "Conditional object write must be reconciled",
            )

        if (
            provider_code
            in {
                "ServiceUnavailable",
                "InternalError",
                "RequestTimeout",
                "RequestTimeoutException",
            }
            or status == 408
            or (status is not None and 500 <= status < 600)
        ):
            return result(
                ErrorCategory.STORAGE_AVAILABILITY,
                ErrorCode.STORAGE_UNAVAILABLE,
                True,
                "Object storage service unavailable",
            )

        if error.error_code == ErrorCode.STORAGE_NETWORK_ERROR:
            return result(
                ErrorCategory.NETWORK,
                ErrorCode.STORAGE_NETWORK_ERROR,
                True,
                "Object storage network operation failed",
            )

        if status is not None and 400 <= status < 500:
            return result(
                ErrorCategory.INVALID_REQUEST,
                ErrorCode.STORAGE_INVALID_REQUEST,
                False,
                "Object storage rejected the request",
            )

        return result(
            ErrorCategory.UNKNOWN,
            ErrorCode.UNKNOWN_STORAGE_ERROR,
            False,
            "Unclassified object storage failure",
        )
