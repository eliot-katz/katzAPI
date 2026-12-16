from services.ingestion.reliability.http_cache import HttpCacheInfo


class IngestionError(Exception):
    """Base exception for ingestion failures."""


class DiscoveryError(IngestionError):
    """Unable to discover source files."""


class ManifestParseError(DiscoveryError):
    """Invalid source manifest."""


class DownloadError(IngestionError):
    """Unable to download a source file."""

    def __init__(
        self,
        message: str,
        *,
        retryable: bool = False,
        http_status: int | None = None,
        error_code: str | None = None,
        cache_info: HttpCacheInfo | None = None,
    ):
        super().__init__(message)

        self.retryable = retryable
        self.http_status = http_status
        self.error_code = error_code
        self.cache_info = cache_info


class StorageError(IngestionError):
    """Object storage operation failed."""

    def __init__(
        self,
        message: str,
        *,
        http_status: int | None = None,
        provider_code: str | None = None,
        error_code: str | None = None,
    ):
        super().__init__(message)

        self.http_status = http_status
        self.provider_code = provider_code
        self.error_code = error_code


class StorageConflictError(StorageError):
    """An existing object conflicts with source metadata."""


class IntegrityError(DownloadError):
    """Downloaded file failed integrity validation."""

    def __init__(
        self,
        message: str,
        *,
        retryable: bool = True,
        error_code: str = "INTEGRITY_ERROR",
    ):
        super().__init__(
            message,
            retryable=retryable,
            error_code=error_code,
        )


class RepositoryError(IngestionError):
    """Ingestion metadata persistence error."""


class InvalidRunError(RepositoryError):
    """The ingestion run is missing or invalid."""


class InvalidAttemptError(RepositoryError):
    """The ingestion attempt is no longer valid."""


class HeartbeatError(IngestionError):
    """Base exception for heartbeat failures."""


class LeaseLostError(HeartbeatError):
    """The worker no longer owns the associated lease."""


class HeartbeatRenewalError(HeartbeatError):
    """Lease ownership could not be confirmed."""


class HeartbeatShutdownError(HeartbeatError):
    """The heartbeat worker could not be stopped safely."""
