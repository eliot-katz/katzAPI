import hashlib
import io
import zipfile
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

import httpx
import pytest

from services.ingestion.collectors.gdelt import GdeltCollector
from services.ingestion.config import IngestionSettings
from services.ingestion.exceptions import (
    DownloadError,
    IntegrityError,
)
from services.ingestion.reliability.error_classifier import (
    ErrorClassifier,
    ErrorCode,
)
from shared.contracts.ingestion import SourceFile

FILENAME = "20261210154500.export.CSV.zip"


@pytest.fixture
def archive_bytes():
    buffer = io.BytesIO()

    with zipfile.ZipFile(
        buffer,
        mode="w",
        compression=zipfile.ZIP_DEFLATED,
    ) as archive:
        archive.writestr(
            FILENAME.removesuffix(".zip"),
            "12345\t20261210\tTEST\n",
        )

    return buffer.getvalue()


@pytest.fixture
def source_file(archive_bytes):
    return SourceFile(
        source="gdelt",
        dataset="events",
        publication_timestamp=datetime(
            2026,
            12,
            10,
            15,
            45,
            tzinfo=UTC,
        ),
        filename=FILENAME,
        url=(f"https://data.gdeltproject.org/gdeltv2/{FILENAME}"),
        expected_size=len(archive_bytes),
        checksum=hashlib.md5(
            archive_bytes,
            usedforsecurity=False,
        ).hexdigest(),
    )


def test_successful_download(
    tmp_path,
    source_file,
    archive_bytes,
):
    def handler(request):
        return httpx.Response(
            200,
            content=archive_bytes,
        )

    transport = httpx.MockTransport(handler)

    with httpx.Client(transport=transport) as client:
        collector = GdeltCollector(
            client,
            IngestionSettings(),
        )

        path = collector.download(
            source_file,
            tmp_path,
        )

    assert path.exists()
    assert path.read_bytes() == archive_bytes
    assert not list(tmp_path.glob("*.part"))


@pytest.mark.parametrize(
    ("status", "retryable"),
    [
        (404, True),
        (429, True),
        (503, True),
        (403, False),
    ],
)
def test_http_download_failure(
    tmp_path,
    source_file,
    status,
    retryable,
):
    def handler(request):
        return httpx.Response(status)

    transport = httpx.MockTransport(handler)

    with httpx.Client(transport=transport) as client:
        collector = GdeltCollector(
            client,
            IngestionSettings(),
        )

        with pytest.raises(DownloadError) as exc:
            collector.download(
                source_file,
                tmp_path,
            )

    assert exc.value.http_status == status
    assert exc.value.retryable == retryable
    assert not list(tmp_path.iterdir())
    assert exc.value.cache_info is None


def test_invalid_checksum(
    tmp_path,
    source_file,
    archive_bytes,
):
    invalid_file = source_file.model_copy(update={"checksum": "0" * 32})

    def handler(request):
        return httpx.Response(
            200,
            content=archive_bytes,
        )

    transport = httpx.MockTransport(handler)

    with httpx.Client(transport=transport) as client:
        collector = GdeltCollector(
            client,
            IngestionSettings(),
        )

        with pytest.raises(IntegrityError):
            collector.download(
                invalid_file,
                tmp_path,
            )

    assert not list(tmp_path.iterdir())


def test_invalid_size(
    tmp_path,
    source_file,
    archive_bytes,
):
    invalid_file = source_file.model_copy(update={"expected_size": len(archive_bytes) + 10})

    def handler(request):
        return httpx.Response(
            200,
            content=archive_bytes,
        )

    transport = httpx.MockTransport(handler)

    with httpx.Client(transport=transport) as client:
        collector = GdeltCollector(
            client,
            IngestionSettings(),
        )

        with pytest.raises(IntegrityError):
            collector.download(
                invalid_file,
                tmp_path,
            )

    assert not list(tmp_path.iterdir())


def test_corrupted_archive(
    tmp_path,
    source_file,
):
    content = b"This is not a ZIP archive"

    invalid_file = source_file.model_copy(
        update={
            "expected_size": len(content),
            "checksum": hashlib.md5(
                content,
                usedforsecurity=False,
            ).hexdigest(),
        }
    )

    def handler(request):
        return httpx.Response(
            200,
            content=content,
        )

    transport = httpx.MockTransport(handler)

    with httpx.Client(transport=transport) as client:
        collector = GdeltCollector(
            client,
            IngestionSettings(),
        )

        with pytest.raises(IntegrityError):
            collector.download(
                invalid_file,
                tmp_path,
            )

    assert not list(tmp_path.iterdir())


def test_network_timeout(
    tmp_path,
    source_file,
):
    def handler(request):
        raise httpx.ReadTimeout(
            "Simulated timeout",
            request=request,
        )

    transport = httpx.MockTransport(handler)

    with httpx.Client(transport=transport) as client:
        collector = GdeltCollector(
            client,
            IngestionSettings(),
        )

        with pytest.raises(DownloadError) as exc:
            collector.download(
                source_file,
                tmp_path,
            )

    assert exc.value.retryable is True
    assert exc.value.error_code == ErrorCode.SOURCE_TIMEOUT
    assert exc.value.http_status is None
    assert not list(tmp_path.iterdir())


def test_network_connection_failure(tmp_path, source_file):
    def handler(request):
        raise httpx.ConnectError(
            "Simulated connection failure",
            request=request,
        )

    transport = httpx.MockTransport(handler)

    with httpx.Client(transport=transport) as client:
        collector = GdeltCollector(
            client,
            IngestionSettings(),
        )

        with pytest.raises(DownloadError) as exc:
            collector.download(source_file, tmp_path)

    assert exc.value.error_code == ErrorCode.SOURCE_NETWORK_ERROR
    assert exc.value.retryable is True
    assert exc.value.http_status is None
    assert not list(tmp_path.iterdir())


def test_archive_size_limit(tmp_path, source_file):
    def handler(request):
        pytest.fail("HTTP request should not be performed")

    transport = httpx.MockTransport(handler)

    settings = IngestionSettings(
        max_archive_size=source_file.expected_size - 1,
    )

    with httpx.Client(transport=transport) as client:
        collector = GdeltCollector(client, settings)

        with pytest.raises(DownloadError) as exc:
            collector.download(source_file, tmp_path)

    assert exc.value.error_code == ErrorCode.ARCHIVE_SIZE_LIMIT
    assert exc.value.retryable is False
    assert not list(tmp_path.iterdir())


def test_uncompressed_archive_size_limit(
    tmp_path,
    source_file,
    archive_bytes,
):
    def handler(request):
        return httpx.Response(
            200,
            content=archive_bytes,
        )

    transport = httpx.MockTransport(handler)

    settings = IngestionSettings(
        max_uncompressed_size=1,
    )

    with httpx.Client(transport=transport) as client:
        collector = GdeltCollector(client, settings)

        with pytest.raises(IntegrityError) as exc:
            collector.download(source_file, tmp_path)

    assert exc.value.error_code == ErrorCode.ARCHIVE_SIZE_LIMIT
    assert exc.value.retryable is False
    assert not list(tmp_path.iterdir())


def test_local_directory_creation_failure(
    tmp_path,
    source_file,
    monkeypatch,
):
    def handler(request):
        pytest.fail("HTTP request should not be performed")

    def fail_mkdir(*args, **kwargs):
        raise PermissionError("Simulated permission denied")

    transport = httpx.MockTransport(handler)

    with httpx.Client(transport=transport) as client:
        collector = GdeltCollector(
            client,
            IngestionSettings(),
        )

        with monkeypatch.context() as patch:
            patch.setattr(Path, "mkdir", fail_mkdir)

            with pytest.raises(DownloadError) as exc:
                collector.download(source_file, tmp_path)

    assert exc.value.error_code == ErrorCode.LOCAL_IO_ERROR
    assert exc.value.retryable is False
    assert not list(tmp_path.iterdir())


CACHE_RECEIVED_AT = datetime(2026, 12, 15, 22, 58, 53, tzinfo=UTC)

GDELT_CACHE_HEADERS = {
    "Cache-Control": "public, max-age=3600",
    "Age": "1729",
    "Date": "Tue, 15 Dec 2026 22:30:04 GMT",
    "Expires": "Tue, 15 Dec 2026 23:30:04 GMT",
}


def test_download_extracts_real_gdelt_cache_metadata(
    tmp_path,
    source_file,
):
    def handler(request):
        return httpx.Response(
            404,
            headers=GDELT_CACHE_HEADERS,
        )

    with httpx.Client(
        transport=httpx.MockTransport(handler),
    ) as client:
        collector = GdeltCollector(
            client,
            IngestionSettings(),
        )

        with patch("services.ingestion.collectors.gdelt.datetime") as clock:
            clock.now.return_value = CACHE_RECEIVED_AT

            with pytest.raises(DownloadError) as exc:
                collector.download(source_file, tmp_path)

            clock.now.assert_called_once_with(UTC)

    error = exc.value

    assert error.http_status == 404
    assert error.retryable is True
    assert error.cache_info is not None

    cache = error.cache_info

    assert cache.age_seconds == 1729
    assert cache.freshness_lifetime_seconds == 3600
    assert cache.remaining_seconds == 1871
    assert cache.expires_at == datetime(2026, 12, 15, 23, 30, 4, tzinfo=UTC)

    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize(
    ("status", "retryable", "code"),
    [
        (404, True, ErrorCode.SOURCE_NOT_FOUND),
        (408, True, ErrorCode.SOURCE_TIMEOUT),
        (429, True, ErrorCode.SOURCE_RATE_LIMITED),
        (503, True, ErrorCode.SOURCE_UNAVAILABLE),
        (403, False, ErrorCode.SOURCE_ACCESS_DENIED),
        (400, False, ErrorCode.SOURCE_INVALID_REQUEST),
    ],
)
def test_http_error_preserves_cache_and_classification(
    tmp_path,
    source_file,
    status,
    retryable,
    code,
):
    def handler(request):
        return httpx.Response(
            status,
            headers={
                "Cache-Control": "public, max-age=3600",
                "Age": "600",
            },
        )

    with httpx.Client(
        transport=httpx.MockTransport(handler),
    ) as client:
        collector = GdeltCollector(
            client,
            IngestionSettings(),
        )

        with pytest.raises(DownloadError) as exc:
            collector.download(source_file, tmp_path)

    error = exc.value
    classified = ErrorClassifier.classify(error)

    assert error.http_status == status
    assert error.retryable is retryable
    assert error.cache_info is not None
    assert error.cache_info.remaining_seconds == 3000

    assert classified.code == code
    assert classified.retryable is retryable
    assert classified.cache_info is error.cache_info

    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize(
    "headers",
    [
        {},
        {"Age": "600"},
        {"Cache-Control": "max-age=invalid"},
        {"Cache-Control": "max-age=-1"},
        {"Cache-Control": "max-age=3600", "Age": "invalid"},
        {"Cache-Control": "no-store, max-age=3600"},
        {"Cache-Control": "no-cache, max-age=3600"},
        {"Cache-Control": "private, max-age=3600"},
        {"Cache-Control": "max-age=3600, max-age=1800"},
        {"Expires": "invalid"},
    ],
)
def test_download_handles_unusable_cache_headers(
    tmp_path,
    source_file,
    headers,
):
    def handler(request):
        return httpx.Response(
            404,
            headers=headers,
        )

    with httpx.Client(
        transport=httpx.MockTransport(handler),
    ) as client:
        collector = GdeltCollector(
            client,
            IngestionSettings(),
        )

        with pytest.raises(DownloadError) as exc:
            collector.download(source_file, tmp_path)

    assert exc.value.http_status == 404
    assert exc.value.retryable is True
    assert exc.value.cache_info is None

    assert not list(tmp_path.iterdir())


def test_download_preserves_expired_cache_metadata(
    tmp_path,
    source_file,
):
    def handler(request):
        return httpx.Response(
            404,
            headers={
                "Cache-Control": "public, max-age=3600",
                "Age": "4000",
            },
        )

    with httpx.Client(
        transport=httpx.MockTransport(handler),
    ) as client:
        collector = GdeltCollector(
            client,
            IngestionSettings(),
        )

        with pytest.raises(DownloadError) as exc:
            collector.download(source_file, tmp_path)

    assert exc.value.cache_info is not None
    assert exc.value.cache_info.remaining_seconds == 0
    assert exc.value.retryable is True


def test_download_uses_shared_cache_freshness(
    tmp_path,
    source_file,
):
    def handler(request):
        return httpx.Response(
            404,
            headers={
                "Cache-Control": ("public, max-age=3600, s-maxage=1800"),
                "Age": "600",
            },
        )

    with httpx.Client(
        transport=httpx.MockTransport(handler),
    ) as client:
        collector = GdeltCollector(
            client,
            IngestionSettings(),
        )

        with pytest.raises(DownloadError) as exc:
            collector.download(source_file, tmp_path)

    cache = exc.value.cache_info

    assert cache is not None
    assert cache.freshness_lifetime_seconds == 1800
    assert cache.remaining_seconds == 1200


def test_cache_expiration_uses_response_reception_time(
    tmp_path,
    source_file,
):
    def handler(request):
        return httpx.Response(
            404,
            headers={
                "Cache-Control": "max-age=3600",
                "Age": "600",
            },
        )

    with httpx.Client(
        transport=httpx.MockTransport(handler),
    ) as client:
        collector = GdeltCollector(
            client,
            IngestionSettings(),
        )

        with patch("services.ingestion.collectors.gdelt.datetime") as clock:
            clock.now.return_value = CACHE_RECEIVED_AT

            with pytest.raises(DownloadError) as exc:
                collector.download(source_file, tmp_path)

    cache = exc.value.cache_info

    assert cache is not None
    assert cache.expires_at == (CACHE_RECEIVED_AT + timedelta(seconds=3000))


def test_cached_http_error_does_not_trigger_extra_requests(
    tmp_path,
    source_file,
):
    requests = []

    def handler(request):
        requests.append(request)

        return httpx.Response(
            404,
            headers={
                "Cache-Control": "public, max-age=3600",
                "Age": "600",
            },
        )

    with httpx.Client(
        transport=httpx.MockTransport(handler),
    ) as client:
        collector = GdeltCollector(
            client,
            IngestionSettings(),
        )

        with pytest.raises(DownloadError):
            collector.download(source_file, tmp_path)

    assert len(requests) == 1
    assert requests[0].method == "GET"
    assert str(requests[0].url) == str(source_file.url)
    assert requests[0].headers["Accept-Encoding"] == "identity"

    assert not list(tmp_path.iterdir())


def test_successful_download_does_not_parse_cache_headers(
    tmp_path,
    source_file,
    archive_bytes,
):
    def handler(request):
        return httpx.Response(
            200,
            content=archive_bytes,
            headers={
                "Cache-Control": "public, max-age=3600",
                "Age": "600",
            },
        )

    with httpx.Client(
        transport=httpx.MockTransport(handler),
    ) as client:
        collector = GdeltCollector(
            client,
            IngestionSettings(),
        )

        with patch("services.ingestion.collectors.gdelt.parse_http_cache") as parser:
            path = collector.download(source_file, tmp_path)

            parser.assert_not_called()

    assert path.read_bytes() == archive_bytes
    assert not list(tmp_path.glob("*.part"))


def test_network_failure_does_not_parse_cache_headers(
    tmp_path,
    source_file,
):
    def handler(request):
        raise httpx.ConnectError(
            "Simulated connection failure",
            request=request,
        )

    with httpx.Client(
        transport=httpx.MockTransport(handler),
    ) as client:
        collector = GdeltCollector(
            client,
            IngestionSettings(),
        )

        with patch("services.ingestion.collectors.gdelt.parse_http_cache") as parser:
            with pytest.raises(DownloadError) as exc:
                collector.download(source_file, tmp_path)

            parser.assert_not_called()

    assert exc.value.cache_info is None
    assert exc.value.retryable is True
    assert not list(tmp_path.iterdir())


def test_cache_metadata_collection_is_independent_of_retry_flag(
    tmp_path,
    source_file,
):
    def handler(request):
        return httpx.Response(
            404,
            headers={
                "Cache-Control": "max-age=3600",
                "Age": "600",
            },
        )

    settings = IngestionSettings(
        retry_cache_aware_enabled=False,
    )

    with httpx.Client(
        transport=httpx.MockTransport(handler),
    ) as client:
        collector = GdeltCollector(client, settings)

        with pytest.raises(DownloadError) as exc:
            collector.download(source_file, tmp_path)

    assert exc.value.cache_info is not None
    assert exc.value.cache_info.remaining_seconds == 3000
