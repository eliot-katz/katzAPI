import hashlib
import io
import zipfile
from datetime import UTC, datetime
from pathlib import Path

import httpx
import pytest

from services.ingestion.collectors.gdelt import GdeltCollector
from services.ingestion.config import IngestionSettings
from services.ingestion.exceptions import (
    DownloadError,
    IntegrityError,
)
from services.ingestion.reliability.error_classifier import ErrorCode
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
