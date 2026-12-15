import hashlib
from datetime import UTC, datetime
from unittest.mock import MagicMock

import pytest
from botocore.exceptions import (
    ClientError,
    EndpointConnectionError,
    ParamValidationError,
)

from services.ingestion.exceptions import (
    StorageConflictError,
    StorageError,
)
from services.ingestion.reliability.error_classifier import ErrorCode
from services.ingestion.storage.s3 import S3StorageBackend
from shared.contracts.ingestion import SourceFile

CONTENT = b"Simulated validated archive"


def client_error(
    status: int,
    provider_code: str | None = None,
) -> ClientError:
    return ClientError(
        {
            "Error": {
                "Code": (provider_code if provider_code is not None else str(status)),
                "Message": "Simulated S3 error",
            },
            "ResponseMetadata": {
                "HTTPStatusCode": status,
            },
        },
        "S3Operation",
    )


@pytest.fixture
def source_file():
    filename = "20261213183000.mentions.CSV.zip"

    return SourceFile(
        source="gdelt",
        dataset="mentions",
        publication_timestamp=datetime(
            2026,
            12,
            13,
            18,
            30,
            tzinfo=UTC,
        ),
        filename=filename,
        url=(f"https://data.gdeltproject.org/gdeltv2/{filename}"),
        expected_size=len(CONTENT),
        checksum=hashlib.md5(
            CONTENT,
            usedforsecurity=False,
        ).hexdigest(),
    )


@pytest.fixture
def client():
    return MagicMock()


@pytest.fixture
def storage(client):
    return S3StorageBackend(client, "bronze")


@pytest.fixture
def matching_object(source_file):
    return {
        "ContentLength": source_file.expected_size,
        "Metadata": {
            "source-md5": source_file.checksum,
            "file-id": source_file.file_id,
        },
    }


def test_object_exists(storage, client, source_file, matching_object):
    client.head_object.return_value = matching_object

    assert storage.exists(source_file)


def test_object_not_found(storage, client, source_file):
    client.head_object.side_effect = client_error(404)

    assert not storage.exists(source_file)


def test_permission_denied(storage, client, source_file):
    client.head_object.side_effect = client_error(
        403,
        "AccessDenied",
    )

    with pytest.raises(StorageError) as exc:
        storage.exists(source_file)

    assert exc.value.http_status == 403
    assert exc.value.provider_code == "AccessDenied"


def test_object_conflict(storage, client, source_file, matching_object):
    matching_object["ContentLength"] += 1
    client.head_object.return_value = matching_object

    with pytest.raises(StorageConflictError):
        storage.exists(source_file)


def test_store_new_object(storage, client, source_file, tmp_path):
    client.head_object.side_effect = client_error(404)

    path = tmp_path / source_file.filename
    path.write_bytes(CONTENT)

    assert storage.store(source_file, path)

    client.put_object.assert_called_once()

    kwargs = client.put_object.call_args.kwargs

    assert kwargs["Bucket"] == "bronze"
    assert kwargs["Key"] == source_file.object_key
    assert kwargs["IfNoneMatch"] == "*"
    assert kwargs["ContentLength"] == len(CONTENT)


def test_skip_existing_object(storage, client, source_file, matching_object, tmp_path):
    client.head_object.return_value = matching_object

    path = tmp_path / source_file.filename

    assert not storage.store(source_file, path)

    client.put_object.assert_not_called()


def test_concurrent_upload(storage, client, source_file, matching_object, tmp_path):
    client.head_object.side_effect = [
        client_error(404),
        matching_object,
    ]

    client.put_object.side_effect = client_error(412)

    path = tmp_path / source_file.filename
    path.write_bytes(CONTENT)

    assert not storage.store(source_file, path)


def test_invalid_local_archive(
    storage,
    client,
    source_file,
    tmp_path,
):
    client.head_object.side_effect = client_error(404)

    path = tmp_path / source_file.filename
    path.write_bytes(b"Invalid content")

    with pytest.raises(StorageError) as exc:
        storage.store(source_file, path)

    assert exc.value.error_code == ErrorCode.STORAGE_INTEGRITY_ERROR

    client.put_object.assert_not_called()


def test_close(storage, client):
    storage.close()

    client.close.assert_called_once()


@pytest.mark.parametrize(
    ("status", "provider_code"),
    [
        (403, "AccessDenied"),
        (404, "NoSuchBucket"),
        (503, "SlowDown"),
        (503, "ServiceUnavailable"),
        (400, "ExpiredToken"),
        (400, "InvalidArgument"),
    ],
)
def test_head_provider_error_propagation(
    storage,
    client,
    source_file,
    status,
    provider_code,
):
    client.head_object.side_effect = client_error(
        status,
        provider_code,
    )

    with pytest.raises(StorageError) as exc:
        storage.exists(source_file)

    assert exc.value.http_status == status
    assert exc.value.provider_code == provider_code


@pytest.mark.parametrize(
    "provider_code",
    [
        "404",
        "NotFound",
        "NoSuchKey",
    ],
)
def test_missing_object_provider_codes(
    storage,
    client,
    source_file,
    provider_code,
):
    client.head_object.side_effect = client_error(
        404,
        provider_code,
    )

    assert storage.exists(source_file) is False


@pytest.mark.parametrize(
    ("status", "provider_code"),
    [
        (403, "AccessDenied"),
        (503, "SlowDown"),
        (503, "ServiceUnavailable"),
        (400, "InvalidArgument"),
    ],
)
def test_put_provider_error_propagation(
    storage,
    client,
    source_file,
    tmp_path,
    status,
    provider_code,
):
    client.head_object.side_effect = client_error(
        404,
        "NoSuchKey",
    )

    client.put_object.side_effect = client_error(
        status,
        provider_code,
    )

    path = tmp_path / source_file.filename
    path.write_bytes(CONTENT)

    with pytest.raises(StorageError) as exc:
        storage.store(source_file, path)

    assert exc.value.http_status == status
    assert exc.value.provider_code == provider_code

    client.put_object.assert_called_once()
    assert path.exists()


def test_head_network_failure(
    storage,
    client,
    source_file,
):
    client.head_object.side_effect = EndpointConnectionError(
        endpoint_url="http://localhost:9000",
    )

    with pytest.raises(StorageError) as exc:
        storage.exists(source_file)

    assert exc.value.error_code == ErrorCode.STORAGE_NETWORK_ERROR
    assert exc.value.http_status is None
    assert exc.value.provider_code is None


def test_put_network_failure(
    storage,
    client,
    source_file,
    tmp_path,
):
    client.head_object.side_effect = client_error(404)

    client.put_object.side_effect = EndpointConnectionError(
        endpoint_url="http://localhost:9000",
    )

    path = tmp_path / source_file.filename
    path.write_bytes(CONTENT)

    with pytest.raises(StorageError) as exc:
        storage.store(source_file, path)

    assert exc.value.error_code == ErrorCode.STORAGE_NETWORK_ERROR
    assert exc.value.http_status is None
    assert exc.value.provider_code is None

    assert path.exists()


def test_unknown_sdk_failure(
    storage,
    client,
    source_file,
):
    client.head_object.side_effect = ParamValidationError(
        report="Simulated SDK validation error",
    )

    with pytest.raises(StorageError) as exc:
        storage.exists(source_file)

    assert exc.value.error_code is None
    assert exc.value.http_status is None
    assert exc.value.provider_code is None


def test_missing_local_archive(
    storage,
    client,
    source_file,
    tmp_path,
):
    client.head_object.side_effect = client_error(404)

    path = tmp_path / source_file.filename

    with pytest.raises(StorageError) as exc:
        storage.store(source_file, path)

    assert exc.value.error_code == ErrorCode.LOCAL_IO_ERROR

    client.put_object.assert_not_called()


@pytest.mark.parametrize(
    ("status", "provider_code"),
    [
        (409, "ConditionalRequestConflict"),
        (412, "PreconditionFailed"),
    ],
)
def test_unresolved_conditional_upload_conflict(
    storage,
    client,
    source_file,
    tmp_path,
    status,
    provider_code,
):
    client.head_object.side_effect = [
        client_error(404),
        client_error(404),
    ]

    client.put_object.side_effect = client_error(
        status,
        provider_code,
    )

    path = tmp_path / source_file.filename
    path.write_bytes(CONTENT)

    with pytest.raises(StorageError) as exc:
        storage.store(source_file, path)

    assert exc.value.http_status == status
    assert exc.value.provider_code == provider_code

    assert client.head_object.call_count == 2
    client.put_object.assert_called_once()
    assert path.exists()
