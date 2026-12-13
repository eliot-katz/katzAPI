import hashlib
from datetime import UTC, datetime
from unittest.mock import MagicMock

import pytest
from botocore.exceptions import ClientError

from services.ingestion.exceptions import (
    StorageConflictError,
    StorageError,
)
from services.ingestion.storage.s3 import S3StorageBackend
from shared.contracts.ingestion import SourceFile

CONTENT = b"Simulated validated archive"


def client_error(status: int) -> ClientError:
    return ClientError(
        {
            "Error": {
                "Code": str(status),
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
    client.head_object.side_effect = client_error(403)

    with pytest.raises(StorageError):
        storage.exists(source_file)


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


def test_invalid_local_archive(storage, client, source_file, tmp_path):
    client.head_object.side_effect = client_error(404)

    path = tmp_path / source_file.filename
    path.write_bytes(b"Invalid content")

    with pytest.raises(StorageError):
        storage.store(source_file, path)

    client.put_object.assert_not_called()


def test_close(storage, client):
    storage.close()

    client.close.assert_called_once()
