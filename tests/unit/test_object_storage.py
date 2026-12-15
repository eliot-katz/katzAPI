from unittest.mock import MagicMock, call, patch

import pytest
from botocore.exceptions import ClientError

from services.api.app.config import Settings
from services.api.app.services.object_storage import (
    check_s3_connection,
    get_s3_client,
)

MODULE = "services.api.app.services.object_storage"


def test_get_s3_client_local():
    settings = Settings(
        storage_backend="local",
        s3_endpoint_url="http://minio:9000",
        s3_access_key="test-access-key",
        s3_secret_key="test-secret-key",
        s3_region="eu-north-1",
    )

    with patch(f"{MODULE}.boto3.client") as client:
        result = get_s3_client(settings)

    args, kwargs = client.call_args

    assert args == ("s3",)
    assert kwargs["endpoint_url"] == "http://minio:9000"
    assert kwargs["region_name"] == "eu-north-1"
    assert kwargs["aws_access_key_id"] == "test-access-key"
    assert kwargs["aws_secret_access_key"] == "test-secret-key"
    assert result is client.return_value


def test_get_s3_client_aws():
    settings = Settings(
        storage_backend="aws",
        s3_endpoint_url=None,
        s3_access_key="",
        s3_secret_key="",
        s3_region="eu-north-1",
    )

    with patch(f"{MODULE}.boto3.client") as client:
        get_s3_client(settings)

    _, kwargs = client.call_args

    assert kwargs["region_name"] == "eu-north-1"
    assert "endpoint_url" not in kwargs
    assert "aws_access_key_id" not in kwargs
    assert "aws_secret_access_key" not in kwargs


def test_check_s3_connection_bucket_not_found():
    settings = Settings()
    client = MagicMock()
    client.head_bucket.side_effect = ClientError(
        {"Error": {"Code": "404", "Message": "Not Found"}}, "HeadBucket"
    )

    with (
        patch(f"{MODULE}.get_s3_client", return_value=client),
        pytest.raises(ClientError) as exc,
    ):
        check_s3_connection(settings)

    assert exc.value.response["Error"]["Code"] == "404"
    client.close.assert_called_once()


def test_check_s3_connection_stops_at_first_failure():
    settings = Settings(s3_bucket_bronze="bronze", s3_bucket_silver="silver", s3_bucket_gold="gold")
    client = MagicMock()
    client.head_bucket.side_effect = ClientError(
        {"Error": {"Code": "403", "Message": "Denied"}}, "HeadBucket"
    )

    with patch(f"{MODULE}.get_s3_client", return_value=client), pytest.raises(ClientError):
        check_s3_connection(settings)

    assert client.head_bucket.call_args_list == [call(Bucket="bronze")]


def test_check_s3_connection_success():
    settings = Settings(
        s3_bucket_bronze="bronze",
        s3_bucket_silver="silver",
        s3_bucket_gold="gold",
    )

    client = MagicMock()

    with patch(
        f"{MODULE}.get_s3_client",
        return_value=client,
    ):
        result = check_s3_connection(settings)

    assert result is True

    assert client.head_bucket.call_args_list == [
        call(Bucket="bronze"),
        call(Bucket="silver"),
        call(Bucket="gold"),
    ]

    client.close.assert_called_once()


def test_check_s3_connection_failure():
    settings = Settings()
    client = MagicMock()

    client.head_bucket.side_effect = ClientError(
        {
            "Error": {
                "Code": "403",
                "Message": "Access denied",
            }
        },
        "HeadBucket",
    )

    with (
        patch(
            f"{MODULE}.get_s3_client",
            return_value=client,
        ),
        pytest.raises(ClientError),
    ):
        check_s3_connection(settings)

    client.close.assert_called_once()
