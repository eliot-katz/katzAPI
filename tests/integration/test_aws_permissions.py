import os
import uuid

import boto3
import pytest
from botocore.exceptions import ClientError

pytestmark = pytest.mark.aws

REGION = "eu-north-1"
SUFFIX = os.getenv("AWS_ACCOUNT_SUFFIX", "985236859168")
BUCKETS = [f"industriascope-dev-{layer}-{SUFFIX}" for layer in ("bronze", "silver", "gold")]
BRONZE = BUCKETS[0]
TEST_PREFIX = "_pytest/"


@pytest.fixture(scope="module")
def session():
    s = boto3.Session(
        profile_name=os.getenv("AWS_TEST_PROFILE", "industriascope"),
        region_name=REGION,
    )
    try:
        s.client("sts").get_caller_identity()
    except Exception as exc:
        pytest.skip(f"Session AWS indisponible (aws sso login ?) : {exc}")
    return s


@pytest.fixture(scope="module")
def s3(session):
    return session.client("s3")


def test_uses_developer_role(session):
    arn = session.client("sts").get_caller_identity()["Arn"]
    assert "AWSReservedSSO_IndustriaScopeDeveloper" in arn


@pytest.mark.parametrize("bucket", BUCKETS)
def test_head_bucket_allowed(s3, bucket):
    s3.head_bucket(Bucket=bucket)


@pytest.mark.parametrize("bucket", BUCKETS)
def test_list_objects_allowed(s3, bucket):
    s3.list_objects_v2(Bucket=bucket, MaxKeys=1)


def test_put_and_get_object_allowed(s3):
    key = f"{TEST_PREFIX}{uuid.uuid4()}.txt"
    s3.put_object(Bucket=BRONZE, Key=key, Body=b"test")
    body = s3.get_object(Bucket=BRONZE, Key=key)["Body"].read()
    assert body == b"test"


def _assert_denied(exc_info):
    assert exc_info.value.response["Error"]["Code"] in ("AccessDenied", "403")


def test_get_bucket_policy_denied(s3):
    with pytest.raises(ClientError) as exc:
        s3.get_bucket_policy(Bucket=BRONZE)
    _assert_denied(exc)


def test_delete_object_denied(s3):
    with pytest.raises(ClientError) as exc:
        s3.delete_object(Bucket=BRONZE, Key=f"{TEST_PREFIX}anything.txt")
    _assert_denied(exc)


def test_create_bucket_denied(s3):
    with pytest.raises(ClientError) as exc:
        s3.create_bucket(
            Bucket=f"industriascope-dev-tmp-{uuid.uuid4().hex[:8]}",
            CreateBucketConfiguration={"LocationConstraint": REGION},
        )
    _assert_denied(exc)


def test_list_all_buckets_denied(s3):
    with pytest.raises(ClientError) as exc:
        s3.list_buckets()
    _assert_denied(exc)
