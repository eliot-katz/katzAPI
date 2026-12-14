import pytest

from services.ingestion.orchestration.target import IngestionTarget


def test_local_target_identity():
    target = IngestionTarget(
        backend="local",
        environment="dev",
        bucket="bronze",
    )

    assert target.target_id == "local:dev:bronze"


def test_aws_target_identity():
    target = IngestionTarget(
        backend="aws",
        environment="dev",
        bucket="industriascope-dev-bronze",
    )

    assert target.target_id == ("aws:dev:industriascope-dev-bronze")


def test_backend_isolation():
    local = IngestionTarget("local", "dev", "bronze")
    aws = IngestionTarget("aws", "dev", "bronze")

    assert local.target_id != aws.target_id


def test_environment_isolation():
    dev = IngestionTarget("local", "dev", "bronze")
    prod = IngestionTarget("local", "prod", "bronze")

    assert dev.target_id != prod.target_id


def test_bucket_isolation():
    first = IngestionTarget("local", "dev", "bronze")
    second = IngestionTarget("local", "dev", "bronze-alt")

    assert first.target_id != second.target_id


@pytest.mark.parametrize(
    ("environment", "bucket"),
    [
        ("", "bronze"),
        ("dev", ""),
        ("dev:prod", "bronze"),
        ("dev", "bronze:other"),
        (" dev", "bronze"),
        ("dev", "bronze "),
    ],
)
def test_invalid_target(environment, bucket):
    with pytest.raises(ValueError):
        IngestionTarget("local", environment, bucket)


def test_invalid_backend():
    with pytest.raises(ValueError, match="Unsupported"):
        IngestionTarget("unknown", "dev", "bronze")
