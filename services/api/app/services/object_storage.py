import boto3
from botocore.config import Config

from ..config import Settings


def get_s3_client(settings: Settings):
    if settings.storage_backend == "local":
        return boto3.client(
            "s3",
            endpoint_url=settings.s3_endpoint_url,
            aws_access_key_id=(settings.s3_access_key.get_secret_value()),
            aws_secret_access_key=(settings.s3_secret_key.get_secret_value()),
            region_name=settings.s3_region,
            config=Config(
                connect_timeout=3,
                read_timeout=3,
                retries={"total_max_attempts": 1},
                s3={"addressing_style": "path"},
            ),
        )

    return boto3.client(
        "s3",
        region_name=settings.s3_region,
        config=Config(
            connect_timeout=5,
            read_timeout=10,
            retries={
                "mode": "standard",
                "total_max_attempts": 3,
            },
        ),
    )


def check_s3_connection(settings: Settings) -> bool:
    client = get_s3_client(settings)

    try:
        for bucket in (
            settings.s3_bucket_bronze,
            settings.s3_bucket_silver,
            settings.s3_bucket_gold,
        ):
            client.head_bucket(Bucket=bucket)

        return True
    finally:
        client.close()
