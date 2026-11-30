import boto3
from botocore.config import Config

from ..config import Settings


def get_s3_client(settings: Settings):
    options = {
        "region_name": settings.s3_region,
        "config": Config(
            connect_timeout=3,
            read_timeout=3,
            retries={"total_max_attempts": 1},
        ),
    }

    if settings.s3_endpoint_url:
        options["endpoint_url"] = settings.s3_endpoint_url

    if settings.s3_access_key.get_secret_value():
        options["aws_access_key_id"] = settings.s3_access_key.get_secret_value()

    if settings.s3_secret_key.get_secret_value():
        options["aws_secret_access_key"] = settings.s3_secret_key.get_secret_value()

    return boto3.client("s3", **options)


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
