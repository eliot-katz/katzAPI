import boto3
from botocore.config import Config


def create_s3_client(
    *,
    region: str,
    endpoint_url: str | None = None,
    access_key: str | None = None,
    secret_key: str | None = None,
    profile_name: str | None = None,
):
    if bool(access_key) != bool(secret_key):
        raise ValueError("Incomplete S3 credentials")

    if profile_name and access_key:
        raise ValueError("Cannot combine AWS profile and explicit credentials")

    session = boto3.Session(
        profile_name=profile_name,
        region_name=region,
    )

    options = {
        "config": Config(
            connect_timeout=5,
            read_timeout=60,
            retries={
                "mode": "standard",
                "total_max_attempts": 3,
            },
            s3={"addressing_style": ("path" if endpoint_url else "auto")},
        )
    }

    if endpoint_url:
        options["endpoint_url"] = endpoint_url

    if access_key and secret_key:
        options["aws_access_key_id"] = access_key
        options["aws_secret_access_key"] = secret_key

    return session.client("s3", **options)
