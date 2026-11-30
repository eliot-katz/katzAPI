import os

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError


def main():
    client = boto3.client(
        "s3",
        endpoint_url=os.environ["S3_ENDPOINT_URL"],
        aws_access_key_id=os.environ["S3_ACCESS_KEY"],
        aws_secret_access_key=os.environ["S3_SECRET_KEY"],
        region_name=os.environ["S3_REGION"],
        config=Config(
            connect_timeout=5,
            read_timeout=5,
            s3={"addressing_style": "path"},
        ),
    )

    buckets = [
        os.environ["S3_BUCKET_BRONZE"],
        os.environ["S3_BUCKET_SILVER"],
        os.environ["S3_BUCKET_GOLD"],
    ]

    try:
        for bucket in buckets:
            try:
                client.head_bucket(Bucket=bucket)
                print(f"Bucket already exists: {bucket}")

            except ClientError as exc:
                status = exc.response["ResponseMetadata"]["HTTPStatusCode"]

                if status != 404:
                    raise

                client.create_bucket(Bucket=bucket)
                print(f"Bucket created: {bucket}")

        print("Object storage initialization completed.")

    finally:
        client.close()


if __name__ == "__main__":
    main()
