import base64
import hashlib
import logging
from datetime import UTC, datetime
from pathlib import Path

from botocore.exceptions import BotoCoreError, ClientError

from services.ingestion.exceptions import (
    StorageConflictError,
    StorageError,
)
from services.ingestion.storage.base import StorageBackend
from shared.contracts.ingestion import SourceFile

logger = logging.getLogger(__name__)


class S3StorageBackend(StorageBackend):
    def __init__(self, client, bucket: str):
        self.client = client
        self.bucket = bucket

    @staticmethod
    def build_metadata(
        source_file: SourceFile,
    ) -> dict[str, str]:
        return {
            "source": source_file.source.value,
            "dataset": source_file.dataset.value,
            "publication-timestamp": (source_file.publication_timestamp.isoformat()),
            "source-url": str(source_file.url),
            "source-md5": source_file.checksum,
            "file-id": source_file.file_id,
            "ingested-at": datetime.now(UTC).isoformat(),
        }

    def exists(self, source_file: SourceFile) -> bool:
        try:
            response = self.client.head_object(
                Bucket=self.bucket,
                Key=source_file.object_key,
            )

        except ClientError as exc:
            status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")

            if status == 404:
                return False

            error = exc.response.get("Error", {})
            error_code = error.get("Code", "Unknown")
            error_message = error.get("Message", "Unknown error")

            raise StorageError(
                f"Unable to inspect {source_file.file_id} | "
                f"Bucket: {self.bucket} | "
                f"HTTP status: {status} | "
                f"AWS error: {error_code} | "
                f"Message: {error_message}"
            ) from exc

        except BotoCoreError as exc:
            raise StorageError("S3 connection failure") from exc

        metadata = response.get("Metadata", {})

        if (
            response["ContentLength"] != source_file.expected_size
            or metadata.get("source-md5") != source_file.checksum
            or metadata.get("file-id") != source_file.file_id
        ):
            raise StorageConflictError(f"Existing object conflicts with {source_file.file_id}")

        return True

    def store(
        self,
        source_file: SourceFile,
        path: Path,
    ) -> bool:
        if self.exists(source_file):
            return False

        try:
            with path.open("rb") as archive:
                checksum = hashlib.file_digest(
                    archive,
                    lambda: hashlib.md5(usedforsecurity=False),
                ).hexdigest()

                if (
                    path.stat().st_size != source_file.expected_size
                    or checksum != source_file.checksum
                ):
                    raise StorageError("Local archive does not match manifest")

                archive.seek(0)

                self.client.put_object(
                    Bucket=self.bucket,
                    Key=source_file.object_key,
                    Body=archive,
                    ContentLength=source_file.expected_size,
                    ContentType="application/zip",
                    ContentMD5=base64.b64encode(bytes.fromhex(source_file.checksum)).decode(
                        "ascii"
                    ),
                    Metadata=self.build_metadata(source_file),
                    IfNoneMatch="*",
                )

        except ClientError as exc:
            status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")

            error = exc.response.get("Error", {})
            error_code = error.get("Code", "Unknown")
            error_message = error.get("Message", "Unknown error")

            if status in {409, 412}:
                if self.exists(source_file):
                    return False

            raise StorageError(
                f"Unable to store {source_file.file_id} | "
                f"Bucket: {self.bucket} | "
                f"HTTP status: {status} | "
                f"AWS error: {error_code} | "
                f"Message: {error_message}"
            ) from exc

        except (BotoCoreError, OSError) as exc:
            raise StorageError(f"Storage failure: {source_file.file_id}") from exc

        logger.info(
            "Stored s3://%s/%s",
            self.bucket,
            source_file.object_key,
        )

        return True

    def close(self) -> None:
        self.client.close()
