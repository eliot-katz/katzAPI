import base64
import hashlib
import logging
from datetime import UTC, datetime
from pathlib import Path

from botocore.exceptions import (
    BotoCoreError,
    ClientError,
    HTTPClientError,
)
from botocore.exceptions import (
    ConnectionError as BotoConnectionError,
)

from services.ingestion.exceptions import (
    StorageConflictError,
    StorageError,
)
from services.ingestion.reliability.error_classifier import ErrorCode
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

    @staticmethod
    def _wrap_client_error(
        error: ClientError,
        *,
        message: str,
    ) -> StorageError:
        """Preserve structured provider error information."""

        status = error.response.get(
            "ResponseMetadata",
            {},
        ).get("HTTPStatusCode")

        provider_code = error.response.get(
            "Error",
            {},
        ).get("Code")

        return StorageError(
            message,
            http_status=status,
            provider_code=provider_code,
        )

    @staticmethod
    def _wrap_sdk_error(
        error: BotoCoreError,
        *,
        message: str,
    ) -> StorageError:
        """Distinguish transport errors from unknown SDK failures."""

        error_code = None

        if isinstance(
            error,
            (BotoConnectionError, HTTPClientError),
        ):
            error_code = ErrorCode.STORAGE_NETWORK_ERROR

        return StorageError(
            message,
            error_code=error_code,
        )

    def exists(self, source_file: SourceFile) -> bool:
        try:
            response = self.client.head_object(
                Bucket=self.bucket,
                Key=source_file.object_key,
            )

        except ClientError as exc:
            status = exc.response.get(
                "ResponseMetadata",
                {},
            ).get("HTTPStatusCode")

            provider_code = exc.response.get(
                "Error",
                {},
            ).get("Code")

            if status == 404 and provider_code in {
                None,
                "404",
                "NotFound",
                "NoSuchKey",
            }:
                return False

            raise self._wrap_client_error(
                exc,
                message=f"Unable to inspect {source_file.file_id}",
            ) from exc

        except BotoCoreError as exc:
            raise self._wrap_sdk_error(
                exc,
                message="S3 inspection failed",
            ) from exc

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
                    raise StorageError(
                        "Local archive does not match manifest",
                        error_code=ErrorCode.STORAGE_INTEGRITY_ERROR,
                    )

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
            status = exc.response.get(
                "ResponseMetadata",
                {},
            ).get("HTTPStatusCode")

            if status in {409, 412}:
                if self.exists(source_file):
                    return False

            raise self._wrap_client_error(
                exc,
                message=f"Unable to store {source_file.file_id}",
            ) from exc

        except BotoCoreError as exc:
            raise self._wrap_sdk_error(
                exc,
                message=f"S3 storage failure: {source_file.file_id}",
            ) from exc

        except OSError as exc:
            raise StorageError(
                f"Local archive failure: {source_file.file_id}",
                error_code=ErrorCode.LOCAL_IO_ERROR,
            ) from exc

        logger.info(
            "Stored s3://%s/%s",
            self.bucket,
            source_file.object_key,
        )

        return True

    def close(self) -> None:
        self.client.close()
