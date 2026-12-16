import hashlib
import logging
import re
import tempfile
import zipfile
from collections import defaultdict
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

import httpx
from pydantic import ValidationError

from services.ingestion.collectors.base import BaseCollector
from services.ingestion.config import IngestionSettings
from services.ingestion.exceptions import (
    DiscoveryError,
    DownloadError,
    IntegrityError,
    ManifestParseError,
)
from services.ingestion.reliability.error_classifier import ErrorCode
from services.ingestion.reliability.http_cache import parse_http_cache
from shared.contracts.ingestion import (
    DatasetType,
    DataSource,
    PublicationBatch,
    SourceFile,
)

logger = logging.getLogger(__name__)

GDELT_HOST = "data.gdeltproject.org"

FILENAME_PATTERN = re.compile(
    r"^(?P<timestamp>\d{14})"
    r"\.(?P<suffix>export\.CSV|mentions\.CSV|gkg\.csv)"
    r"\.zip$"
)

DATASET_MAPPING = {
    "export.CSV": DatasetType.EVENTS,
    "mentions.CSV": DatasetType.MENTIONS,
    "gkg.csv": DatasetType.GKG,
}


class GdeltCollector(BaseCollector):
    def __init__(
        self,
        client: httpx.Client,
        settings: IngestionSettings,
    ):
        self.client = client
        self.settings = settings

    @staticmethod
    def normalize_url(url: str) -> str:
        parsed = urlsplit(url)

        if (
            parsed.scheme not in {"http", "https"}
            or parsed.netloc != GDELT_HOST
            or not parsed.path.startswith("/gdeltv2/")
            or parsed.query
            or parsed.fragment
        ):
            raise ManifestParseError(f"Unexpected GDELT URL: {url}")

        return urlunsplit(("https", parsed.netloc, parsed.path, "", ""))

    def parse_manifest_line(self, line: str) -> SourceFile:
        parts = line.split()

        if len(parts) != 3:
            raise ManifestParseError(f"Invalid manifest line: {line}")

        size, checksum, raw_url = parts
        url = self.normalize_url(raw_url)

        filename = Path(urlsplit(url).path).name

        match = FILENAME_PATTERN.fullmatch(filename)

        if match is None:
            raise ManifestParseError(f"Unexpected filename: {filename}")

        try:
            timestamp = datetime.strptime(
                match.group("timestamp"),
                "%Y%m%d%H%M%S",
            ).replace(tzinfo=UTC)

            dataset = DATASET_MAPPING[match.group("suffix")]

            return SourceFile(
                source=DataSource.GDELT,
                dataset=dataset,
                publication_timestamp=timestamp,
                filename=filename,
                url=url,
                expected_size=int(size),
                checksum=checksum,
            )

        except (ValueError, ValidationError) as exc:
            raise ManifestParseError(f"Invalid metadata for {filename}") from exc

    def parse_manifest(
        self,
        content: str,
    ) -> list[PublicationBatch]:
        grouped_files = defaultdict(list)

        for line in content.splitlines():
            if not line.strip():
                continue

            source_file = self.parse_manifest_line(line)

            grouped_files[source_file.publication_timestamp].append(source_file)

        if not grouped_files:
            raise ManifestParseError("Empty manifest")

        try:
            return [
                PublicationBatch(
                    source=DataSource.GDELT,
                    publication_timestamp=timestamp,
                    files=files,
                )
                for timestamp, files in sorted(grouped_files.items())
            ]

        except ValidationError as exc:
            raise ManifestParseError("Invalid publication batch") from exc

    def discover_latest(self) -> list[PublicationBatch]:
        url = f"{self.settings.gdelt_base_url.rstrip('/')}/lastupdate.txt"

        url = self.normalize_url(url)

        logger.info("Discovering latest GDELT publications")

        try:
            response = self.client.get(
                url,
                follow_redirects=False,
            )
            response.raise_for_status()

        except httpx.HTTPError as exc:
            raise DiscoveryError("Unable to retrieve GDELT manifest") from exc

        batches = self.parse_manifest(response.text)

        logger.info(
            "Discovered %d publication batches",
            len(batches),
        )

        return batches

    def validate_archive(
        self,
        path: Path,
        source_file: SourceFile,
    ) -> None:
        try:
            with zipfile.ZipFile(path) as archive:
                members = archive.infolist()

                expected_member = source_file.filename.removesuffix(".zip")

                if (
                    len(members) != 1
                    or members[0].filename != expected_member
                    or members[0].is_dir()
                ):
                    raise IntegrityError("Unexpected archive contents")

                uncompressed_size = members[0].file_size

                if uncompressed_size > self.settings.max_uncompressed_size:
                    raise IntegrityError(
                        "Uncompressed archive exceeds size limit",
                        retryable=False,
                        error_code=ErrorCode.ARCHIVE_SIZE_LIMIT,
                    )

                corrupted_member = archive.testzip()

                if corrupted_member is not None:
                    raise IntegrityError(f"Corrupted ZIP member: {corrupted_member}")

        except (zipfile.BadZipFile, RuntimeError) as exc:
            raise IntegrityError("Invalid ZIP archive") from exc

    def download(
        self,
        source_file: SourceFile,
        destination: Path,
    ) -> Path:
        if source_file.expected_size > self.settings.max_archive_size:
            raise DownloadError(
                "Archive exceeds configured size limit",
                error_code=ErrorCode.ARCHIVE_SIZE_LIMIT,
            )

        url = self.normalize_url(str(source_file.url))

        final_path = destination / source_file.filename
        temporary_path = None

        checksum = hashlib.md5(usedforsecurity=False)
        downloaded_bytes = 0

        try:
            destination.mkdir(
                parents=True,
                exist_ok=True,
            )

            with tempfile.NamedTemporaryFile(
                dir=destination,
                suffix=".part",
                delete=False,
            ) as output:
                temporary_path = Path(output.name)

                with self.client.stream(
                    "GET",
                    url,
                    follow_redirects=False,
                    headers={"Accept-Encoding": "identity"},
                ) as response:
                    received_at = datetime.now(UTC)

                    response.raise_for_status()

                    for chunk in response.iter_bytes(chunk_size=self.settings.chunk_size):
                        downloaded_bytes += len(chunk)

                        if downloaded_bytes > source_file.expected_size:
                            raise IntegrityError("Downloaded file exceeds expected size")

                        checksum.update(chunk)
                        output.write(chunk)

            if downloaded_bytes != source_file.expected_size:
                raise IntegrityError("Downloaded file size does not match manifest")

            if checksum.hexdigest() != source_file.checksum:
                raise IntegrityError("MD5 checksum does not match manifest")

            self.validate_archive(
                temporary_path,
                source_file,
            )

            temporary_path.replace(final_path)

            logger.info(
                "Validated archive %s (%d bytes)",
                source_file.filename,
                downloaded_bytes,
            )

            return final_path

        except httpx.HTTPStatusError as exc:
            status = exc.response.status_code
            retryable = status in {404, 408, 429} or 500 <= status < 600

            cache_info = parse_http_cache(
                exc.response.headers,
                received_at=received_at,
            )

            raise DownloadError(
                f"HTTP {status}: {source_file.filename}",
                retryable=retryable,
                http_status=status,
                cache_info=cache_info,
            ) from exc

        except httpx.TimeoutException as exc:
            raise DownloadError(
                f"Network timeout: {source_file.filename}",
                retryable=True,
                error_code=ErrorCode.SOURCE_TIMEOUT,
            ) from exc

        except httpx.RequestError as exc:
            raise DownloadError(
                f"Network failure: {source_file.filename}",
                retryable=True,
                error_code=ErrorCode.SOURCE_NETWORK_ERROR,
            ) from exc

        except OSError as exc:
            raise DownloadError(
                f"Local storage failure: {source_file.filename}",
                error_code=ErrorCode.LOCAL_IO_ERROR,
            ) from exc

        finally:
            if temporary_path is not None:
                temporary_path.unlink(missing_ok=True)
