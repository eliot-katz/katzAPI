import hashlib
import io
import zipfile
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

import httpx
import pytest

from services.ingestion.collectors.gdelt import GdeltCollector
from services.ingestion.config import IngestionSettings
from services.ingestion.orchestration.orchestrator import (
    IngestionOrchestrator,
)
from services.ingestion.orchestration.target import IngestionTarget
from services.ingestion.repositories.postgres import (
    PostgresIngestionRepository,
)
from services.ingestion.storage.s3 import S3StorageBackend
from shared.contracts.ingestion import (
    DatasetType,
    DataSource,
    SourceFile,
)
from shared.infrastructure.s3 import create_s3_client


@dataclass
class ArchiveFixture:
    source_file: SourceFile
    content: bytes

    @property
    def manifest(self) -> str:
        return (
            f"{self.source_file.expected_size} {self.source_file.checksum} {self.source_file.url}\n"
        )


@pytest.fixture
def archive() -> ArchiveFixture:
    timestamp = datetime(2026, 12, 14, 12, 0, tzinfo=UTC)

    filename = f"{timestamp:%Y%m%d%H%M%S}.export.CSV.zip"

    buffer = io.BytesIO()

    with zipfile.ZipFile(
        buffer,
        mode="w",
        compression=zipfile.ZIP_DEFLATED,
    ) as zip_file:
        zip_file.writestr(
            filename.removesuffix(".zip"),
            "\t".join(["0"] * 61) + "\n",
        )

    content = buffer.getvalue()

    checksum = hashlib.md5(
        content,
        usedforsecurity=False,
    ).hexdigest()

    source_file = SourceFile(
        source=DataSource.GDELT,
        dataset=DatasetType.EVENTS,
        publication_timestamp=timestamp,
        filename=filename,
        url=(f"https://data.gdeltproject.org/gdeltv2/{filename}"),
        expected_size=len(content),
        checksum=checksum,
    )

    return ArchiveFixture(
        source_file=source_file,
        content=content,
    )


class FakeGdeltServer:
    def __init__(
        self,
        archive: ArchiveFixture,
    ) -> None:
        self.archive = archive

        self.manifest_available = True
        self.download_status_code = 200
        self.download_headers: dict[str, str] = {}

        self.manifest_requests = 0
        self.download_requests = 0

        self.download_status_history: list[int] = []

    def handle(
        self,
        request: httpx.Request,
    ) -> httpx.Response:
        if request.url.path.endswith("lastupdate.txt"):
            self.manifest_requests += 1

            if not self.manifest_available:
                return httpx.Response(503)

            return httpx.Response(
                200,
                text=self.archive.manifest,
            )

        if str(request.url) == str(self.archive.source_file.url):
            self.download_requests += 1

            self.download_status_history.append(
                self.download_status_code,
            )

            if self.download_status_code != 200:
                return httpx.Response(
                    self.download_status_code,
                    headers=self.download_headers,
                )

            return httpx.Response(
                200,
                content=self.archive.content,
                headers={
                    "Content-Type": "application/zip",
                    **self.download_headers,
                },
            )

        return httpx.Response(404)


@pytest.fixture
def gdelt_server(archive):
    return FakeGdeltServer(archive)


@pytest.fixture
def settings(tmp_path: Path):
    return IngestionSettings(
        environment="test",
        storage_backend="local",
        postgres_host="127.0.0.1",
        postgres_db="industriascope_test",
        s3_endpoint_url="http://127.0.0.1:9000",
        s3_bucket_bronze=(f"industriascope-test-{uuid4().hex}"),
        download_directory=tmp_path / "downloads",
        delete_after_upload=True,
        lease_duration_seconds=900,
        lease_heartbeat_seconds=60,
        run_lease_duration_seconds=900,
        run_lease_heartbeat_seconds=60,
        lease_recovery_delay_seconds=0,
        retry_max_failures=10,
        retry_initial_delay_seconds=60,
        retry_max_delay_seconds=3600,
        retry_backoff_factor=2.0,
        retry_jitter_ratio=0.0,
        retry_cache_aware_enabled=True,
        retry_cache_safety_margin_seconds=30,
        retry_cache_max_delay_seconds=86400,
    )


@pytest.fixture
def target(settings):
    return IngestionTarget(
        backend="local",
        environment="test",
        bucket=settings.s3_bucket_bronze,
    )


@pytest.fixture
def repository(settings, target, archive):
    repository = PostgresIngestionRepository(settings)

    with repository._connect() as connection:
        database = connection.execute("SELECT current_database()").fetchone()[0]

        assert database == "industriascope_test"

    try:
        yield repository

    finally:
        with repository._connect() as connection:
            connection.execute(
                """
                DELETE FROM ingestion.attempts
                WHERE target_id = %s
                """,
                (target.target_id,),
            )

            connection.execute(
                """
                DELETE FROM ingestion.files
                WHERE target_id = %s
                """,
                (target.target_id,),
            )

            connection.execute(
                """
                DELETE FROM ingestion.runs
                WHERE target_id = %s
                """,
                (target.target_id,),
            )

            connection.execute(
                """
                DELETE FROM ingestion.publications p
                WHERE p.source = 'gdelt'
                  AND p.publication_timestamp = %s
                  AND NOT EXISTS (
                      SELECT 1
                      FROM ingestion.files f
                      WHERE f.source = p.source
                        AND f.publication_timestamp =
                            p.publication_timestamp
                  )
                """,
                (archive.source_file.publication_timestamp,),
            )


@pytest.fixture
def storage(settings):
    bucket = settings.s3_bucket_bronze

    assert settings.storage_backend == "local"

    assert settings.s3_endpoint_url == ("http://127.0.0.1:9000")

    assert bucket.startswith("industriascope-test-")

    client = create_s3_client(
        region=settings.s3_region,
        endpoint_url=settings.s3_endpoint_url,
        access_key=(settings.s3_access_key.get_secret_value()),
        secret_key=(settings.s3_secret_key.get_secret_value()),
    )

    bucket_created = False

    try:
        client.create_bucket(Bucket=bucket)
        bucket_created = True

        backend = S3StorageBackend(
            client=client,
            bucket=bucket,
        )

        yield backend

    finally:
        try:
            if bucket_created:
                paginator = client.get_paginator("list_objects_v2")

                for page in paginator.paginate(
                    Bucket=bucket,
                ):
                    for item in page.get("Contents", []):
                        client.delete_object(
                            Bucket=bucket,
                            Key=item["Key"],
                        )

                client.delete_bucket(Bucket=bucket)

        finally:
            client.close()


@pytest.fixture
def orchestrator(
    settings,
    target,
    repository,
    storage,
    gdelt_server,
):
    transport = httpx.MockTransport(gdelt_server.handle)

    with httpx.Client(
        transport=transport,
        follow_redirects=False,
    ) as client:
        collector = GdeltCollector(
            client=client,
            settings=settings,
        )

        yield IngestionOrchestrator(
            collector=collector,
            storage=storage,
            repository=repository,
            settings=settings,
            target=target,
            source=DataSource.GDELT,
        )
