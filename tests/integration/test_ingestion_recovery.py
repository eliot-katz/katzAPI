import hashlib
import io
import os
import zipfile
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

import httpx
import pytest

from services.ingestion.collectors.gdelt import GdeltCollector
from services.ingestion.config import IngestionSettings
from services.ingestion.exceptions import (
    InvalidAttemptError,
    InvalidRunError,
)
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
from shared.contracts.persistence import (
    AttemptCompletion,
    AttemptOutcome,
    PersistentFileStatus,
)
from shared.infrastructure.s3 import create_s3_client

pytestmark = pytest.mark.skipif(
    os.getenv("RUN_RECOVERY_INTEGRATION") != "1",
    reason="Recovery integration tests are opt-in",
)


class SimulatedCrash(RuntimeError):
    """Simulate an unexpected ingestion worker interruption."""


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
        self.manifest_requests = 0
        self.download_requests = 0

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

            return httpx.Response(
                200,
                content=self.archive.content,
                headers={
                    "Content-Type": "application/zip",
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
    )


@pytest.fixture
def target(settings):
    return IngestionTarget(
        backend="local",
        environment="test",
        bucket=settings.s3_bucket_bronze,
    )


@pytest.fixture
def repository(settings, target):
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
                (datetime(2026, 12, 14, 12, 0, tzinfo=UTC),),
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


def expire_run(repository, run_id):
    with repository._connect() as connection:
        connection.execute(
            """
            UPDATE ingestion.runs
            SET
                last_heartbeat_at =
                    clock_timestamp() - INTERVAL '2 minutes',
                lease_expires_at =
                    clock_timestamp() - INTERVAL '1 minute'
            WHERE run_id = %s
              AND status = 'running'
            """,
            (run_id,),
        )


def get_runs(repository, target):
    with repository._connect() as connection:
        return connection.execute(
            """
            SELECT
                run_id,
                status,
                stored_count,
                skipped_count,
                failed_count
            FROM ingestion.runs
            WHERE target_id = %s
            ORDER BY started_at, run_id
            """,
            (target.target_id,),
        ).fetchall()


def get_attempts(repository, target):
    with repository._connect() as connection:
        return connection.execute(
            """
            SELECT
                attempt_number,
                outcome,
                error_code
            FROM ingestion.attempts
            WHERE target_id = %s
            ORDER BY attempt_number
            """,
            (target.target_id,),
        ).fetchall()


def get_file_state(
    repository,
    target,
    source_file,
):
    with repository._connect() as connection:
        return connection.execute(
            """
            SELECT
                status,
                attempt_count,
                stored_at,
                lease_expires_at
            FROM ingestion.files
            WHERE file_id = %s
              AND target_id = %s
            """,
            (
                source_file.file_id,
                target.target_id,
            ),
        ).fetchone()


def test_recover_crash_before_download(
    orchestrator,
    repository,
    storage,
    target,
    archive,
    gdelt_server,
):
    source_file = archive.source_file

    with patch.object(
        orchestrator.collector,
        "download",
        side_effect=SimulatedCrash("Worker interrupted before download"),
    ):
        with pytest.raises(SimulatedCrash):
            orchestrator.run()

    runs = get_runs(repository, target)

    assert len(runs) == 1

    first_run_id = runs[0][0]

    assert runs[0][1] == "running"

    assert gdelt_server.download_requests == 0
    assert not storage.exists(source_file)

    state = get_file_state(
        repository,
        target,
        source_file,
    )

    assert state[0] == "in_progress"
    assert state[1] == 1

    expire_run(repository, first_run_id)

    gdelt_server.manifest_available = False

    assert orchestrator.run() == 1

    assert storage.exists(source_file)
    assert gdelt_server.download_requests == 1

    state = get_file_state(
        repository,
        target,
        source_file,
    )

    assert state[0] == "stored"
    assert state[1] == 2
    assert state[2] is not None
    assert state[3] is None

    attempts = get_attempts(repository, target)

    assert attempts == [
        (1, "abandoned", "RUN_LEASE_EXPIRED"),
        (2, "stored", None),
    ]

    runs = get_runs(repository, target)

    assert len(runs) == 2
    assert runs[0][1] == "abandoned"
    assert runs[1][1] == "partial"
    assert runs[1][2] == 1


def test_recover_crash_after_upload(
    orchestrator,
    repository,
    storage,
    target,
    archive,
    gdelt_server,
):
    source_file = archive.source_file

    with patch.object(
        repository,
        "finish_attempt",
        side_effect=SimulatedCrash("Worker interrupted after upload"),
    ):
        with pytest.raises(SimulatedCrash):
            orchestrator.run()

    assert gdelt_server.download_requests == 1
    assert storage.exists(source_file)

    state = get_file_state(
        repository,
        target,
        source_file,
    )

    assert state[0] == "in_progress"
    assert state[1] == 1
    assert state[2] is None

    runs = get_runs(repository, target)

    assert len(runs) == 1
    assert runs[0][1] == "running"

    expire_run(repository, runs[0][0])

    gdelt_server.manifest_available = False

    with (
        patch.object(
            storage,
            "store",
            wraps=storage.store,
        ) as store,
        patch.object(
            orchestrator.collector,
            "download",
            wraps=orchestrator.collector.download,
        ) as download,
    ):
        assert orchestrator.run() == 1

        store.assert_not_called()
        download.assert_not_called()

    assert gdelt_server.download_requests == 1
    assert storage.exists(source_file)

    state = get_file_state(
        repository,
        target,
        source_file,
    )

    assert state[0] == "stored"
    assert state[1] == 2
    assert state[2] is not None
    assert state[3] is None

    attempts = get_attempts(repository, target)

    assert attempts == [
        (1, "abandoned", "RUN_LEASE_EXPIRED"),
        (2, "skipped", None),
    ]

    runs = get_runs(repository, target)

    assert len(runs) == 2
    assert runs[0][1] == "abandoned"
    assert runs[1][1] == "partial"
    assert runs[1][2] == 0
    assert runs[1][3] == 1


def test_stale_worker_cannot_finalize_recovered_file(
    orchestrator,
    repository,
    storage,
    target,
    archive,
    gdelt_server,
):
    source_file = archive.source_file

    context = orchestrator.start_run()

    orchestrator.discover(context)

    stale_claim = repository.claim_file(
        file_id=source_file.file_id,
        target_id=target.target_id,
        run_id=context.run_id,
    )

    assert stale_claim is not None

    expire_run(repository, context.run_id)

    gdelt_server.manifest_available = False

    assert orchestrator.run() == 1

    assert storage.exists(source_file)

    state_before = get_file_state(
        repository,
        target,
        source_file,
    )

    attempts_before = get_attempts(
        repository,
        target,
    )

    assert state_before[0] == "stored"
    assert state_before[1] == 2

    assert repository.renew_lease(stale_claim) is False

    with pytest.raises((InvalidRunError, InvalidAttemptError)):
        repository.finish_attempt(
            stale_claim,
            AttemptCompletion(
                outcome=AttemptOutcome.STORED,
            ),
        )

    state_after = get_file_state(
        repository,
        target,
        source_file,
    )

    attempts_after = get_attempts(
        repository,
        target,
    )

    assert state_after == state_before
    assert attempts_after == attempts_before

    assert gdelt_server.download_requests == 1


def test_repeated_runs_are_idempotent(
    orchestrator,
    repository,
    storage,
    target,
    archive,
    gdelt_server,
):
    source_file = archive.source_file

    assert orchestrator.run() == 1

    assert storage.exists(source_file)
    assert gdelt_server.download_requests == 1

    initial_state = get_file_state(
        repository,
        target,
        source_file,
    )

    assert initial_state[0] == "stored"
    assert initial_state[1] == 1

    with patch.object(
        storage,
        "store",
        wraps=storage.store,
    ) as store:
        for _ in range(3):
            assert orchestrator.run() == 1

        store.assert_not_called()

    assert gdelt_server.download_requests == 1

    final_state = get_file_state(
        repository,
        target,
        source_file,
    )

    assert final_state == initial_state

    attempts = get_attempts(repository, target)

    assert attempts == [
        (1, "stored", None),
    ]

    runs = get_runs(repository, target)

    assert len(runs) == 4

    assert runs[0][2] == 1
    assert runs[0][3] == 0

    for run in runs[1:]:
        assert run[1] == "partial"
        assert run[2] == 0
        assert run[3] == 1

    assert (
        repository.get_file_status(
            file_id=source_file.file_id,
            target_id=target.target_id,
        )
        == PersistentFileStatus.STORED
    )
