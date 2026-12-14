import os
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from threading import Barrier
from uuid import uuid4

import pytest

from services.ingestion.config import IngestionSettings
from services.ingestion.exceptions import (
    InvalidAttemptError,
    InvalidRunError,
)
from services.ingestion.repositories.postgres import (
    PostgresIngestionRepository,
)
from shared.contracts.ingestion import SourceFile
from shared.contracts.persistence import (
    AttemptCompletion,
    AttemptOutcome,
)

pytestmark = pytest.mark.skipif(
    os.getenv("RUN_POSTGRES_INTEGRATION") != "1",
    reason="PostgreSQL integration tests are opt-in",
)


@pytest.fixture
def repository():
    settings = IngestionSettings(
        postgres_host="localhost",
        postgres_db="industriascope_test",
    )

    repo = PostgresIngestionRepository(settings)

    with repo._connect() as connection:
        database = connection.execute("SELECT current_database()").fetchone()[0]

        if database != "industriascope_test":
            raise RuntimeError("Unsafe test database")

    return repo


@pytest.fixture
def registered_file(repository):
    target_id = f"integration-test-{uuid4().hex}"

    timestamp = datetime.now(UTC)
    timestamp_str = timestamp.strftime("%Y%m%d%H%M%S")

    source_file = SourceFile(
        source="gdelt",
        dataset="events",
        publication_timestamp=timestamp,
        filename=f"{timestamp_str}.export.CSV.zip",
        url=(f"https://data.gdeltproject.org/gdeltv2/{timestamp_str}.export.CSV.zip"),
        expected_size=1000,
        checksum="a" * 32,
    )

    run_id = repository.create_run(
        source="gdelt",
        target_id=target_id,
    )

    try:
        repository.register_publication(
            source="gdelt",
            publication_timestamp=timestamp,
        )

        repository.register_file(
            source_file,
            target_id=target_id,
            storage_backend="local",
            storage_bucket="test-bronze",
        )

        yield source_file, target_id, run_id

    finally:
        with repository._connect() as connection:
            connection.execute(
                """
                DELETE FROM ingestion.attempts
                WHERE target_id = %s
                """,
                (target_id,),
            )

            connection.execute(
                """
                DELETE FROM ingestion.files
                WHERE target_id = %s
                """,
                (target_id,),
            )

            connection.execute(
                """
                DELETE FROM ingestion.runs
                WHERE target_id = %s
                """,
                (target_id,),
            )

            connection.execute(
                """
                DELETE FROM ingestion.publications AS p
                WHERE source = %s
                    AND publication_timestamp = %s
                    AND NOT EXISTS (
                        SELECT 1
                        FROM ingestion.files AS f
                        WHERE f.source = p.source
                        AND f.publication_timestamp =
                            p.publication_timestamp
                    )
                """,
                ("gdelt", timestamp),
            )


def claim_registered_file(repository, registered_file):
    source_file, target_id, run_id = registered_file

    return repository.claim_file(
        file_id=source_file.file_id,
        target_id=target_id,
        run_id=run_id,
    )


def get_file_state(repository, registered_file):
    source_file, target_id, _ = registered_file

    with repository._connect() as connection:
        return connection.execute(
            """
            SELECT
                status,
                attempt_count,
                stored_at,
                next_retry_at
            FROM ingestion.files
            WHERE file_id = %s
                AND target_id = %s
            """,
            (source_file.file_id, target_id),
        ).fetchone()


def test_claim_file(repository, registered_file):
    claim = claim_registered_file(repository, registered_file)

    assert claim is not None
    assert claim.attempt_number == 1

    state = get_file_state(repository, registered_file)

    assert state[0] == "in_progress"
    assert state[1] == 1


def test_duplicate_claim(repository, registered_file):
    first = claim_registered_file(repository, registered_file)
    second = claim_registered_file(repository, registered_file)

    assert first is not None
    assert second is None

    state = get_file_state(repository, registered_file)

    assert state[1] == 1


@pytest.mark.parametrize(
    "outcome",
    [AttemptOutcome.STORED, AttemptOutcome.SKIPPED],
)
def test_successful_completion(repository, registered_file, outcome):
    claim = claim_registered_file(repository, registered_file)

    repository.finish_attempt(
        claim,
        AttemptCompletion(outcome=outcome),
    )

    state = get_file_state(repository, registered_file)

    assert state[0] == "stored"
    assert state[1] == 1
    assert state[2] is not None
    assert state[3] is None

    with repository._connect() as connection:
        attempt = connection.execute(
            """
            SELECT outcome, finished_at
            FROM ingestion.attempts
            WHERE attempt_id = %s
            """,
            (claim.attempt_id,),
        ).fetchone()

    assert attempt[0] == outcome.value
    assert attempt[1] is not None

    assert claim_registered_file(repository, registered_file) is None


def test_retry_not_yet_eligible(repository, registered_file):
    claim = claim_registered_file(repository, registered_file)

    retry_at = datetime.now(UTC) + timedelta(hours=1)

    repository.finish_attempt(
        claim,
        AttemptCompletion(
            outcome=AttemptOutcome.DOWNLOAD_FAILED,
            retryable=True,
            next_retry_at=retry_at,
            error_code="HTTP404",
            error_message="Archive unavailable",
            http_status=404,
        ),
    )

    state = get_file_state(repository, registered_file)

    assert state[0] == "retry_pending"
    assert state[3] == retry_at

    assert claim_registered_file(repository, registered_file) is None


def test_retry_eligible(repository, registered_file):
    first = claim_registered_file(repository, registered_file)

    repository.finish_attempt(
        first,
        AttemptCompletion(
            outcome=AttemptOutcome.DOWNLOAD_FAILED,
            retryable=True,
            next_retry_at=(datetime.now(UTC) - timedelta(seconds=1)),
            error_code="HTTP404",
            error_message="Archive unavailable",
            http_status=404,
        ),
    )

    second = claim_registered_file(repository, registered_file)

    assert second is not None
    assert second.attempt_number == 2
    assert second.attempt_id != first.attempt_id


def test_permanent_failure(repository, registered_file):
    claim = claim_registered_file(repository, registered_file)

    repository.finish_attempt(
        claim,
        AttemptCompletion(
            outcome=AttemptOutcome.STORAGE_FAILED,
            error_code="AccessDenied",
            error_message="Storage access denied",
            http_status=403,
        ),
    )

    state = get_file_state(repository, registered_file)

    assert state[0] == "failed"
    assert state[3] is None

    assert claim_registered_file(repository, registered_file) is None


def test_duplicate_completion(repository, registered_file):
    claim = claim_registered_file(repository, registered_file)

    completion = AttemptCompletion(
        outcome=AttemptOutcome.STORED,
    )

    repository.finish_attempt(claim, completion)

    with pytest.raises(InvalidAttemptError):
        repository.finish_attempt(claim, completion)


def test_stale_attempt(repository, registered_file):
    first = claim_registered_file(repository, registered_file)

    repository.finish_attempt(
        first,
        AttemptCompletion(
            outcome=AttemptOutcome.DOWNLOAD_FAILED,
            retryable=True,
            next_retry_at=(datetime.now(UTC) - timedelta(seconds=1)),
            error_code="Timeout",
            error_message="Network timeout",
        ),
    )

    second = claim_registered_file(repository, registered_file)

    assert second is not None

    with pytest.raises(InvalidAttemptError):
        repository.finish_attempt(
            first,
            AttemptCompletion(outcome=AttemptOutcome.STORED),
        )

    state = get_file_state(repository, registered_file)

    assert state[0] == "in_progress"
    assert state[1] == 2


def test_concurrent_claim(repository, registered_file):
    barrier = Barrier(2, timeout=10)

    def worker():
        barrier.wait()

        return claim_registered_file(repository, registered_file)

    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [executor.submit(worker) for _ in range(2)]

        results = [future.result(timeout=15) for future in futures]

    successful = [result for result in results if result is not None]

    assert len(successful) == 1

    state = get_file_state(repository, registered_file)

    assert state[0] == "in_progress"
    assert state[1] == 1


def test_cannot_finish_run_with_active_attempt(repository, registered_file):
    _, _, run_id = registered_file

    claim_registered_file(repository, registered_file)

    with pytest.raises(InvalidRunError):
        repository.finish_run(
            run_id,
            status="completed",
            discovered_count=1,
            stored_count=0,
            skipped_count=0,
            failed_count=0,
        )
