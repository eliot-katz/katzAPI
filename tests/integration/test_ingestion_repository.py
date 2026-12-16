import os
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from threading import Barrier, Event
from time import monotonic, sleep
from uuid import uuid4

import pytest
from psycopg.errors import CheckViolation

from services.ingestion.config import IngestionSettings
from services.ingestion.exceptions import (
    InvalidAttemptError,
    InvalidRunError,
    LeaseLostError,
)
from services.ingestion.orchestration.heartbeat import (
    HeartbeatWorker,
)
from services.ingestion.repositories.postgres import (
    PostgresIngestionRepository,
)
from shared.contracts.ingestion import DataSource, SourceFile
from shared.contracts.persistence import (
    AttemptCompletion,
    AttemptOutcome,
    PersistentFileStatus,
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
        source=DataSource.GDELT,
        dataset="events",
        publication_timestamp=timestamp,
        filename=f"{timestamp_str}.export.CSV.zip",
        url=(f"https://data.gdeltproject.org/gdeltv2/{timestamp_str}.export.CSV.zip"),
        expected_size=1000,
        checksum="a" * 32,
    )

    run_id = repository.create_run(
        source=DataSource.GDELT,
        target_id=target_id,
    )

    try:
        repository.register_publication(
            source=DataSource.GDELT,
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
                next_retry_at,
                lease_expires_at
            FROM ingestion.files
            WHERE file_id = %s
                AND target_id = %s
            """,
            (source_file.file_id, target_id),
        ).fetchone()


def expire_lease(repository, claim):
    with repository._connect() as connection:
        cursor = connection.execute(
            """
            UPDATE ingestion.files
            SET lease_expires_at =
                clock_timestamp() - INTERVAL '1 second'
            WHERE file_id = %s
                AND target_id = %s
                AND attempt_count = %s
                AND status = 'in_progress'
            """,
            (
                claim.file_id,
                claim.target_id,
                claim.attempt_number,
            ),
        )

        assert cursor.rowcount == 1


def make_retry_eligible(repository, claim):
    with repository._connect() as connection:
        cursor = connection.execute(
            """
            UPDATE ingestion.files
            SET next_retry_at =
                clock_timestamp() - INTERVAL '1 second'
            WHERE file_id = %s
                AND target_id = %s
                AND status = 'retry_pending'
            """,
            (claim.file_id, claim.target_id),
        )

        assert cursor.rowcount == 1


def get_attempt_state(repository, claim):
    with repository._connect() as connection:
        return connection.execute(
            """
            SELECT
                outcome,
                finished_at,
                error_code,
                error_message,
                retryable
            FROM ingestion.attempts
            WHERE attempt_id = %s
            """,
            (claim.attempt_id,),
        ).fetchone()


def test_claim_creates_lease(repository, registered_file):
    claim = claim_registered_file(repository, registered_file)

    assert claim is not None
    assert claim.lease_expires_at > claim.started_at

    state = get_file_state(repository, registered_file)

    assert state[0] == "in_progress"
    assert state[1] == 1
    assert state[4] is not None
    assert state[4] == claim.lease_expires_at

    duration = (claim.lease_expires_at - claim.started_at).total_seconds()

    assert duration == pytest.approx(
        repository.settings.lease_duration_seconds,
        abs=5,
    )


@pytest.mark.parametrize(
    "outcome",
    [
        AttemptOutcome.STORED,
        AttemptOutcome.SKIPPED,
        AttemptOutcome.STORAGE_FAILED,
    ],
)
def test_finish_clears_lease(
    repository,
    registered_file,
    outcome,
):
    claim = claim_registered_file(repository, registered_file)

    if outcome == AttemptOutcome.STORAGE_FAILED:
        completion = AttemptCompletion(
            outcome=outcome,
            error_code="AccessDenied",
            error_message="Storage access denied",
        )
    else:
        completion = AttemptCompletion(outcome=outcome)

    repository.finish_attempt(claim, completion)

    state = get_file_state(repository, registered_file)

    assert state[0] != "in_progress"
    assert state[4] is None


def test_renew_active_lease(repository, registered_file):
    claim = claim_registered_file(repository, registered_file)

    with repository._connect() as connection:
        previous_expiration = connection.execute(
            """
            UPDATE ingestion.files
            SET lease_expires_at =
                clock_timestamp() + INTERVAL '10 seconds'
            WHERE file_id = %s
                AND target_id = %s
            RETURNING lease_expires_at
            """,
            (claim.file_id, claim.target_id),
        ).fetchone()[0]

    assert repository.renew_lease(claim) is True

    state = get_file_state(repository, registered_file)

    assert state[0] == "in_progress"
    assert state[1] == claim.attempt_number
    assert state[4] > previous_expiration

    attempt = get_attempt_state(repository, claim)

    assert attempt[0] == "running"
    assert attempt[1] is None


def test_renew_expired_lease(repository, registered_file):
    claim = claim_registered_file(repository, registered_file)

    expire_lease(repository, claim)

    before = get_file_state(repository, registered_file)

    assert repository.renew_lease(claim) is False

    after = get_file_state(repository, registered_file)

    assert after == before


def test_finish_expired_attempt(repository, registered_file):
    claim = claim_registered_file(repository, registered_file)

    expire_lease(repository, claim)

    before = get_file_state(repository, registered_file)

    with pytest.raises(InvalidAttemptError):
        repository.finish_attempt(
            claim,
            AttemptCompletion(
                outcome=AttemptOutcome.STORED,
            ),
        )

    assert get_file_state(repository, registered_file) == before

    attempt = get_attempt_state(repository, claim)

    assert attempt[0] == "running"
    assert attempt[1] is None


def test_recover_expired_attempt(repository, registered_file):
    claim = claim_registered_file(repository, registered_file)

    expire_lease(repository, claim)

    recovered = repository.recover_expired_attempts(
        target_id=claim.target_id,
    )

    assert recovered == 1

    state = get_file_state(repository, registered_file)

    assert state[0] == "retry_pending"
    assert state[1] == 1
    assert state[2] is None
    assert state[3] is not None
    assert state[4] is None

    attempt = get_attempt_state(repository, claim)

    assert attempt[0] == "abandoned"
    assert attempt[1] is not None
    assert attempt[2] == "LEASE_EXPIRED"
    assert attempt[3] == "Ingestion lease expired"
    assert attempt[4] is True

    retry_delay = (state[3] - attempt[1]).total_seconds()

    assert retry_delay == pytest.approx(
        repository.settings.lease_recovery_delay_seconds,
        abs=2,
    )

    # Recovery must be idempotent.
    assert (
        repository.recover_expired_attempts(
            target_id=claim.target_id,
        )
        == 0
    )


def test_recover_active_attempt(repository, registered_file):
    claim = claim_registered_file(repository, registered_file)

    before = get_file_state(repository, registered_file)

    recovered = repository.recover_expired_attempts(
        target_id=claim.target_id,
    )

    assert recovered == 0

    assert get_file_state(repository, registered_file) == before

    attempt = get_attempt_state(repository, claim)

    assert attempt[0] == "running"


def test_recovery_target_isolation(
    repository,
    registered_file,
):
    claim = claim_registered_file(repository, registered_file)

    expire_lease(repository, claim)

    unrelated_target = f"integration-test-{uuid4().hex}"

    recovered = repository.recover_expired_attempts(
        target_id=unrelated_target,
    )

    assert recovered == 0

    state = get_file_state(repository, registered_file)

    assert state[0] == "in_progress"

    assert (
        repository.recover_expired_attempts(
            target_id=claim.target_id,
        )
        == 1
    )


def test_claim_after_recovery(repository, registered_file):
    first = claim_registered_file(repository, registered_file)

    expire_lease(repository, first)

    assert (
        repository.recover_expired_attempts(
            target_id=first.target_id,
        )
        == 1
    )

    make_retry_eligible(repository, first)

    second = claim_registered_file(repository, registered_file)

    assert second is not None
    assert second.attempt_number == 2
    assert second.attempt_id != first.attempt_id

    with pytest.raises(InvalidAttemptError):
        repository.finish_attempt(
            first,
            AttemptCompletion(
                outcome=AttemptOutcome.STORED,
            ),
        )

    repository.finish_attempt(
        second,
        AttemptCompletion(
            outcome=AttemptOutcome.STORED,
        ),
    )

    state = get_file_state(repository, registered_file)

    assert state[0] == "stored"
    assert state[1] == 2
    assert state[4] is None

    assert get_attempt_state(repository, first)[0] == "abandoned"
    assert get_attempt_state(repository, second)[0] == "stored"


def test_renew_stale_attempt(repository, registered_file):
    first = claim_registered_file(repository, registered_file)

    expire_lease(repository, first)

    assert (
        repository.recover_expired_attempts(
            target_id=first.target_id,
        )
        == 1
    )

    make_retry_eligible(repository, first)

    second = claim_registered_file(repository, registered_file)

    assert second is not None

    before = get_file_state(repository, registered_file)

    assert repository.renew_lease(first) is False

    assert get_file_state(repository, registered_file) == before

    assert repository.renew_lease(second) is True


def test_concurrent_recovery(repository, registered_file):
    claim = claim_registered_file(repository, registered_file)

    expire_lease(repository, claim)

    barrier = Barrier(2, timeout=10)

    def worker():
        barrier.wait()

        return repository.recover_expired_attempts(
            target_id=claim.target_id,
        )

    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [executor.submit(worker) for _ in range(2)]

        results = [future.result(timeout=15) for future in futures]

    assert sorted(results) == [0, 1]

    state = get_file_state(repository, registered_file)

    assert state[0] == "retry_pending"
    assert state[1] == 1
    assert state[4] is None

    attempt = get_attempt_state(repository, claim)

    assert attempt[0] == "abandoned"


def register_additional_file(repository, registered_file):
    original, target_id, run_id = registered_file

    timestamp_str = original.publication_timestamp.strftime("%Y%m%d%H%M%S")

    source_file = SourceFile(
        source="gdelt",
        dataset="mentions",
        publication_timestamp=original.publication_timestamp,
        filename=f"{timestamp_str}.mentions.CSV.zip",
        url=(f"https://data.gdeltproject.org/gdeltv2/{timestamp_str}.mentions.CSV.zip"),
        expected_size=2000,
        checksum="b" * 32,
    )

    repository.register_file(
        source_file,
        target_id=target_id,
        storage_backend="local",
        storage_bucket="test-bronze",
    )

    return source_file, target_id, run_id


def test_recover_multiple_attempts(
    repository,
    registered_file,
):
    additional_file = register_additional_file(
        repository,
        registered_file,
    )

    first = claim_registered_file(repository, registered_file)
    second = claim_registered_file(repository, additional_file)

    expire_lease(repository, first)
    expire_lease(repository, second)

    assert (
        repository.recover_expired_attempts(
            target_id=first.target_id,
            limit=1,
        )
        == 1
    )

    states = [
        get_file_state(repository, registered_file)[0],
        get_file_state(repository, additional_file)[0],
    ]

    assert sorted(states) == [
        "in_progress",
        "retry_pending",
    ]

    assert (
        repository.recover_expired_attempts(
            target_id=first.target_id,
            limit=1,
        )
        == 1
    )

    assert (
        repository.recover_expired_attempts(
            target_id=first.target_id,
            limit=1,
        )
        == 0
    )

    assert get_attempt_state(repository, first)[0] == "abandoned"
    assert get_attempt_state(repository, second)[0] == "abandoned"


@pytest.mark.parametrize("limit", [-1, 0, 1001])
def test_invalid_recovery_limit(
    repository,
    registered_file,
    limit,
):
    _, target_id, _ = registered_file

    with pytest.raises(ValueError):
        repository.recover_expired_attempts(
            target_id=target_id,
            limit=limit,
        )


def test_recovery_rollback(repository, registered_file):
    additional_file = register_additional_file(
        repository,
        registered_file,
    )

    first = claim_registered_file(repository, registered_file)
    second = claim_registered_file(repository, additional_file)

    with repository._connect() as connection:
        # Force deterministic recovery order.
        connection.execute(
            """
            UPDATE ingestion.files
            SET lease_expires_at =
                clock_timestamp() - INTERVAL '10 minutes'
            WHERE file_id = %s
                AND target_id = %s
            """,
            (first.file_id, first.target_id),
        )

        connection.execute(
            """
            UPDATE ingestion.files
            SET lease_expires_at =
                clock_timestamp() - INTERVAL '1 minute'
            WHERE file_id = %s
                AND target_id = %s
            """,
            (second.file_id, second.target_id),
        )

        # Introduce an inconsistency in the test database.
        connection.execute(
            """
            DELETE FROM ingestion.attempts
            WHERE attempt_id = %s
            """,
            (second.attempt_id,),
        )

    first_before = get_file_state(repository, registered_file)
    second_before = get_file_state(repository, additional_file)
    attempt_before = get_attempt_state(repository, first)

    with pytest.raises(InvalidAttemptError):
        repository.recover_expired_attempts(
            target_id=first.target_id,
            limit=2,
        )

    # The first recovery must also have been rolled back.
    assert (
        get_file_state(
            repository,
            registered_file,
        )
        == first_before
    )

    assert (
        get_file_state(
            repository,
            additional_file,
        )
        == second_before
    )

    assert (
        get_attempt_state(
            repository,
            first,
        )
        == attempt_before
    )

    assert attempt_before[0] == "running"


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


@pytest.mark.parametrize(
    "status",
    ["completed", "partial", "failed"],
)
def test_finish_run(
    repository,
    registered_file,
    status,
):
    _, _, run_id = registered_file

    repository.finish_run(
        run_id,
        status=status,
        discovered_count=1,
        stored_count=0,
        skipped_count=0,
        failed_count=0,
    )

    with repository._connect() as connection:
        row = connection.execute(
            """
            SELECT
                status,
                finished_at,
                discovered_count
            FROM ingestion.runs
            WHERE run_id = %s
            """,
            (run_id,),
        ).fetchone()

    assert row[0] == status
    assert row[1] is not None
    assert row[2] == 1


def test_invalid_final_run_status(
    repository,
    registered_file,
):
    _, _, run_id = registered_file

    with pytest.raises(ValueError):
        repository.finish_run(
            run_id,
            status="running",
            discovered_count=0,
            stored_count=0,
            skipped_count=0,
            failed_count=0,
        )


def test_duplicate_run_completion(
    repository,
    registered_file,
):
    _, _, run_id = registered_file

    parameters = {
        "status": "completed",
        "discovered_count": 0,
        "stored_count": 0,
        "skipped_count": 0,
        "failed_count": 0,
    }

    repository.finish_run(run_id, **parameters)

    with pytest.raises(InvalidRunError):
        repository.finish_run(run_id, **parameters)


def test_claim_unknown_run(
    repository,
    registered_file,
):
    source_file, target_id, _ = registered_file

    with pytest.raises(
        InvalidRunError,
        match="Unknown run",
    ):
        repository.claim_file(
            file_id=source_file.file_id,
            target_id=target_id,
            run_id=uuid4(),
        )


def test_claim_inactive_run(
    repository,
    registered_file,
):
    source_file, target_id, run_id = registered_file

    repository.finish_run(
        run_id,
        status="completed",
        discovered_count=0,
        stored_count=0,
        skipped_count=0,
        failed_count=0,
    )

    with pytest.raises(
        InvalidRunError,
        match="Run is not active",
    ):
        repository.claim_file(
            file_id=source_file.file_id,
            target_id=target_id,
            run_id=run_id,
        )


def test_claim_target_mismatch(
    repository,
    registered_file,
):
    source_file, _, run_id = registered_file

    with pytest.raises(
        InvalidRunError,
        match="Run target mismatch",
    ):
        repository.claim_file(
            file_id=source_file.file_id,
            target_id=f"unrelated-{uuid4().hex}",
            run_id=run_id,
        )


def test_register_file_preserves_state(
    repository,
    registered_file,
):
    source_file, target_id, _ = registered_file

    claim_registered_file(repository, registered_file)

    before = get_file_state(
        repository,
        registered_file,
    )

    repository.register_file(
        source_file,
        target_id=target_id,
        storage_backend="local",
        storage_bucket="test-bronze",
    )

    after = get_file_state(
        repository,
        registered_file,
    )

    assert after == before


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("expected_size", 999999),
        ("checksum", "c" * 32),
    ],
)
def test_register_file_metadata_conflict(
    repository,
    registered_file,
    field,
    value,
):
    source_file, target_id, _ = registered_file

    conflicting_file = SourceFile.model_validate(
        {
            **source_file.model_dump(),
            field: value,
        }
    )

    before = get_file_state(
        repository,
        registered_file,
    )

    with pytest.raises(
        ValueError,
        match="Conflicting metadata",
    ):
        repository.register_file(
            conflicting_file,
            target_id=target_id,
            storage_backend="local",
            storage_bucket="test-bronze",
        )

    assert (
        get_file_state(
            repository,
            registered_file,
        )
        == before
    )


def test_finish_invalid_attempt_identity(
    repository,
    registered_file,
):
    claim = claim_registered_file(
        repository,
        registered_file,
    )

    invalid_claim = claim.model_copy(
        update={
            "attempt_id": claim.attempt_id + 1,
        }
    )

    before = get_file_state(
        repository,
        registered_file,
    )

    with pytest.raises(
        InvalidAttemptError,
        match="Invalid or finalized attempt",
    ):
        repository.finish_attempt(
            invalid_claim,
            AttemptCompletion(
                outcome=AttemptOutcome.STORED,
            ),
        )

    assert (
        get_file_state(
            repository,
            registered_file,
        )
        == before
    )

    assert (
        get_attempt_state(
            repository,
            claim,
        )[0]
        == "running"
    )


def test_renew_lease_unknown_run(
    repository,
    registered_file,
):
    claim = claim_registered_file(
        repository,
        registered_file,
    )

    invalid_claim = claim.model_copy(update={"run_id": uuid4()})

    before = get_file_state(
        repository,
        registered_file,
    )

    assert (
        repository.renew_lease(
            invalid_claim,
        )
        is False
    )

    assert (
        get_file_state(
            repository,
            registered_file,
        )
        == before
    )


def test_finish_attempt_unknown_run(
    repository,
    registered_file,
):
    claim = claim_registered_file(
        repository,
        registered_file,
    )

    invalid_claim = claim.model_copy(update={"run_id": uuid4()})

    with pytest.raises(InvalidRunError):
        repository.finish_attempt(
            invalid_claim,
            AttemptCompletion(
                outcome=AttemptOutcome.STORED,
            ),
        )

    assert (
        get_attempt_state(
            repository,
            claim,
        )[0]
        == "running"
    )


def get_run_state(repository, run_id):
    with repository._connect() as connection:
        return connection.execute(
            """
            SELECT
                status,
                started_at,
                last_heartbeat_at,
                lease_expires_at,
                finished_at
            FROM ingestion.runs
            WHERE run_id = %s
            """,
            (run_id,),
        ).fetchone()


def expire_run_lease(repository, run_id):
    with repository._connect() as connection:
        connection.execute(
            """
            UPDATE ingestion.runs
            SET
                last_heartbeat_at = clock_timestamp()
                    - INTERVAL '2 minutes',
                lease_expires_at = clock_timestamp()
                    - INTERVAL '1 minute'
            WHERE run_id = %s
              AND status = 'running'
            """,
            (run_id,),
        )


def test_create_run_lease(
    repository,
    registered_file,
):
    _, _, run_id = registered_file

    state = get_run_state(
        repository,
        run_id,
    )

    status, started, heartbeat, expires, finished = state

    assert status == "running"
    assert started == heartbeat
    assert expires > heartbeat
    assert finished is None

    assert (expires - heartbeat).total_seconds() == (repository.settings.run_lease_duration_seconds)


def test_renew_active_run_lease(
    repository,
    registered_file,
):
    _, _, run_id = registered_file

    with repository._connect() as connection:
        connection.execute(
            """
            UPDATE ingestion.runs
            SET
                last_heartbeat_at = last_heartbeat_at
                    - INTERVAL '1 second',
                lease_expires_at = lease_expires_at
                    - INTERVAL '1 second'
            WHERE run_id = %s
            """,
            (run_id,),
        )

    before = get_run_state(repository, run_id)

    assert repository.renew_run_lease(run_id) is True

    after = get_run_state(repository, run_id)

    assert after[0] == "running"
    assert after[1] == before[1]
    assert after[2] > before[2]
    assert after[3] > before[3]
    assert after[4] is None


def test_renew_expired_run_lease(
    repository,
    registered_file,
):
    _, _, run_id = registered_file

    expire_run_lease(repository, run_id)

    before = get_run_state(repository, run_id)

    assert repository.renew_run_lease(run_id) is False

    assert (
        get_run_state(
            repository,
            run_id,
        )
        == before
    )


def test_renew_unknown_run_lease(repository):
    assert (
        repository.renew_run_lease(
            uuid4(),
        )
        is False
    )


def test_claim_with_expired_run(
    repository,
    registered_file,
):
    source_file, target_id, run_id = registered_file

    expire_run_lease(repository, run_id)

    before = get_file_state(
        repository,
        registered_file,
    )

    with pytest.raises(
        InvalidRunError,
        match="Run lease expired",
    ):
        repository.claim_file(
            file_id=source_file.file_id,
            target_id=target_id,
            run_id=run_id,
        )

    assert (
        get_file_state(
            repository,
            registered_file,
        )
        == before
    )


def test_finish_expired_run(
    repository,
    registered_file,
):
    _, _, run_id = registered_file

    expire_run_lease(repository, run_id)

    before = get_run_state(repository, run_id)

    with pytest.raises(
        InvalidRunError,
        match="Run lease expired",
    ):
        repository.finish_run(
            run_id,
            status="completed",
            discovered_count=0,
            stored_count=0,
            skipped_count=0,
            failed_count=0,
        )

    assert (
        get_run_state(
            repository,
            run_id,
        )
        == before
    )


def test_finish_attempt_with_expired_run(
    repository,
    registered_file,
):
    _, _, run_id = registered_file

    claim = claim_registered_file(
        repository,
        registered_file,
    )

    expire_run_lease(repository, run_id)

    before = get_file_state(
        repository,
        registered_file,
    )

    with pytest.raises(
        InvalidRunError,
        match="Run lease expired",
    ):
        repository.finish_attempt(
            claim,
            AttemptCompletion(
                outcome=AttemptOutcome.STORED,
            ),
        )

    assert (
        get_file_state(
            repository,
            registered_file,
        )
        == before
    )

    assert (
        get_attempt_state(
            repository,
            claim,
        )[0]
        == "running"
    )


def test_renew_file_lease_with_expired_run(
    repository,
    registered_file,
):
    _, _, run_id = registered_file

    claim = claim_registered_file(
        repository,
        registered_file,
    )

    expire_run_lease(repository, run_id)

    before = get_file_state(
        repository,
        registered_file,
    )

    assert repository.renew_lease(claim) is False

    assert (
        get_file_state(
            repository,
            registered_file,
        )
        == before
    )


@pytest.mark.parametrize(
    "status",
    ["completed", "partial", "failed"],
)
def test_finish_run_clears_lease(
    repository,
    registered_file,
    status,
):
    _, _, run_id = registered_file

    before = get_run_state(repository, run_id)

    repository.finish_run(
        run_id,
        status=status,
        discovered_count=0,
        stored_count=0,
        skipped_count=0,
        failed_count=0,
    )

    after = get_run_state(repository, run_id)

    assert after[0] == status
    assert after[1] == before[1]
    assert after[2] == before[2]
    assert after[3] is None
    assert after[4] is not None

    assert (
        repository.renew_run_lease(
            run_id,
        )
        is False
    )

    def test_recover_expired_run(
        repository,
        registered_file,
    ):
        _, target_id, run_id = registered_file

        claim = claim_registered_file(
            repository,
            registered_file,
        )

        expire_run_lease(repository, run_id)

        recovered = repository.recover_expired_runs(
            target_id=target_id,
        )

        assert recovered == 1

        run = get_run_state(repository, run_id)

        assert run[0] == "abandoned"
        assert run[3] is None
        assert run[4] is not None

        state = get_file_state(
            repository,
            registered_file,
        )

        assert state[0] == "retry_pending"
        assert state[1] == 1
        assert state[2] is None
        assert state[3] is not None
        assert state[4] is None

        attempt = get_attempt_state(
            repository,
            claim,
        )

        assert attempt[0] == "abandoned"
        assert attempt[1] is not None
        assert attempt[2] == "RUN_LEASE_EXPIRED"
        assert attempt[3] == "Ingestion run lease expired"
        assert attempt[4] is True


def test_recover_run_without_attempts(
    repository,
    registered_file,
):
    _, target_id, run_id = registered_file

    before = get_file_state(
        repository,
        registered_file,
    )

    expire_run_lease(repository, run_id)

    assert (
        repository.recover_expired_runs(
            target_id=target_id,
        )
        == 1
    )

    run = get_run_state(repository, run_id)

    assert run[0] == "abandoned"
    assert run[3] is None
    assert run[4] is not None

    assert (
        get_file_state(
            repository,
            registered_file,
        )
        == before
    )


def test_recover_active_run(
    repository,
    registered_file,
):
    _, target_id, run_id = registered_file

    claim = claim_registered_file(
        repository,
        registered_file,
    )

    run_before = get_run_state(
        repository,
        run_id,
    )

    file_before = get_file_state(
        repository,
        registered_file,
    )

    assert (
        repository.recover_expired_runs(
            target_id=target_id,
        )
        == 0
    )

    assert (
        get_run_state(
            repository,
            run_id,
        )
        == run_before
    )

    assert (
        get_file_state(
            repository,
            registered_file,
        )
        == file_before
    )

    assert (
        get_attempt_state(
            repository,
            claim,
        )[0]
        == "running"
    )


def test_recover_run_with_active_file_lease(
    repository,
    registered_file,
):
    _, target_id, run_id = registered_file

    claim = claim_registered_file(
        repository,
        registered_file,
    )

    with repository._connect() as connection:
        connection.execute(
            """
            UPDATE ingestion.files
            SET lease_expires_at =
                clock_timestamp() + INTERVAL '1 hour'
            WHERE file_id = %s
                AND target_id = %s
            """,
            (claim.file_id, claim.target_id),
        )

    expire_run_lease(repository, run_id)

    # Individual recovery must not recover this file.
    assert (
        repository.recover_expired_attempts(
            target_id=target_id,
        )
        == 0
    )

    # Run recovery must recover it.
    assert (
        repository.recover_expired_runs(
            target_id=target_id,
        )
        == 1
    )

    assert (
        get_file_state(
            repository,
            registered_file,
        )[0]
        == "retry_pending"
    )

    assert (
        get_attempt_state(
            repository,
            claim,
        )[0]
        == "abandoned"
    )


def test_recover_run_preserves_stored_files(
    repository,
    registered_file,
):
    _, target_id, run_id = registered_file

    additional_file = register_additional_file(
        repository,
        registered_file,
    )

    first = claim_registered_file(
        repository,
        registered_file,
    )

    repository.finish_attempt(
        first,
        AttemptCompletion(
            outcome=AttemptOutcome.STORED,
        ),
    )

    second = claim_registered_file(
        repository,
        additional_file,
    )

    stored_before = get_file_state(
        repository,
        registered_file,
    )

    expire_run_lease(repository, run_id)

    assert (
        repository.recover_expired_runs(
            target_id=target_id,
        )
        == 1
    )

    assert (
        get_file_state(
            repository,
            registered_file,
        )
        == stored_before
    )

    assert (
        get_attempt_state(
            repository,
            first,
        )[0]
        == "stored"
    )

    assert (
        get_file_state(
            repository,
            additional_file,
        )[0]
        == "retry_pending"
    )

    assert (
        get_attempt_state(
            repository,
            second,
        )[0]
        == "abandoned"
    )


def test_recover_run_counters(
    repository,
    registered_file,
):
    _, target_id, run_id = registered_file

    additional_file = register_additional_file(
        repository,
        registered_file,
    )

    first = claim_registered_file(
        repository,
        registered_file,
    )

    repository.finish_attempt(
        first,
        AttemptCompletion(
            outcome=AttemptOutcome.STORED,
        ),
    )

    claim_registered_file(
        repository,
        additional_file,
    )

    with repository._connect() as connection:
        connection.execute(
            """
            UPDATE ingestion.runs
            SET discovered_count = 3
            WHERE run_id = %s
            """,
            (run_id,),
        )

    expire_run_lease(repository, run_id)

    assert (
        repository.recover_expired_runs(
            target_id=target_id,
        )
        == 1
    )

    with repository._connect() as connection:
        counters = connection.execute(
            """
            SELECT
                discovered_count,
                stored_count,
                skipped_count,
                failed_count,
                error_message
            FROM ingestion.runs
            WHERE run_id = %s
            """,
            (run_id,),
        ).fetchone()

    assert counters == (
        3,
        1,
        0,
        1,
        "Ingestion run lease expired",
    )


def test_run_recovery_idempotence(
    repository,
    registered_file,
):
    _, target_id, run_id = registered_file

    claim = claim_registered_file(
        repository,
        registered_file,
    )

    expire_run_lease(repository, run_id)

    assert (
        repository.recover_expired_runs(
            target_id=target_id,
        )
        == 1
    )

    run_before = get_run_state(
        repository,
        run_id,
    )

    attempt_before = get_attempt_state(
        repository,
        claim,
    )

    assert (
        repository.recover_expired_runs(
            target_id=target_id,
        )
        == 0
    )

    assert (
        get_run_state(
            repository,
            run_id,
        )
        == run_before
    )

    assert (
        get_attempt_state(
            repository,
            claim,
        )
        == attempt_before
    )


def test_run_recovery_target_isolation(
    repository,
    registered_file,
):
    _, target_id, run_id = registered_file

    expire_run_lease(repository, run_id)

    assert (
        repository.recover_expired_runs(
            target_id=f"unrelated-{uuid4().hex}",
        )
        == 0
    )

    assert (
        get_run_state(
            repository,
            run_id,
        )[0]
        == "running"
    )

    assert (
        repository.recover_expired_runs(
            target_id=target_id,
        )
        == 1
    )


@pytest.mark.parametrize(
    "limit",
    [-1, 0, 1001],
)
def test_invalid_run_recovery_limit(
    repository,
    registered_file,
    limit,
):
    _, target_id, _ = registered_file

    with pytest.raises(ValueError):
        repository.recover_expired_runs(
            target_id=target_id,
            limit=limit,
        )


def test_run_recovery_limit(
    repository,
    registered_file,
):
    _, target_id, first_run = registered_file

    second_run = repository.create_run(
        source=DataSource.GDELT,
        target_id=target_id,
    )

    expire_run_lease(repository, first_run)
    expire_run_lease(repository, second_run)

    assert (
        repository.recover_expired_runs(
            target_id=target_id,
            limit=1,
        )
        == 1
    )

    states = [
        get_run_state(repository, first_run)[0],
        get_run_state(repository, second_run)[0],
    ]

    assert sorted(states) == [
        "abandoned",
        "running",
    ]

    assert (
        repository.recover_expired_runs(
            target_id=target_id,
            limit=1,
        )
        == 1
    )

    assert (
        repository.recover_expired_runs(
            target_id=target_id,
            limit=1,
        )
        == 0
    )


def test_recover_expired_run(
    repository,
    registered_file,
):
    _, target_id, run_id = registered_file

    claim = claim_registered_file(
        repository,
        registered_file,
    )

    expire_run_lease(repository, run_id)

    assert (
        repository.recover_expired_runs(
            target_id=target_id,
        )
        == 1
    )

    run = get_run_state(repository, run_id)

    assert run[0] == "abandoned"
    assert run[3] is None
    assert run[4] is not None

    state = get_file_state(
        repository,
        registered_file,
    )

    assert state[0] == "retry_pending"
    assert state[1] == 1
    assert state[2] is None
    assert state[3] is not None
    assert state[4] is None

    attempt = get_attempt_state(
        repository,
        claim,
    )

    assert attempt[0] == "abandoned"
    assert attempt[1] is not None
    assert attempt[2] == "RUN_LEASE_EXPIRED"
    assert attempt[3] == "Ingestion run lease expired"
    assert attempt[4] is True


def test_claim_after_run_recovery(
    repository,
    registered_file,
):
    source_file, target_id, first_run = registered_file

    first_claim = claim_registered_file(
        repository,
        registered_file,
    )

    expire_run_lease(repository, first_run)

    assert (
        repository.recover_expired_runs(
            target_id=target_id,
        )
        == 1
    )

    make_retry_eligible(repository, first_claim)

    second_run = repository.create_run(
        source=source_file.source,
        target_id=target_id,
    )

    second_claim = repository.claim_file(
        file_id=source_file.file_id,
        target_id=target_id,
        run_id=second_run,
    )

    assert second_claim is not None
    assert second_claim.run_id == second_run
    assert second_claim.attempt_number == 2

    assert second_claim.attempt_id != first_claim.attempt_id

    repository.finish_attempt(
        second_claim,
        AttemptCompletion(
            outcome=AttemptOutcome.STORED,
        ),
    )

    state = get_file_state(
        repository,
        registered_file,
    )

    assert state[0] == "stored"
    assert state[1] == 2
    assert state[2] is not None
    assert state[4] is None

    assert (
        get_attempt_state(
            repository,
            first_claim,
        )[0]
        == "abandoned"
    )

    assert (
        get_attempt_state(
            repository,
            second_claim,
        )[0]
        == "stored"
    )

    assert (
        get_run_state(
            repository,
            first_run,
        )[0]
        == "abandoned"
    )


def test_stale_worker_after_run_recovery(
    repository,
    registered_file,
):
    source_file, target_id, first_run = registered_file

    first_claim = claim_registered_file(
        repository,
        registered_file,
    )

    expire_run_lease(repository, first_run)

    assert (
        repository.recover_expired_runs(
            target_id=target_id,
        )
        == 1
    )

    make_retry_eligible(repository, first_claim)

    second_run = repository.create_run(
        source=source_file.source,
        target_id=target_id,
    )

    second_claim = repository.claim_file(
        file_id=source_file.file_id,
        target_id=target_id,
        run_id=second_run,
    )

    assert second_claim is not None

    file_before = get_file_state(
        repository,
        registered_file,
    )

    attempt_before = get_attempt_state(
        repository,
        second_claim,
    )

    # The abandoned worker cannot renew its run.
    assert (
        repository.renew_run_lease(
            first_run,
        )
        is False
    )

    # The abandoned worker cannot renew its file.
    assert (
        repository.renew_lease(
            first_claim,
        )
        is False
    )

    # The abandoned worker cannot complete its attempt.
    with pytest.raises(
        InvalidRunError,
        match="Run is not active",
    ):
        repository.finish_attempt(
            first_claim,
            AttemptCompletion(
                outcome=AttemptOutcome.STORED,
            ),
        )

    # The new worker's state must remain unchanged.
    assert (
        get_file_state(
            repository,
            registered_file,
        )
        == file_before
    )

    assert (
        get_attempt_state(
            repository,
            second_claim,
        )
        == attempt_before
    )

    # The new worker remains authorized.
    assert (
        repository.renew_lease(
            second_claim,
        )
        is True
    )

    repository.finish_attempt(
        second_claim,
        AttemptCompletion(
            outcome=AttemptOutcome.STORED,
        ),
    )

    assert (
        get_file_state(
            repository,
            registered_file,
        )[0]
        == "stored"
    )


def test_run_recovery_rollback(
    repository,
    registered_file,
):
    _, target_id, run_id = registered_file

    additional_file = register_additional_file(
        repository,
        registered_file,
    )

    first_claim = claim_registered_file(
        repository,
        registered_file,
    )

    second_claim = claim_registered_file(
        repository,
        additional_file,
    )

    ordered_claims = sorted(
        [first_claim, second_claim],
        key=lambda claim: claim.file_id,
    )

    corrupted_claim = ordered_claims[1]

    # Introduce an inconsistent attempt counter.
    with repository._connect() as connection:
        connection.execute(
            """
            UPDATE ingestion.files
            SET attempt_count = attempt_count + 1
            WHERE file_id = %s
                AND target_id = %s
            """,
            (
                corrupted_claim.file_id,
                corrupted_claim.target_id,
            ),
        )

    expire_run_lease(repository, run_id)

    run_before = get_run_state(
        repository,
        run_id,
    )

    first_file_before = get_file_state(
        repository,
        registered_file,
    )

    second_file_before = get_file_state(
        repository,
        additional_file,
    )

    first_attempt_before = get_attempt_state(
        repository,
        first_claim,
    )

    second_attempt_before = get_attempt_state(
        repository,
        second_claim,
    )

    with pytest.raises(InvalidAttemptError):
        repository.recover_expired_runs(
            target_id=target_id,
        )

    assert (
        get_run_state(
            repository,
            run_id,
        )
        == run_before
    )

    assert (
        get_file_state(
            repository,
            registered_file,
        )
        == first_file_before
    )

    assert (
        get_file_state(
            repository,
            additional_file,
        )
        == second_file_before
    )

    assert (
        get_attempt_state(
            repository,
            first_claim,
        )
        == first_attempt_before
    )

    assert (
        get_attempt_state(
            repository,
            second_claim,
        )
        == second_attempt_before
    )


def test_concurrent_run_recovery(
    repository,
    registered_file,
):
    _, target_id, run_id = registered_file

    claim = claim_registered_file(
        repository,
        registered_file,
    )

    expire_run_lease(repository, run_id)

    barrier = Barrier(2)

    def recover():
        barrier.wait(timeout=10)

        return repository.recover_expired_runs(
            target_id=target_id,
        )

    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [executor.submit(recover) for _ in range(2)]

        results = [future.result(timeout=15) for future in futures]

    assert sorted(results) == [0, 1]

    assert (
        get_run_state(
            repository,
            run_id,
        )[0]
        == "abandoned"
    )

    assert (
        get_file_state(
            repository,
            registered_file,
        )[0]
        == "retry_pending"
    )

    assert (
        get_attempt_state(
            repository,
            claim,
        )[0]
        == "abandoned"
    )


def test_concurrent_run_and_file_recovery(
    repository,
    registered_file,
):
    _, target_id, run_id = registered_file

    additional_file = register_additional_file(
        repository,
        registered_file,
    )

    first_claim = claim_registered_file(
        repository,
        registered_file,
    )

    second_claim = claim_registered_file(
        repository,
        additional_file,
    )

    # Only the first file lease is expired.
    expire_lease(repository, first_claim)

    # The parent run is expired.
    expire_run_lease(repository, run_id)

    barrier = Barrier(2)

    def recover_files():
        barrier.wait(timeout=10)

        return repository.recover_expired_attempts(
            target_id=target_id,
        )

    def recover_runs():
        barrier.wait(timeout=10)

        return repository.recover_expired_runs(
            target_id=target_id,
        )

    with ThreadPoolExecutor(max_workers=2) as executor:
        file_future = executor.submit(recover_files)
        run_future = executor.submit(recover_runs)

        file_result = file_future.result(timeout=15)
        run_result = run_future.result(timeout=15)

    assert file_result in (0, 1)
    assert run_result == 1

    assert (
        get_run_state(
            repository,
            run_id,
        )[0]
        == "abandoned"
    )

    for file in (
        registered_file,
        additional_file,
    ):
        state = get_file_state(
            repository,
            file,
        )

        assert state[0] == "retry_pending"
        assert state[1] == 1
        assert state[4] is None

    first_attempt = get_attempt_state(
        repository,
        first_claim,
    )

    second_attempt = get_attempt_state(
        repository,
        second_claim,
    )

    assert first_attempt[0] == "abandoned"
    assert second_attempt[0] == "abandoned"

    assert first_attempt[2] in (
        "LEASE_EXPIRED",
        "RUN_LEASE_EXPIRED",
    )

    assert second_attempt[2] == "RUN_LEASE_EXPIRED"

    with repository._connect() as connection:
        counters = connection.execute(
            """
            SELECT
                stored_count,
                skipped_count,
                failed_count
            FROM ingestion.runs
            WHERE run_id = %s
            """,
            (run_id,),
        ).fetchone()

    assert counters == (0, 0, 2)


def test_concurrent_expired_run_renewal_and_recovery(
    repository,
    registered_file,
):
    _, target_id, run_id = registered_file

    claim = claim_registered_file(
        repository,
        registered_file,
    )

    expire_run_lease(repository, run_id)

    run_before = get_run_state(
        repository,
        run_id,
    )

    file_before = get_file_state(
        repository,
        registered_file,
    )

    attempt_before = get_attempt_state(
        repository,
        claim,
    )

    barrier = Barrier(2)

    def renew():
        barrier.wait(timeout=10)

        return repository.renew_run_lease(
            run_id,
        )

    def recover():
        barrier.wait(timeout=10)

        return repository.recover_expired_runs(
            target_id=target_id,
        )

    with ThreadPoolExecutor(max_workers=2) as executor:
        renew_future = executor.submit(renew)
        recover_future = executor.submit(recover)

        renewed = renew_future.result(timeout=15)
        recovered = recover_future.result(timeout=15)

    # An expired run must never be renewed.
    assert renewed is False

    # SKIP LOCKED may temporarily skip the expired run.
    assert recovered in (0, 1)

    if recovered == 0:
        # The renewal must not have modified any state.
        assert (
            get_run_state(
                repository,
                run_id,
            )
            == run_before
        )

        assert (
            get_file_state(
                repository,
                registered_file,
            )
            == file_before
        )

        assert (
            get_attempt_state(
                repository,
                claim,
            )
            == attempt_before
        )

    # Both concurrent transactions have now completed.
    # A subsequent recovery must process any remaining run.
    recovered_after = repository.recover_expired_runs(
        target_id=target_id,
    )

    # Exactly one recovery must have occurred.
    assert recovered + recovered_after == 1

    run = get_run_state(
        repository,
        run_id,
    )

    assert run[0] == "abandoned"
    assert run[3] is None

    attempt = get_attempt_state(
        repository,
        claim,
    )

    assert attempt[0] == "abandoned"
    assert attempt[2] == "RUN_LEASE_EXPIRED"

    file_state = get_file_state(
        repository,
        registered_file,
    )

    assert file_state[0] == "retry_pending"
    assert file_state[1] == 1
    assert file_state[4] is None

    # Recovery must remain idempotent.
    assert (
        repository.recover_expired_runs(
            target_id=target_id,
        )
        == 0
    )


def test_concurrent_active_run_renewal_and_recovery(
    repository,
    registered_file,
):
    _, target_id, run_id = registered_file

    claim = claim_registered_file(
        repository,
        registered_file,
    )

    file_before = get_file_state(
        repository,
        registered_file,
    )

    attempt_before = get_attempt_state(
        repository,
        claim,
    )

    barrier = Barrier(2)

    def renew():
        barrier.wait(timeout=10)

        return repository.renew_run_lease(
            run_id,
        )

    def recover():
        barrier.wait(timeout=10)

        return repository.recover_expired_runs(
            target_id=target_id,
        )

    with ThreadPoolExecutor(max_workers=2) as executor:
        renew_future = executor.submit(renew)
        recover_future = executor.submit(recover)

        renewed = renew_future.result(timeout=15)
        recovered = recover_future.result(timeout=15)

    assert renewed is True
    assert recovered == 0

    assert (
        get_run_state(
            repository,
            run_id,
        )[0]
        == "running"
    )

    assert (
        get_file_state(
            repository,
            registered_file,
        )
        == file_before
    )

    assert (
        get_attempt_state(
            repository,
            claim,
        )
        == attempt_before
    )


def test_run_recovery_skips_locked_expired_run(
    repository,
    registered_file,
):
    _, target_id, run_id = registered_file

    claim = claim_registered_file(
        repository,
        registered_file,
    )

    expire_run_lease(repository, run_id)

    run_before = get_run_state(
        repository,
        run_id,
    )

    file_before = get_file_state(
        repository,
        registered_file,
    )

    attempt_before = get_attempt_state(
        repository,
        claim,
    )

    # Explicitly lock the expired run.
    with repository._connect() as connection:
        connection.execute(
            """
            SELECT run_id
            FROM ingestion.runs
            WHERE run_id = %s
            FOR UPDATE
            """,
            (run_id,),
        ).fetchone()

        # Recovery uses a separate database connection.
        recovered = repository.recover_expired_runs(
            target_id=target_id,
        )

        assert recovered == 0

    # The lock has been released.
    assert (
        get_run_state(
            repository,
            run_id,
        )
        == run_before
    )

    assert (
        get_file_state(
            repository,
            registered_file,
        )
        == file_before
    )

    assert (
        get_attempt_state(
            repository,
            claim,
        )
        == attempt_before
    )

    # The expired run can now be recovered.
    assert (
        repository.recover_expired_runs(
            target_id=target_id,
        )
        == 1
    )

    assert (
        get_run_state(
            repository,
            run_id,
        )[0]
        == "abandoned"
    )

    assert (
        get_file_state(
            repository,
            registered_file,
        )[0]
        == "retry_pending"
    )

    assert (
        get_attempt_state(
            repository,
            claim,
        )[0]
        == "abandoned"
    )


def wait_for_blocked_transaction(
    connection,
    *,
    timeout: float = 3.0,
) -> None:
    """Wait until another transaction is blocked by this connection."""

    blocker_pid = connection.execute("SELECT pg_backend_pid()").fetchone()[0]

    deadline = monotonic() + timeout

    while monotonic() < deadline:
        # Refresh PostgreSQL activity information without
        # committing the transaction or releasing its locks.
        connection.execute("SELECT pg_stat_clear_snapshot()")

        blocked = connection.execute(
            """
            SELECT EXISTS (
                SELECT 1
                FROM pg_stat_activity AS a
                WHERE a.pid <> pg_backend_pid()
                    AND %s = ANY(pg_blocking_pids(a.pid))
            )
            """,
            (blocker_pid,),
        ).fetchone()[0]

        if blocked:
            return

        sleep(0.02)

    raise AssertionError(
        f"No transaction was blocked by backend {blocker_pid} within {timeout} seconds"
    )


def test_run_renewal_expires_during_lock_wait(
    repository,
    registered_file,
):
    _, _, run_id = registered_file

    # Configure a short but initially valid lease.
    with repository._connect() as connection:
        connection.execute(
            """
            UPDATE ingestion.runs
            SET last_heartbeat_at = clock_timestamp(),
                lease_expires_at =
                    clock_timestamp() + INTERVAL '5 seconds'
            WHERE run_id = %s
            """,
            (run_id,),
        )

    run_before = get_run_state(
        repository,
        run_id,
    )

    with ThreadPoolExecutor(max_workers=1) as executor:
        with repository._connect() as connection:
            # Prevent the renewal from acquiring the run lock.
            connection.execute(
                """
                SELECT run_id
                FROM ingestion.runs
                WHERE run_id = %s
                FOR UPDATE
                """,
                (run_id,),
            ).fetchone()

            future = executor.submit(
                repository.renew_run_lease,
                run_id,
            )

            # Verify that the worker is genuinely blocked.
            wait_for_blocked_transaction(connection)

            # The lease must still be valid at this point.
            active = connection.execute(
                """
                SELECT lease_expires_at > clock_timestamp()
                FROM ingestion.runs
                WHERE run_id = %s
                """,
                (run_id,),
            ).fetchone()[0]

            assert active is True
            assert not future.done()

            # Keep the lock until the lease expires naturally.
            connection.execute(
                """
                SELECT pg_sleep(
                    GREATEST(
                        0,
                        EXTRACT(
                            EPOCH FROM (
                                lease_expires_at
                                - clock_timestamp()
                            )
                        )
                    )::double precision + 0.1
                )
                FROM ingestion.runs
                WHERE run_id = %s
                """,
                (run_id,),
            )

            expired = connection.execute(
                """
                SELECT lease_expires_at <= clock_timestamp()
                FROM ingestion.runs
                WHERE run_id = %s
                """,
                (run_id,),
            ).fetchone()[0]

            assert expired is True
            assert not future.done()

        # The blocking transaction has released its lock.
        renewed = future.result(timeout=10)

    # The worker must not resurrect an expired lease.
    assert renewed is False

    # A rejected renewal must not modify the run.
    assert (
        get_run_state(
            repository,
            run_id,
        )
        == run_before
    )


def set_short_run_lease(
    repository,
    run_id,
):
    with repository._connect() as connection:
        connection.execute(
            """
            UPDATE ingestion.runs
            SET last_heartbeat_at = clock_timestamp(),
                lease_expires_at =
                    clock_timestamp() + INTERVAL '5 seconds'
            WHERE run_id = %s
            """,
            (run_id,),
        )


def set_short_file_lease(
    repository,
    claim,
):
    with repository._connect() as connection:
        connection.execute(
            """
            UPDATE ingestion.files
            SET lease_expires_at =
                clock_timestamp() + INTERVAL '5 seconds'
            WHERE file_id = %s
                AND target_id = %s
            """,
            (claim.file_id, claim.target_id),
        )


def wait_until_lease_expires(
    connection,
    lease_expires_at,
):
    active = connection.execute(
        """
        SELECT %s::TIMESTAMPTZ > clock_timestamp()
        """,
        (lease_expires_at,),
    ).fetchone()[0]

    assert active is True

    connection.execute(
        """
        SELECT pg_sleep(
            GREATEST(
                0,
                EXTRACT(
                    EPOCH FROM (
                        %s::TIMESTAMPTZ - clock_timestamp()
                    )
                )
            )::double precision + 0.1
        )
        """,
        (lease_expires_at,),
    )

    expired = connection.execute(
        """
        SELECT %s::TIMESTAMPTZ <= clock_timestamp()
        """,
        (lease_expires_at,),
    ).fetchone()[0]

    assert expired is True


def lock_registered_file(
    connection,
    registered_file,
):
    source_file, target_id, _ = registered_file

    row = connection.execute(
        """
        SELECT file_id
        FROM ingestion.files
        WHERE file_id = %s
            AND target_id = %s
        FOR UPDATE
        """,
        (source_file.file_id, target_id),
    ).fetchone()

    assert row is not None


def test_claim_expires_during_lock_wait(
    repository,
    registered_file,
):
    source_file, target_id, run_id = registered_file

    set_short_run_lease(repository, run_id)

    run_before = get_run_state(repository, run_id)

    file_before = get_file_state(
        repository,
        registered_file,
    )

    with ThreadPoolExecutor(max_workers=1) as executor:
        with repository._connect() as connection:
            lock_registered_file(
                connection,
                registered_file,
            )

            future = executor.submit(
                repository.claim_file,
                file_id=source_file.file_id,
                target_id=target_id,
                run_id=run_id,
            )

            wait_for_blocked_transaction(connection)

            assert not future.done()

            wait_until_lease_expires(
                connection,
                run_before[3],
            )

            assert not future.done()

        with pytest.raises(InvalidRunError):
            future.result(timeout=10)

    assert (
        get_run_state(
            repository,
            run_id,
        )
        == run_before
    )

    assert (
        get_file_state(
            repository,
            registered_file,
        )
        == file_before
    )

    with repository._connect() as connection:
        attempt_count = connection.execute(
            """
            SELECT COUNT(*)
            FROM ingestion.attempts
            WHERE run_id = %s
            """,
            (run_id,),
        ).fetchone()[0]

    assert attempt_count == 0


@pytest.mark.parametrize(
    "expired_lease",
    ["run", "file"],
)
def test_finish_attempt_expires_during_lock_wait(
    repository,
    registered_file,
    expired_lease,
):
    _, _, run_id = registered_file

    claim = claim_registered_file(
        repository,
        registered_file,
    )

    if expired_lease == "run":
        set_short_run_lease(repository, run_id)
        expected_error = InvalidRunError
    else:
        set_short_file_lease(repository, claim)
        expected_error = InvalidAttemptError

    run_before = get_run_state(
        repository,
        run_id,
    )

    file_before = get_file_state(
        repository,
        registered_file,
    )

    attempt_before = get_attempt_state(
        repository,
        claim,
    )

    lease_expires_at = run_before[3] if expired_lease == "run" else file_before[4]

    with ThreadPoolExecutor(max_workers=1) as executor:
        with repository._connect() as connection:
            lock_registered_file(
                connection,
                registered_file,
            )

            future = executor.submit(
                repository.finish_attempt,
                claim,
                AttemptCompletion(
                    outcome=AttemptOutcome.STORED,
                ),
            )

            wait_for_blocked_transaction(connection)

            wait_until_lease_expires(
                connection,
                lease_expires_at,
            )

            assert not future.done()

        with pytest.raises(expected_error):
            future.result(timeout=10)

    assert (
        get_run_state(
            repository,
            run_id,
        )
        == run_before
    )

    assert (
        get_file_state(
            repository,
            registered_file,
        )
        == file_before
    )

    assert (
        get_attempt_state(
            repository,
            claim,
        )
        == attempt_before
    )


@pytest.mark.parametrize(
    "expired_lease",
    ["run", "file"],
)
def test_file_renewal_expires_during_lock_wait(
    repository,
    registered_file,
    expired_lease,
):
    _, _, run_id = registered_file

    claim = claim_registered_file(
        repository,
        registered_file,
    )

    if expired_lease == "run":
        set_short_run_lease(repository, run_id)
    else:
        set_short_file_lease(repository, claim)

    run_before = get_run_state(
        repository,
        run_id,
    )

    file_before = get_file_state(
        repository,
        registered_file,
    )

    attempt_before = get_attempt_state(
        repository,
        claim,
    )

    lease_expires_at = run_before[3] if expired_lease == "run" else file_before[4]

    with ThreadPoolExecutor(max_workers=1) as executor:
        with repository._connect() as connection:
            lock_registered_file(
                connection,
                registered_file,
            )

            future = executor.submit(
                repository.renew_lease,
                claim,
            )

            wait_for_blocked_transaction(connection)

            wait_until_lease_expires(
                connection,
                lease_expires_at,
            )

            assert not future.done()

        renewed = future.result(timeout=10)

    assert renewed is False

    assert (
        get_run_state(
            repository,
            run_id,
        )
        == run_before
    )

    assert (
        get_file_state(
            repository,
            registered_file,
        )
        == file_before
    )

    assert (
        get_attempt_state(
            repository,
            claim,
        )
        == attempt_before
    )


def test_finish_run_expires_during_lock_wait(
    repository,
    registered_file,
):
    _, _, run_id = registered_file

    set_short_run_lease(repository, run_id)

    run_before = get_run_state(
        repository,
        run_id,
    )

    with ThreadPoolExecutor(max_workers=1) as executor:
        with repository._connect() as connection:
            connection.execute(
                """
                SELECT run_id
                FROM ingestion.runs
                WHERE run_id = %s
                FOR UPDATE
                """,
                (run_id,),
            ).fetchone()

            future = executor.submit(
                repository.finish_run,
                run_id,
                status="completed",
                discovered_count=0,
                stored_count=0,
                skipped_count=0,
                failed_count=0,
            )

            wait_for_blocked_transaction(connection)

            wait_until_lease_expires(
                connection,
                run_before[3],
            )

            assert not future.done()

        with pytest.raises(InvalidRunError):
            future.result(timeout=10)

    assert (
        get_run_state(
            repository,
            run_id,
        )
        == run_before
    )


def test_run_heartbeat_renews_postgres_lease(
    repository,
    registered_file,
):
    _, _, run_id = registered_file

    renewed = Event()

    def get_lease_expiration():
        with repository._connect() as connection:
            return connection.execute(
                """
                SELECT lease_expires_at
                FROM ingestion.runs
                WHERE run_id = %s
                """,
                (run_id,),
            ).fetchone()[0]

    initial_expiration = get_lease_expiration()

    def renew():
        result = repository.renew_run_lease(run_id)

        if result:
            renewed.set()

        return result

    worker = HeartbeatWorker(
        name="integration-run",
        renew=renew,
        interval_seconds=0.1,
    )

    with worker:
        assert renewed.wait(timeout=5)

        worker.check()

        assert get_lease_expiration() > initial_expiration

    assert not worker.is_running
    assert not worker.failed


def test_attempt_heartbeat_renews_postgres_lease(
    repository,
    registered_file,
):
    claim = claim_registered_file(
        repository,
        registered_file,
    )

    renewed = Event()

    def get_lease_expiration():
        with repository._connect() as connection:
            return connection.execute(
                """
                SELECT lease_expires_at
                FROM ingestion.files
                WHERE file_id = %s
                  AND target_id = %s
                """,
                (claim.file_id, claim.target_id),
            ).fetchone()[0]

    initial_expiration = get_lease_expiration()

    def renew():
        result = repository.renew_lease(claim)

        if result:
            renewed.set()

        return result

    worker = HeartbeatWorker(
        name="integration-attempt",
        renew=renew,
        interval_seconds=0.1,
    )

    with worker:
        assert renewed.wait(timeout=5)

        worker.check()

        assert get_lease_expiration() > initial_expiration

    assert not worker.is_running
    assert not worker.failed


def test_concurrent_postgres_heartbeats(
    repository,
    registered_file,
):
    _, target_id, run_id = registered_file

    claim = claim_registered_file(
        repository,
        registered_file,
    )

    run_renewed = Event()
    attempt_renewed = Event()

    def renew_run():
        result = repository.renew_run_lease(run_id)

        if result:
            run_renewed.set()

        return result

    def renew_attempt():
        result = repository.renew_lease(claim)

        if result:
            attempt_renewed.set()

        return result

    run_worker = HeartbeatWorker(
        name="integration-run",
        renew=renew_run,
        interval_seconds=0.1,
    )

    attempt_worker = HeartbeatWorker(
        name="integration-attempt",
        renew=renew_attempt,
        interval_seconds=0.1,
    )

    with run_worker, attempt_worker:
        assert run_renewed.wait(timeout=5)
        assert attempt_renewed.wait(timeout=5)

        for _ in range(5):
            run_renewed.clear()
            attempt_renewed.clear()

            assert (
                repository.recover_expired_runs(
                    target_id=target_id,
                )
                == 0
            )

            assert (
                repository.recover_expired_attempts(
                    target_id=target_id,
                )
                == 0
            )

            assert run_renewed.wait(timeout=5)
            assert attempt_renewed.wait(timeout=5)

            run_worker.check()
            attempt_worker.check()

    assert not run_worker.is_running
    assert not attempt_worker.is_running

    assert not run_worker.failed
    assert not attempt_worker.failed


def test_attempt_heartbeat_detects_expired_postgres_lease(
    repository,
    registered_file,
):
    claim = claim_registered_file(
        repository,
        registered_file,
    )

    rejected = Event()

    expire_lease(repository, claim)

    def renew():
        result = repository.renew_lease(claim)

        if not result:
            rejected.set()

        return result

    worker = HeartbeatWorker(
        name="expired-attempt",
        renew=renew,
        interval_seconds=0.1,
    )

    with pytest.raises(LeaseLostError):
        with worker:
            assert rejected.wait(timeout=5)

    assert worker.failed
    assert not worker.is_running


def test_run_heartbeat_detects_expired_postgres_lease(
    repository,
    registered_file,
):
    _, _, run_id = registered_file

    rejected = Event()

    expire_run_lease(repository, run_id)

    def renew():
        result = repository.renew_run_lease(run_id)

        if not result:
            rejected.set()

        return result

    worker = HeartbeatWorker(
        name="expired-run",
        renew=renew,
        interval_seconds=0.1,
    )

    with pytest.raises(LeaseLostError):
        with worker:
            assert rejected.wait(timeout=5)

    assert worker.failed
    assert not worker.is_running


def test_recovery_after_heartbeat_shutdown(
    repository,
    registered_file,
):
    source_file, target_id, run_id = registered_file

    claim = claim_registered_file(
        repository,
        registered_file,
    )

    run_renewed = Event()
    attempt_renewed = Event()

    def renew_run():
        result = repository.renew_run_lease(run_id)

        if result:
            run_renewed.set()

        return result

    def renew_attempt():
        result = repository.renew_lease(claim)

        if result:
            attempt_renewed.set()

        return result

    run_worker = HeartbeatWorker(
        name="recovery-run",
        renew=renew_run,
        interval_seconds=0.1,
    )

    attempt_worker = HeartbeatWorker(
        name="recovery-attempt",
        renew=renew_attempt,
        interval_seconds=0.1,
    )

    with run_worker, attempt_worker:
        assert run_renewed.wait(timeout=5)
        assert attempt_renewed.wait(timeout=5)

    assert not run_worker.is_running
    assert not attempt_worker.is_running

    # Simulate the passage of time after a worker crash.
    expire_run_lease(repository, run_id)

    assert (
        repository.recover_expired_runs(
            target_id=target_id,
        )
        == 1
    )

    with repository._connect() as connection:
        run = connection.execute(
            """
            SELECT status, lease_expires_at, finished_at
            FROM ingestion.runs
            WHERE run_id = %s
            """,
            (run_id,),
        ).fetchone()

        file = connection.execute(
            """
            SELECT status, lease_expires_at, next_retry_at
            FROM ingestion.files
            WHERE file_id = %s
              AND target_id = %s
            """,
            (source_file.file_id, target_id),
        ).fetchone()

        attempt = connection.execute(
            """
            SELECT outcome, error_code, retryable
            FROM ingestion.attempts
            WHERE attempt_id = %s
            """,
            (claim.attempt_id,),
        ).fetchone()

    assert run[0] == "abandoned"
    assert run[1] is None
    assert run[2] is not None

    assert file[0] == "retry_pending"
    assert file[1] is None
    assert file[2] is not None

    assert attempt[0] == "abandoned"
    assert attempt[1] == "RUN_LEASE_EXPIRED"
    assert attempt[2] is True

    assert repository.renew_run_lease(run_id) is False
    assert repository.renew_lease(claim) is False

    assert (
        repository.recover_expired_runs(
            target_id=target_id,
        )
        == 0
    )


def test_postgres_heartbeat_stops_renewing(
    repository,
    registered_file,
):
    _, _, run_id = registered_file

    renewed = Event()

    def renew():
        result = repository.renew_run_lease(run_id)

        if result:
            renewed.set()

        return result

    worker = HeartbeatWorker(
        name="shutdown-run",
        renew=renew,
        interval_seconds=0.1,
    )

    with worker:
        assert renewed.wait(timeout=5)

    assert not worker.is_running

    renewed.clear()

    repository.finish_run(
        run_id,
        status="completed",
        discovered_count=0,
        stored_count=0,
        skipped_count=0,
        failed_count=0,
    )

    assert not renewed.wait(timeout=0.3)

    with repository._connect() as connection:
        state = connection.execute(
            """
            SELECT status, lease_expires_at, finished_at
            FROM ingestion.runs
            WHERE run_id = %s
            """,
            (run_id,),
        ).fetchone()

    assert state[0] == "completed"
    assert state[1] is None
    assert state[2] is not None

    assert not worker.failed


def test_get_discovered_file_status(
    repository,
    registered_file,
):
    source_file, target_id, _ = registered_file

    status = repository.get_file_status(
        file_id=source_file.file_id,
        target_id=target_id,
    )

    assert status == PersistentFileStatus.DISCOVERED


def test_get_in_progress_file_status(
    repository,
    registered_file,
):
    source_file, target_id, _ = registered_file

    claim_registered_file(
        repository,
        registered_file,
    )

    status = repository.get_file_status(
        file_id=source_file.file_id,
        target_id=target_id,
    )

    assert status == PersistentFileStatus.IN_PROGRESS


def test_get_stored_file_status(
    repository,
    registered_file,
):
    source_file, target_id, _ = registered_file

    claim = claim_registered_file(
        repository,
        registered_file,
    )

    repository.finish_attempt(
        claim,
        AttemptCompletion(
            outcome=AttemptOutcome.STORED,
        ),
    )

    status = repository.get_file_status(
        file_id=source_file.file_id,
        target_id=target_id,
    )

    assert status == PersistentFileStatus.STORED


def test_get_unknown_file_status(
    repository,
    registered_file,
):
    _, target_id, _ = registered_file

    status = repository.get_file_status(
        file_id="unknown-file",
        target_id=target_id,
    )

    assert status is None


def test_get_file_status_target_isolation(
    repository,
    registered_file,
):
    source_file, target_id, _ = registered_file

    status = repository.get_file_status(
        file_id=source_file.file_id,
        target_id=f"{target_id}-other",
    )

    assert status is None


def test_get_recovered_file_status(
    repository,
    registered_file,
):
    source_file, target_id, _ = registered_file

    claim = claim_registered_file(
        repository,
        registered_file,
    )

    expire_lease(repository, claim)

    assert (
        repository.recover_expired_attempts(
            target_id=target_id,
        )
        == 1
    )

    status = repository.get_file_status(
        file_id=source_file.file_id,
        target_id=target_id,
    )

    assert status == PersistentFileStatus.RETRY_PENDING


def test_backlog_includes_discovered_file(
    repository,
    registered_file,
):
    source_file, target_id, _ = registered_file

    files = repository.list_pending_files(
        source=source_file.source,
        target_id=target_id,
    )

    assert files == [source_file]


def test_backlog_excludes_in_progress_file(
    repository,
    registered_file,
):
    source_file, target_id, _ = registered_file

    claim_registered_file(
        repository,
        registered_file,
    )

    assert (
        repository.list_pending_files(
            source=source_file.source,
            target_id=target_id,
        )
        == []
    )


def test_backlog_excludes_stored_file(
    repository,
    registered_file,
):
    source_file, target_id, _ = registered_file

    claim = claim_registered_file(
        repository,
        registered_file,
    )

    repository.finish_attempt(
        claim,
        AttemptCompletion(
            outcome=AttemptOutcome.STORED,
        ),
    )

    assert (
        repository.list_pending_files(
            source=source_file.source,
            target_id=target_id,
        )
        == []
    )


def test_backlog_excludes_permanent_failure(
    repository,
    registered_file,
):
    source_file, target_id, _ = registered_file

    claim = claim_registered_file(
        repository,
        registered_file,
    )

    repository.finish_attempt(
        claim,
        AttemptCompletion(
            outcome=AttemptOutcome.DOWNLOAD_FAILED,
            retryable=False,
            http_status=403,
            error_code="DownloadError",
            error_message="Forbidden",
        ),
    )

    assert (
        repository.list_pending_files(
            source=source_file.source,
            target_id=target_id,
        )
        == []
    )


@pytest.mark.parametrize(
    "retry_delay",
    [-60, 3600],
)
def test_backlog_retry_eligibility(
    repository,
    registered_file,
    retry_delay,
):
    source_file, target_id, _ = registered_file

    claim = claim_registered_file(
        repository,
        registered_file,
    )

    repository.finish_attempt(
        claim,
        AttemptCompletion(
            outcome=AttemptOutcome.DOWNLOAD_FAILED,
            retryable=True,
            next_retry_at=(datetime.now(UTC) + timedelta(seconds=retry_delay)),
            http_status=404,
            error_code="DownloadError",
            error_message="Archive not available",
        ),
    )

    files = repository.list_pending_files(
        source=source_file.source,
        target_id=target_id,
    )

    if retry_delay < 0:
        assert files == [source_file]
    else:
        assert files == []


def test_backlog_target_isolation(
    repository,
    registered_file,
):
    source_file, target_id, _ = registered_file

    assert (
        repository.list_pending_files(
            source=source_file.source,
            target_id=f"{target_id}-other",
        )
        == []
    )


def test_backlog_respects_limit(
    repository,
    registered_file,
):
    source_file, target_id, _ = registered_file

    register_additional_file(
        repository,
        registered_file,
    )

    files = repository.list_pending_files(
        source=source_file.source,
        target_id=target_id,
        limit=1,
    )

    assert len(files) == 1

    all_files = repository.list_pending_files(
        source=source_file.source,
        target_id=target_id,
        limit=100,
    )

    assert len(all_files) == 2
    assert files == all_files[:1]


@pytest.mark.parametrize("limit", [-1, 0, 1001])
def test_invalid_backlog_limit(
    repository,
    registered_file,
    limit,
):
    source_file, target_id, _ = registered_file

    with pytest.raises(
        ValueError,
        match="Backlog limit",
    ):
        repository.list_pending_files(
            source=source_file.source,
            target_id=target_id,
            limit=limit,
        )


def test_backlog_includes_recovered_file(
    repository,
    registered_file,
):
    source_file, target_id, _ = registered_file

    claim = claim_registered_file(
        repository,
        registered_file,
    )

    expire_lease(repository, claim)

    assert (
        repository.recover_expired_attempts(
            target_id=target_id,
        )
        == 1
    )

    with repository._connect() as connection:
        connection.execute(
            """
            UPDATE ingestion.files
            SET next_retry_at =
                clock_timestamp() - INTERVAL '1 minute'
            WHERE file_id = %s
              AND target_id = %s
            """,
            (source_file.file_id, target_id),
        )

    files = repository.list_pending_files(
        source=source_file.source,
        target_id=target_id,
    )

    assert files == [source_file]


def test_backlog_prioritizes_oldest_publication(
    repository,
    registered_file,
):
    source_file, target_id, _ = registered_file

    older_timestamp = source_file.publication_timestamp - timedelta(hours=1)

    older_filename = f"{older_timestamp:%Y%m%d%H%M%S}.export.CSV.zip"

    older_file = SourceFile(
        source=source_file.source,
        dataset=source_file.dataset,
        publication_timestamp=older_timestamp,
        filename=older_filename,
        url=(f"https://data.gdeltproject.org/gdeltv2/{older_filename}"),
        expected_size=1000,
        checksum="b" * 32,
    )

    try:
        repository.register_publication(
            source=older_file.source,
            publication_timestamp=older_timestamp,
        )

        repository.register_file(
            older_file,
            target_id=target_id,
            storage_backend="local",
            storage_bucket="bronze",
        )

        files = repository.list_pending_files(
            source=source_file.source,
            target_id=target_id,
        )

        assert files == [older_file, source_file]

    finally:
        with repository._connect() as connection:
            connection.execute(
                """
                DELETE FROM ingestion.files
                WHERE file_id = %s
                  AND target_id = %s
                """,
                (older_file.file_id, target_id),
            )

            connection.execute(
                """
                DELETE FROM ingestion.publications p
                WHERE p.source = %s
                  AND p.publication_timestamp = %s
                  AND NOT EXISTS (
                      SELECT 1
                      FROM ingestion.files f
                      WHERE f.source = p.source
                        AND f.publication_timestamp =
                            p.publication_timestamp
                  )
                """,
                (
                    older_file.source.value,
                    older_timestamp,
                ),
            )


def test_first_claim_has_no_previous_failures(
    repository,
    registered_file,
):
    claim = claim_registered_file(
        repository,
        registered_file,
    )

    assert claim.attempt_number == 1
    assert claim.previous_failure_count == 0
    assert claim.failure_number == 1


@pytest.mark.parametrize(
    "failure_outcome",
    [
        AttemptOutcome.DOWNLOAD_FAILED,
        AttemptOutcome.STORAGE_FAILED,
    ],
)
def test_technical_failure_consumes_retry_budget(
    repository,
    registered_file,
    failure_outcome,
):
    source_file, target_id, run_id = registered_file

    first_claim = claim_registered_file(
        repository,
        registered_file,
    )

    repository.finish_attempt(
        first_claim,
        AttemptCompletion(
            outcome=failure_outcome,
            retryable=True,
            next_retry_at=datetime.now(UTC) - timedelta(seconds=1),
            error_code="TEST_TECHNICAL_FAILURE",
            error_message="Simulated technical failure",
        ),
    )

    second_claim = repository.claim_file(
        file_id=source_file.file_id,
        target_id=target_id,
        run_id=run_id,
    )

    assert second_claim is not None
    assert second_claim.attempt_number == 2
    assert second_claim.previous_failure_count == 1
    assert second_claim.failure_number == 2


def test_abandoned_attempt_does_not_consume_retry_budget(
    repository,
    registered_file,
):
    source_file, target_id, run_id = registered_file

    first_claim = claim_registered_file(
        repository,
        registered_file,
    )

    expire_lease(repository, first_claim)

    recovered = repository.recover_expired_attempts(
        target_id=target_id,
    )

    assert recovered == 1

    make_retry_eligible(repository, first_claim)

    second_claim = repository.claim_file(
        file_id=source_file.file_id,
        target_id=target_id,
        run_id=run_id,
    )

    assert second_claim is not None
    assert second_claim.attempt_number == 2
    assert second_claim.previous_failure_count == 0
    assert second_claim.failure_number == 1


def test_failure_count_excludes_abandoned_attempts(
    repository,
    registered_file,
):
    source_file, target_id, run_id = registered_file

    outcomes = [
        AttemptOutcome.DOWNLOAD_FAILED,
        AttemptOutcome.ABANDONED,
        AttemptOutcome.STORAGE_FAILED,
        AttemptOutcome.ABANDONED,
        AttemptOutcome.DOWNLOAD_FAILED,
    ]

    expected_failure_count = 0

    for attempt_number, outcome in enumerate(outcomes, start=1):
        claim = repository.claim_file(
            file_id=source_file.file_id,
            target_id=target_id,
            run_id=run_id,
        )

        assert claim is not None
        assert claim.attempt_number == attempt_number
        assert claim.previous_failure_count == expected_failure_count

        if outcome == AttemptOutcome.ABANDONED:
            expire_lease(repository, claim)

            assert (
                repository.recover_expired_attempts(
                    target_id=target_id,
                )
                == 1
            )

            make_retry_eligible(repository, claim)

        else:
            repository.finish_attempt(
                claim,
                AttemptCompletion(
                    outcome=outcome,
                    retryable=True,
                    next_retry_at=(datetime.now(UTC) - timedelta(seconds=1)),
                    error_code="TEST_FAILURE",
                    error_message="Simulated technical failure",
                ),
            )

            expected_failure_count += 1

    final_claim = repository.claim_file(
        file_id=source_file.file_id,
        target_id=target_id,
        run_id=run_id,
    )

    assert final_claim is not None
    assert final_claim.attempt_number == 6
    assert final_claim.previous_failure_count == 3
    assert final_claim.failure_number == 4

    repository.finish_attempt(
        final_claim,
        AttemptCompletion(
            outcome=AttemptOutcome.STORED,
        ),
    )


def get_retry_decision_state(repository, claim):
    with repository._connect() as connection:
        return connection.execute(
            """
            SELECT
                outcome,
                error_code,
                error_category,
                failure_number,
                retry_reason,
                retryable,
                retry_delay_seconds,
                next_retry_at
            FROM ingestion.attempts
            WHERE attempt_id = %s
            """,
            (claim.attempt_id,),
        ).fetchone()


def test_persist_scheduled_retry(
    repository,
    registered_file,
):
    claim = claim_registered_file(
        repository,
        registered_file,
    )

    next_retry_at = datetime.now(UTC) + timedelta(seconds=60)

    completion = AttemptCompletion(
        outcome=AttemptOutcome.DOWNLOAD_FAILED,
        retryable=True,
        next_retry_at=next_retry_at,
        http_status=404,
        error_code="SOURCE_NOT_FOUND",
        error_message="Source archive is unavailable",
        error_category="source_availability",
        failure_number=claim.failure_number,
        retry_reason="retry_scheduled",
        retry_delay_seconds=60.0,
    )

    repository.finish_attempt(claim, completion)

    state = get_retry_decision_state(repository, claim)

    assert state == (
        "download_failed",
        "SOURCE_NOT_FOUND",
        "source_availability",
        1,
        "retry_scheduled",
        True,
        60.0,
        next_retry_at,
    )

    with repository._connect() as connection:
        file_state = connection.execute(
            """
            SELECT status, next_retry_at
            FROM ingestion.files
            WHERE file_id = %s
                AND target_id = %s
            """,
            (claim.file_id, claim.target_id),
        ).fetchone()

    assert file_state == (
        "retry_pending",
        next_retry_at,
    )


@pytest.mark.parametrize(
    "reason",
    [
        "non_retryable_error",
        "retry_budget_exhausted",
    ],
)
def test_persist_rejected_retry(
    repository,
    registered_file,
    reason,
):
    claim = claim_registered_file(
        repository,
        registered_file,
    )

    completion = AttemptCompletion(
        outcome=AttemptOutcome.STORAGE_FAILED,
        retryable=False,
        error_code="STORAGE_UNAVAILABLE",
        error_message="Object storage service unavailable",
        error_category="storage_availability",
        failure_number=claim.failure_number,
        retry_reason=reason,
    )

    repository.finish_attempt(claim, completion)

    state = get_retry_decision_state(repository, claim)

    assert state == (
        "storage_failed",
        "STORAGE_UNAVAILABLE",
        "storage_availability",
        1,
        reason,
        False,
        None,
        None,
    )

    assert (
        repository.get_file_status(
            file_id=claim.file_id,
            target_id=claim.target_id,
        )
        == PersistentFileStatus.FAILED
    )


def test_reject_inconsistent_failure_number(
    repository,
    registered_file,
):
    claim = claim_registered_file(
        repository,
        registered_file,
    )

    completion = AttemptCompletion(
        outcome=AttemptOutcome.DOWNLOAD_FAILED,
        retryable=True,
        next_retry_at=datetime.now(UTC) + timedelta(seconds=60),
        error_code="SOURCE_NOT_FOUND",
        error_message="Source archive is unavailable",
        error_category="source_availability",
        failure_number=claim.failure_number + 1,
        retry_reason="retry_scheduled",
        retry_delay_seconds=60.0,
    )

    with pytest.raises(InvalidAttemptError):
        repository.finish_attempt(claim, completion)

    state = get_retry_decision_state(repository, claim)

    assert state[0] == "running"
    assert state[2] is None
    assert state[3] is None
    assert state[4] is None

    assert (
        repository.get_file_status(
            file_id=claim.file_id,
            target_id=claim.target_id,
        )
        == PersistentFileStatus.IN_PROGRESS
    )


def test_success_has_no_retry_decision(
    repository,
    registered_file,
):
    claim = claim_registered_file(
        repository,
        registered_file,
    )

    repository.finish_attempt(
        claim,
        AttemptCompletion(
            outcome=AttemptOutcome.STORED,
        ),
    )

    state = get_retry_decision_state(repository, claim)

    assert state == (
        "stored",
        None,
        None,
        None,
        None,
        False,
        None,
        None,
    )


def test_database_rejects_partial_retry_metadata(
    repository,
    registered_file,
):
    claim = claim_registered_file(
        repository,
        registered_file,
    )

    with pytest.raises(CheckViolation):
        with repository._connect() as connection:
            connection.execute(
                """
                UPDATE ingestion.attempts
                SET failure_number = 1
                WHERE attempt_id = %s
                """,
                (claim.attempt_id,),
            )

    state = get_retry_decision_state(repository, claim)

    assert state[0] == "running"
    assert state[3] is None


def get_cache_retry_state(repository, claim):
    with repository._connect() as connection:
        return connection.execute(
            """
            SELECT
                retry_backoff_seconds,
                retry_cache_delay_seconds,
                cache_expires_at,
                cache_age_seconds,
                cache_freshness_lifetime_seconds,
                cache_freshness_source,
                retry_delay_seconds,
                next_retry_at,
                retry_reason,
                retryable,
                outcome
            FROM ingestion.attempts
            WHERE attempt_id = %s
            """,
            (claim.attempt_id,),
        ).fetchone()


def build_cache_retry_completion(claim, **overrides):
    now = datetime.now(UTC)

    values = {
        "outcome": AttemptOutcome.DOWNLOAD_FAILED,
        "retryable": True,
        "http_status": 404,
        "error_code": "SOURCE_NOT_FOUND",
        "error_message": "Source archive is unavailable",
        "error_category": "source_availability",
        "failure_number": claim.failure_number,
        "retry_reason": "retry_scheduled",
        "retry_delay_seconds": 3030.0,
        "next_retry_at": now + timedelta(seconds=3030),
        "retry_backoff_seconds": 60.0,
        "retry_cache_delay_seconds": 3030.0,
        "cache_expires_at": now + timedelta(seconds=3000),
        "cache_age_seconds": 600.0,
        "cache_freshness_lifetime_seconds": 3600.0,
        "cache_freshness_source": "max-age",
    }

    values.update(overrides)

    return AttemptCompletion(**values)


def get_cache_retry_file_state(repository, claim):
    with repository._connect() as connection:
        return connection.execute(
            """
            SELECT status, next_retry_at
            FROM ingestion.files
            WHERE file_id = %s
                AND target_id = %s
            """,
            (claim.file_id, claim.target_id),
        ).fetchone()


def test_persist_cache_aware_retry(
    repository,
    registered_file,
):
    claim = claim_registered_file(
        repository,
        registered_file,
    )

    completion = build_cache_retry_completion(claim)

    repository.finish_attempt(claim, completion)

    assert get_cache_retry_state(repository, claim) == (
        60.0,
        3030.0,
        completion.cache_expires_at,
        600.0,
        3600.0,
        "max-age",
        3030.0,
        completion.next_retry_at,
        "retry_scheduled",
        True,
        "download_failed",
    )

    assert get_cache_retry_file_state(
        repository,
        claim,
    ) == (
        "retry_pending",
        completion.next_retry_at,
    )


@pytest.mark.parametrize(
    ("backoff", "cache_delay", "expected_delay"),
    [
        (60.0, 3030.0, 3030.0),
        (240.0, 130.0, 240.0),
        (60.0, 60.0, 60.0),
    ],
)
def test_persist_retry_delay_components(
    repository,
    registered_file,
    backoff,
    cache_delay,
    expected_delay,
):
    claim = claim_registered_file(
        repository,
        registered_file,
    )

    now = datetime.now(UTC)

    completion = build_cache_retry_completion(
        claim,
        retry_backoff_seconds=backoff,
        retry_cache_delay_seconds=cache_delay,
        retry_delay_seconds=expected_delay,
        next_retry_at=now + timedelta(seconds=expected_delay),
        cache_expires_at=now + timedelta(seconds=cache_delay - 30),
        cache_age_seconds=3600.0 - (cache_delay - 30),
    )

    repository.finish_attempt(claim, completion)

    state = get_cache_retry_state(repository, claim)

    assert state[0] == backoff
    assert state[1] == cache_delay
    assert state[6] == expected_delay
    assert state[7] == completion.next_retry_at

    assert get_cache_retry_file_state(
        repository,
        claim,
    ) == (
        "retry_pending",
        completion.next_retry_at,
    )


@pytest.mark.parametrize(
    ("outcome", "error_code", "error_category", "http_status"),
    [
        (
            AttemptOutcome.DOWNLOAD_FAILED,
            "SOURCE_UNAVAILABLE",
            "source_availability",
            503,
        ),
        (
            AttemptOutcome.STORAGE_FAILED,
            "STORAGE_UNAVAILABLE",
            "storage_availability",
            503,
        ),
    ],
)
def test_persist_classical_backoff(
    repository,
    registered_file,
    outcome,
    error_code,
    error_category,
    http_status,
):
    claim = claim_registered_file(
        repository,
        registered_file,
    )

    completion = AttemptCompletion(
        outcome=outcome,
        retryable=True,
        http_status=http_status,
        error_code=error_code,
        error_message="Temporary service failure",
        error_category=error_category,
        failure_number=claim.failure_number,
        retry_reason="retry_scheduled",
        retry_delay_seconds=60.0,
        retry_backoff_seconds=60.0,
        next_retry_at=datetime.now(UTC) + timedelta(seconds=60),
    )

    repository.finish_attempt(claim, completion)

    assert get_cache_retry_state(repository, claim) == (
        60.0,
        None,
        None,
        None,
        None,
        None,
        60.0,
        completion.next_retry_at,
        "retry_scheduled",
        True,
        outcome.value,
    )


@pytest.mark.parametrize(
    "cache_age",
    [600.0, 3600.0, 4000.0],
)
def test_persist_observation_without_cache_delay(
    repository,
    registered_file,
    cache_age,
):
    claim = claim_registered_file(
        repository,
        registered_file,
    )

    now = datetime.now(UTC)

    completion = build_cache_retry_completion(
        claim,
        retry_cache_delay_seconds=None,
        retry_delay_seconds=60.0,
        next_retry_at=now + timedelta(seconds=60),
        cache_age_seconds=cache_age,
        cache_expires_at=now
        + timedelta(
            seconds=max(0.0, 3600.0 - cache_age),
        ),
    )

    repository.finish_attempt(claim, completion)

    assert get_cache_retry_state(repository, claim) == (
        60.0,
        None,
        completion.cache_expires_at,
        cache_age,
        3600.0,
        "max-age",
        60.0,
        completion.next_retry_at,
        "retry_scheduled",
        True,
        "download_failed",
    )


@pytest.mark.parametrize(
    "reason",
    [
        "non_retryable_error",
        "retry_budget_exhausted",
    ],
)
def test_persist_rejected_retry_with_cache_observation(
    repository,
    registered_file,
    reason,
):
    claim = claim_registered_file(
        repository,
        registered_file,
    )

    completion = build_cache_retry_completion(
        claim,
        retryable=False,
        retry_reason=reason,
        retry_delay_seconds=None,
        next_retry_at=None,
        retry_backoff_seconds=None,
        retry_cache_delay_seconds=None,
    )

    repository.finish_attempt(claim, completion)

    assert get_cache_retry_state(repository, claim) == (
        None,
        None,
        completion.cache_expires_at,
        600.0,
        3600.0,
        "max-age",
        None,
        None,
        reason,
        False,
        "download_failed",
    )

    assert get_cache_retry_file_state(
        repository,
        claim,
    ) == (
        "failed",
        None,
    )


@pytest.mark.parametrize(
    "outcome",
    [
        AttemptOutcome.STORED,
        AttemptOutcome.SKIPPED,
    ],
)
def test_success_has_no_cache_retry_metadata(
    repository,
    registered_file,
    outcome,
):
    claim = claim_registered_file(
        repository,
        registered_file,
    )

    repository.finish_attempt(
        claim,
        AttemptCompletion(outcome=outcome),
    )

    state = get_cache_retry_state(repository, claim)

    assert state[:8] == (None,) * 8
    assert state[8] is None
    assert state[9] is False
    assert state[10] == outcome.value


def test_legacy_retry_has_no_cache_metadata(
    repository,
    registered_file,
):
    claim = claim_registered_file(
        repository,
        registered_file,
    )

    completion = AttemptCompletion(
        outcome=AttemptOutcome.DOWNLOAD_FAILED,
        retryable=True,
        http_status=404,
        error_code="SOURCE_NOT_FOUND",
        error_message="Source archive is unavailable",
        error_category="source_availability",
        failure_number=claim.failure_number,
        retry_reason="retry_scheduled",
        retry_delay_seconds=60.0,
        next_retry_at=datetime.now(UTC) + timedelta(seconds=60),
    )

    repository.finish_attempt(claim, completion)

    state = get_cache_retry_state(repository, claim)

    assert state[:6] == (None,) * 6
    assert state[6] == 60.0
    assert state[7] == completion.next_retry_at


@pytest.mark.parametrize(
    "invalid_update",
    [
        "cache_expires_at = NULL",
        "cache_age_seconds = NULL",
        "cache_freshness_lifetime_seconds = NULL",
        "cache_freshness_source = NULL",
        "cache_age_seconds = -1",
        "cache_age_seconds = 'NaN'::DOUBLE PRECISION",
        "cache_age_seconds = 'Infinity'::DOUBLE PRECISION",
        "cache_freshness_lifetime_seconds = -1",
        "cache_freshness_lifetime_seconds = 'NaN'::DOUBLE PRECISION",
        "cache_freshness_lifetime_seconds = 'Infinity'::DOUBLE PRECISION",
        "cache_freshness_source = 'unknown'",
        "cache_expires_at = 'infinity'::TIMESTAMPTZ",
        "http_status = 503",
        "http_status = NULL",
    ],
)
def test_database_rejects_invalid_cache_observation(
    repository,
    registered_file,
    invalid_update,
):
    claim = claim_registered_file(
        repository,
        registered_file,
    )

    completion = build_cache_retry_completion(
        claim,
        retry_cache_delay_seconds=None,
        retry_delay_seconds=60.0,
        next_retry_at=datetime.now(UTC) + timedelta(seconds=60),
    )

    repository.finish_attempt(claim, completion)

    initial_state = get_cache_retry_state(repository, claim)

    with pytest.raises(CheckViolation) as exc_info:
        with repository._connect() as connection:
            connection.execute(
                f"""
                UPDATE ingestion.attempts
                SET {invalid_update}
                WHERE attempt_id = %s
                """,
                (claim.attempt_id,),
            )

    assert exc_info.value.diag.constraint_name == ("ck_ingestion_attempts_cache_observation")

    assert (
        get_cache_retry_state(
            repository,
            claim,
        )
        == initial_state
    )


@pytest.mark.parametrize(
    "invalid_update",
    [
        "retry_backoff_seconds = 0",
        "retry_backoff_seconds = -1",
        "retry_backoff_seconds = 'NaN'::DOUBLE PRECISION",
        "retry_backoff_seconds = 'Infinity'::DOUBLE PRECISION",
        "retry_backoff_seconds = 120",
        "retry_delay_seconds = 120",
    ],
)
def test_database_rejects_invalid_retry_backoff(
    repository,
    registered_file,
    invalid_update,
):
    claim = claim_registered_file(
        repository,
        registered_file,
    )

    completion = AttemptCompletion(
        outcome=AttemptOutcome.DOWNLOAD_FAILED,
        retryable=True,
        http_status=503,
        error_code="SOURCE_UNAVAILABLE",
        error_message="Source temporarily unavailable",
        error_category="source_availability",
        failure_number=claim.failure_number,
        retry_reason="retry_scheduled",
        retry_delay_seconds=60.0,
        retry_backoff_seconds=60.0,
        next_retry_at=datetime.now(UTC) + timedelta(seconds=60),
    )

    repository.finish_attempt(claim, completion)

    initial_state = get_cache_retry_state(repository, claim)

    with pytest.raises(CheckViolation) as exc_info:
        with repository._connect() as connection:
            connection.execute(
                f"""
                UPDATE ingestion.attempts
                SET {invalid_update}
                WHERE attempt_id = %s
                """,
                (claim.attempt_id,),
            )

    assert exc_info.value.diag.constraint_name == ("ck_ingestion_attempts_retry_backoff")

    assert (
        get_cache_retry_state(
            repository,
            claim,
        )
        == initial_state
    )


@pytest.mark.parametrize(
    "invalid_update",
    [
        """
        retry_cache_delay_seconds = 0,
        retry_delay_seconds = 60
        """,
        """
        retry_cache_delay_seconds = -1,
        retry_delay_seconds = 60
        """,
        "retry_backoff_seconds = NULL",
        "error_code = 'SOURCE_UNAVAILABLE'",
        "cache_age_seconds = 3600",
        "cache_age_seconds = 4000",
        """
        cache_expires_at = NULL,
        cache_age_seconds = NULL,
        cache_freshness_lifetime_seconds = NULL,
        cache_freshness_source = NULL
        """,
    ],
)
def test_database_rejects_invalid_cache_retry_delay(
    repository,
    registered_file,
    invalid_update,
):
    claim = claim_registered_file(
        repository,
        registered_file,
    )

    completion = build_cache_retry_completion(claim)

    repository.finish_attempt(claim, completion)

    initial_state = get_cache_retry_state(repository, claim)

    with pytest.raises(CheckViolation) as exc_info:
        with repository._connect() as connection:
            connection.execute(
                f"""
                UPDATE ingestion.attempts
                SET {invalid_update}
                WHERE attempt_id = %s
                """,
                (claim.attempt_id,),
            )

    assert exc_info.value.diag.constraint_name == ("ck_ingestion_attempts_cache_retry_delay")

    assert (
        get_cache_retry_state(
            repository,
            claim,
        )
        == initial_state
    )


def test_cache_retry_persistence_rolls_back(
    repository,
    registered_file,
):
    claim = claim_registered_file(
        repository,
        registered_file,
    )

    completion = build_cache_retry_completion(claim)

    invalid_completion = completion.model_copy(
        update={
            "cache_age_seconds": -1.0,
        },
    )

    initial_attempt_state = get_cache_retry_state(
        repository,
        claim,
    )

    initial_file_state = get_cache_retry_file_state(
        repository,
        claim,
    )

    with pytest.raises(CheckViolation):
        repository.finish_attempt(
            claim,
            invalid_completion,
        )

    assert (
        get_cache_retry_state(
            repository,
            claim,
        )
        == initial_attempt_state
    )

    assert (
        get_cache_retry_file_state(
            repository,
            claim,
        )
        == initial_file_state
    )

    assert initial_attempt_state[10] == "running"
    assert initial_file_state[0] == "in_progress"

    # The valid completion must still succeed after rollback.
    repository.finish_attempt(claim, completion)

    assert get_cache_retry_file_state(
        repository,
        claim,
    ) == (
        "retry_pending",
        completion.next_retry_at,
    )
