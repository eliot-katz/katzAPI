import os
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from threading import Barrier
from unittest.mock import patch

import pytest
from psycopg.rows import dict_row

from services.ingestion.exceptions import StorageError
from services.ingestion.reliability.retry_policy import RetryPolicy
from shared.contracts.ingestion import DataSource
from shared.contracts.persistence import (
    AttemptCompletion,
    AttemptOutcome,
    RunStatus,
)

pytestmark = pytest.mark.skipif(
    os.getenv("RUN_RETRY_INTEGRATION") != "1",
    reason="Retry integration tests are opt-in",
)


def get_file_state(repository, target, source_file):
    with repository._connect() as connection:
        return connection.execute(
            """
            SELECT
                status,
                attempt_count,
                next_retry_at,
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


def get_attempts(repository, target, source_file):
    with repository._connect() as connection:
        with connection.cursor(row_factory=dict_row) as cursor:
            cursor.execute(
                """
                SELECT
                    attempt_id,
                    attempt_number,
                    outcome,
                    http_status,
                    error_code,
                    error_category,
                    failure_number,
                    retry_reason,
                    retryable,
                    retry_delay_seconds,
                    next_retry_at,
                    started_at,
                    finished_at
                FROM ingestion.attempts
                WHERE target_id = %s
                  AND file_id = %s
                ORDER BY attempt_number
                """,
                (
                    target.target_id,
                    source_file.file_id,
                ),
            )

            return cursor.fetchall()


def get_runs(repository, target):
    with repository._connect() as connection:
        with connection.cursor(row_factory=dict_row) as cursor:
            cursor.execute(
                """
                SELECT
                    run_id,
                    status,
                    discovered_count,
                    stored_count,
                    skipped_count,
                    failed_count
                FROM ingestion.runs
                WHERE target_id = %s
                ORDER BY started_at, run_id
                """,
                (target.target_id,),
            )

            return cursor.fetchall()


def make_retry_eligible(repository, target, source_file):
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
            (
                source_file.file_id,
                target.target_id,
            ),
        )

        assert cursor.rowcount == 1


def test_initial_retry_scheduling(
    orchestrator,
    repository,
    storage,
    target,
    archive,
    gdelt_server,
):
    source_file = archive.source_file

    gdelt_server.download_status_code = 404

    before = datetime.now(UTC)

    assert orchestrator.run() == 1

    after = datetime.now(UTC)

    assert gdelt_server.download_requests == 1
    assert not storage.exists(source_file)

    attempts = get_attempts(
        repository,
        target,
        source_file,
    )

    assert len(attempts) == 1

    attempt = attempts[0]

    assert attempt["attempt_number"] == 1
    assert attempt["outcome"] == "download_failed"
    assert attempt["http_status"] == 404
    assert attempt["error_code"] == "SOURCE_NOT_FOUND"
    assert attempt["error_category"] == "source_availability"
    assert attempt["failure_number"] == 1
    assert attempt["retry_reason"] == "retry_scheduled"
    assert attempt["retryable"] is True
    assert attempt["retry_delay_seconds"] == 60.0

    assert (
        before + timedelta(seconds=60) <= attempt["next_retry_at"] <= after + timedelta(seconds=60)
    )

    assert attempt["finished_at"] is not None

    state = get_file_state(
        repository,
        target,
        source_file,
    )

    assert state == (
        "retry_pending",
        1,
        attempt["next_retry_at"],
        None,
        None,
    )

    runs = get_runs(repository, target)

    assert len(runs) == 1
    assert runs[0]["status"] == "failed"
    assert runs[0]["failed_count"] == 1
    assert runs[0]["stored_count"] == 0


def test_retry_before_deadline_is_deferred(
    orchestrator,
    repository,
    storage,
    target,
    archive,
    gdelt_server,
):
    source_file = archive.source_file

    gdelt_server.download_status_code = 404

    assert orchestrator.run() == 1

    initial_state = get_file_state(
        repository,
        target,
        source_file,
    )

    initial_attempts = get_attempts(
        repository,
        target,
        source_file,
    )

    assert initial_state[0] == "retry_pending"
    assert initial_state[2] > datetime.now(UTC)

    # The source becomes available before the retry deadline.
    gdelt_server.download_status_code = 200

    assert orchestrator.run() == 1

    assert gdelt_server.download_requests == 1
    assert not storage.exists(source_file)

    assert (
        get_file_state(
            repository,
            target,
            source_file,
        )
        == initial_state
    )

    assert (
        get_attempts(
            repository,
            target,
            source_file,
        )
        == initial_attempts
    )

    runs = get_runs(repository, target)

    assert len(runs) == 2

    assert runs[1]["stored_count"] == 0
    assert runs[1]["skipped_count"] == 0
    assert runs[1]["failed_count"] == 0


def test_retry_after_deadline(
    orchestrator,
    repository,
    target,
    archive,
    gdelt_server,
):
    source_file = archive.source_file

    gdelt_server.download_status_code = 404

    assert orchestrator.run() == 1

    first_attempt = get_attempts(
        repository,
        target,
        source_file,
    )[0]

    make_retry_eligible(
        repository,
        target,
        source_file,
    )

    gdelt_server.download_status_code = 503

    assert orchestrator.run() == 1

    attempts = get_attempts(
        repository,
        target,
        source_file,
    )

    assert len(attempts) == 2
    assert attempts[0] == first_attempt

    second_attempt = attempts[1]

    assert second_attempt["attempt_number"] == 2
    assert second_attempt["failure_number"] == 2
    assert second_attempt["outcome"] == "download_failed"
    assert second_attempt["http_status"] == 503
    assert second_attempt["error_code"] == "SOURCE_UNAVAILABLE"
    assert second_attempt["retry_reason"] == "retry_scheduled"
    assert second_attempt["retry_delay_seconds"] == 120.0

    assert gdelt_server.download_status_history == [
        404,
        503,
    ]

    state = get_file_state(
        repository,
        target,
        source_file,
    )

    assert state[0] == "retry_pending"
    assert state[1] == 2
    assert state[2] == second_attempt["next_retry_at"]


def test_exponential_backoff_is_persisted(
    orchestrator,
    repository,
    storage,
    target,
    archive,
    gdelt_server,
):
    source_file = archive.source_file

    expected_delays = [
        60.0,
        120.0,
        240.0,
        480.0,
        960.0,
        1920.0,
        3600.0,
        3600.0,
        3600.0,
    ]

    gdelt_server.download_status_code = 503

    for failure_number, expected_delay in enumerate(
        expected_delays,
        start=1,
    ):
        if failure_number > 1:
            make_retry_eligible(
                repository,
                target,
                source_file,
            )

        before = datetime.now(UTC)

        assert orchestrator.run() == 1

        after = datetime.now(UTC)

        attempts = get_attempts(
            repository,
            target,
            source_file,
        )

        assert len(attempts) == failure_number

        attempt = attempts[-1]

        assert attempt["attempt_number"] == failure_number
        assert attempt["failure_number"] == failure_number
        assert attempt["retry_delay_seconds"] == expected_delay
        assert attempt["retry_reason"] == "retry_scheduled"
        assert attempt["retryable"] is True

        assert (
            before + timedelta(seconds=expected_delay)
            <= attempt["next_retry_at"]
            <= after + timedelta(seconds=expected_delay)
        )

        state = get_file_state(
            repository,
            target,
            source_file,
        )

        assert state[0] == "retry_pending"
        assert state[1] == failure_number
        assert state[2] == attempt["next_retry_at"]

    assert gdelt_server.download_requests == 9
    assert not storage.exists(source_file)

    attempts = get_attempts(
        repository,
        target,
        source_file,
    )

    assert [attempt["retry_delay_seconds"] for attempt in attempts] == expected_delays


def test_successful_retry_stores_archive(
    orchestrator,
    repository,
    storage,
    target,
    archive,
    gdelt_server,
):
    source_file = archive.source_file

    for http_status in (404, 503):
        gdelt_server.download_status_code = http_status

        assert orchestrator.run() == 1

        make_retry_eligible(
            repository,
            target,
            source_file,
        )

    gdelt_server.download_status_code = 200

    assert orchestrator.run() == 1

    assert storage.exists(source_file)

    assert gdelt_server.download_status_history == [
        404,
        503,
        200,
    ]

    attempts = get_attempts(
        repository,
        target,
        source_file,
    )

    assert len(attempts) == 3

    assert [attempt["outcome"] for attempt in attempts] == [
        "download_failed",
        "download_failed",
        "stored",
    ]

    successful_attempt = attempts[-1]

    assert successful_attempt["attempt_number"] == 3
    assert successful_attempt["failure_number"] is None
    assert successful_attempt["retry_reason"] is None
    assert successful_attempt["retry_delay_seconds"] is None
    assert successful_attempt["next_retry_at"] is None
    assert successful_attempt["error_code"] is None
    assert successful_attempt["error_category"] is None
    assert successful_attempt["retryable"] is False

    state = get_file_state(
        repository,
        target,
        source_file,
    )

    assert state[0] == "stored"
    assert state[1] == 3
    assert state[2] is None
    assert state[3] is not None
    assert state[4] is None

    runs = get_runs(repository, target)

    assert len(runs) == 3
    assert runs[-1]["status"] == "partial"
    assert runs[-1]["stored_count"] == 1
    assert runs[-1]["failed_count"] == 0

    # Further executions must not download the archive again.
    assert orchestrator.run() == 1

    assert gdelt_server.download_requests == 3

    assert (
        get_attempts(
            repository,
            target,
            source_file,
        )
        == attempts
    )


@pytest.mark.parametrize(
    ("http_status", "expected_error_code"),
    [
        (403, "SOURCE_ACCESS_DENIED"),
        (400, "SOURCE_INVALID_REQUEST"),
    ],
)
def test_permanent_failure_is_not_retried(
    orchestrator,
    repository,
    storage,
    target,
    archive,
    gdelt_server,
    http_status,
    expected_error_code,
):
    source_file = archive.source_file

    gdelt_server.download_status_code = http_status

    assert orchestrator.run() == 1

    attempts = get_attempts(
        repository,
        target,
        source_file,
    )

    assert len(attempts) == 1

    attempt = attempts[0]

    assert attempt["outcome"] == "download_failed"
    assert attempt["http_status"] == http_status
    assert attempt["error_code"] == expected_error_code
    assert attempt["failure_number"] == 1
    assert attempt["retryable"] is False
    assert attempt["retry_reason"] == "non_retryable_error"
    assert attempt["retry_delay_seconds"] is None
    assert attempt["next_retry_at"] is None

    state = get_file_state(
        repository,
        target,
        source_file,
    )

    assert state == (
        "failed",
        1,
        None,
        None,
        None,
    )

    # Even if the source becomes available,
    # terminal failures must not be retried automatically.
    gdelt_server.download_status_code = 200

    for _ in range(3):
        assert orchestrator.run() == 1

    assert gdelt_server.download_requests == 1
    assert not storage.exists(source_file)

    assert (
        get_attempts(
            repository,
            target,
            source_file,
        )
        == attempts
    )

    assert (
        repository.list_pending_files(
            source=DataSource.GDELT,
            target_id=target.target_id,
        )
        == []
    )


def test_retry_from_backlog_without_manifest(
    orchestrator,
    repository,
    storage,
    target,
    archive,
    gdelt_server,
):
    source_file = archive.source_file

    gdelt_server.download_status_code = 404

    assert orchestrator.run() == 1

    # The manifest is unavailable, but the archive
    # itself becomes accessible.
    gdelt_server.manifest_available = False
    gdelt_server.download_status_code = 200

    assert (
        repository.list_pending_files(
            source=DataSource.GDELT,
            target_id=target.target_id,
        )
        == []
    )

    # The retry is not yet eligible.
    assert orchestrator.run() == 1

    assert gdelt_server.download_requests == 1

    make_retry_eligible(
        repository,
        target,
        source_file,
    )

    pending_files = repository.list_pending_files(
        source=DataSource.GDELT,
        target_id=target.target_id,
    )

    assert pending_files == [source_file]

    assert orchestrator.run() == 1

    assert storage.exists(source_file)

    assert gdelt_server.download_requests == 2
    assert gdelt_server.download_status_history == [
        404,
        200,
    ]

    attempts = get_attempts(
        repository,
        target,
        source_file,
    )

    assert len(attempts) == 2

    assert attempts[0]["outcome"] == "download_failed"
    assert attempts[1]["outcome"] == "stored"

    state = get_file_state(
        repository,
        target,
        source_file,
    )

    assert state[0] == "stored"
    assert state[1] == 2
    assert state[2] is None

    assert (
        repository.list_pending_files(
            source=DataSource.GDELT,
            target_id=target.target_id,
        )
        == []
    )

    runs = get_runs(repository, target)

    assert len(runs) == 3
    assert runs[-1]["status"] == "partial"
    assert runs[-1]["stored_count"] == 1


def test_retry_budget_exhaustion(
    orchestrator,
    repository,
    storage,
    target,
    archive,
    gdelt_server,
    settings,
):
    source_file = archive.source_file

    retry_settings = settings.model_copy(
        update={"retry_max_failures": 3},
    )

    orchestrator.retry_policy = RetryPolicy(retry_settings)

    gdelt_server.download_status_code = 503

    for failure_number in range(1, 4):
        if failure_number > 1:
            make_retry_eligible(
                repository,
                target,
                source_file,
            )

        assert orchestrator.run() == 1

        attempts = get_attempts(
            repository,
            target,
            source_file,
        )

        assert len(attempts) == failure_number

        attempt = attempts[-1]

        assert attempt["failure_number"] == failure_number
        assert attempt["outcome"] == "download_failed"
        assert attempt["error_code"] == "SOURCE_UNAVAILABLE"

        if failure_number < 3:
            assert attempt["retryable"] is True
            assert attempt["retry_reason"] == "retry_scheduled"
            assert attempt["retry_delay_seconds"] == (60.0 * 2 ** (failure_number - 1))

    final_attempt = attempts[-1]

    assert final_attempt["retryable"] is False
    assert final_attempt["retry_reason"] == "retry_budget_exhausted"
    assert final_attempt["retry_delay_seconds"] is None
    assert final_attempt["next_retry_at"] is None

    assert get_file_state(
        repository,
        target,
        source_file,
    ) == (
        "failed",
        3,
        None,
        None,
        None,
    )

    assert gdelt_server.download_requests == 3
    assert not storage.exists(source_file)

    # The source becomes available again.
    gdelt_server.download_status_code = 200

    for _ in range(3):
        assert orchestrator.run() == 1

    assert gdelt_server.download_requests == 3

    assert (
        get_attempts(
            repository,
            target,
            source_file,
        )
        == attempts
    )

    assert (
        repository.list_pending_files(
            source=DataSource.GDELT,
            target_id=target.target_id,
        )
        == []
    )

    assert not storage.exists(source_file)


def test_retry_after_temporary_storage_failure(
    orchestrator,
    repository,
    storage,
    target,
    archive,
    gdelt_server,
):
    source_file = archive.source_file

    gdelt_server.download_status_code = 200

    with patch.object(
        storage,
        "store",
        side_effect=StorageError(
            "Simulated temporary storage failure",
            http_status=503,
            provider_code="ServiceUnavailable",
        ),
    ) as mocked_store:
        assert orchestrator.run() == 1

        mocked_store.assert_called_once()

    assert gdelt_server.download_requests == 1
    assert not storage.exists(source_file)

    attempts = get_attempts(
        repository,
        target,
        source_file,
    )

    assert len(attempts) == 1

    first_attempt = attempts[0]

    assert first_attempt["outcome"] == "storage_failed"
    assert first_attempt["error_code"] == "STORAGE_UNAVAILABLE"
    assert first_attempt["error_category"] == "storage_availability"
    assert first_attempt["http_status"] == 503
    assert first_attempt["failure_number"] == 1
    assert first_attempt["retryable"] is True
    assert first_attempt["retry_reason"] == "retry_scheduled"
    assert first_attempt["retry_delay_seconds"] == 60.0

    state = get_file_state(
        repository,
        target,
        source_file,
    )

    assert state[0] == "retry_pending"
    assert state[1] == 1
    assert state[2] == first_attempt["next_retry_at"]

    make_retry_eligible(
        repository,
        target,
        source_file,
    )

    # The real storage backend is restored.
    assert orchestrator.run() == 1

    assert storage.exists(source_file)
    assert gdelt_server.download_requests == 2

    attempts = get_attempts(
        repository,
        target,
        source_file,
    )

    assert len(attempts) == 2
    assert attempts[0] == first_attempt
    assert attempts[1]["outcome"] == "stored"
    assert attempts[1]["failure_number"] is None
    assert attempts[1]["retry_reason"] is None

    state = get_file_state(
        repository,
        target,
        source_file,
    )

    assert state[0] == "stored"
    assert state[1] == 2
    assert state[2] is None
    assert state[3] is not None
    assert state[4] is None


class SimulatedRetryCrash(RuntimeError):
    pass


def expire_interrupted_run(repository, target):
    with repository._connect() as connection:
        cursor = connection.execute(
            """
            UPDATE ingestion.runs
            SET
                last_heartbeat_at =
                    clock_timestamp() - INTERVAL '2 minutes',
                lease_expires_at =
                    clock_timestamp() - INTERVAL '1 minute'
            WHERE target_id = %s
              AND status = 'running'
            """,
            (target.target_id,),
        )

        assert cursor.rowcount == 1


def test_abandoned_attempt_does_not_consume_retry_budget(
    orchestrator,
    repository,
    storage,
    target,
    archive,
    gdelt_server,
    settings,
):
    source_file = archive.source_file

    retry_settings = settings.model_copy(
        update={"retry_max_failures": 3},
    )

    orchestrator.retry_policy = RetryPolicy(retry_settings)

    # Attempt 1: technical download failure.
    gdelt_server.download_status_code = 404

    assert orchestrator.run() == 1

    make_retry_eligible(
        repository,
        target,
        source_file,
    )

    # Attempt 2: unexpected worker interruption.
    with patch.object(
        orchestrator.collector,
        "download",
        side_effect=SimulatedRetryCrash(
            "Worker interrupted during retry",
        ),
    ):
        with pytest.raises(SimulatedRetryCrash):
            orchestrator.run()

    attempts = get_attempts(
        repository,
        target,
        source_file,
    )

    assert len(attempts) == 2
    assert attempts[0]["outcome"] == "download_failed"
    assert attempts[1]["outcome"] == "running"

    expire_interrupted_run(repository, target)

    # Attempt 3: recovery followed by another technical failure.
    gdelt_server.download_status_code = 503

    assert orchestrator.run() == 1

    attempts = get_attempts(
        repository,
        target,
        source_file,
    )

    assert len(attempts) == 3

    assert [attempt["outcome"] for attempt in attempts] == [
        "download_failed",
        "abandoned",
        "download_failed",
    ]

    abandoned_attempt = attempts[1]

    assert abandoned_attempt["failure_number"] is None
    assert abandoned_attempt["retry_reason"] is None
    assert abandoned_attempt["retry_delay_seconds"] is None

    third_attempt = attempts[2]

    assert third_attempt["attempt_number"] == 3
    assert third_attempt["failure_number"] == 2
    assert third_attempt["retryable"] is True
    assert third_attempt["retry_reason"] == "retry_scheduled"
    assert third_attempt["retry_delay_seconds"] == 120.0

    state = get_file_state(
        repository,
        target,
        source_file,
    )

    assert state[0] == "retry_pending"
    assert state[1] == 3

    # Attempt 4: successful retry.
    make_retry_eligible(
        repository,
        target,
        source_file,
    )

    gdelt_server.download_status_code = 200

    assert orchestrator.run() == 1

    assert storage.exists(source_file)

    attempts = get_attempts(
        repository,
        target,
        source_file,
    )

    assert len(attempts) == 4
    assert attempts[-1]["outcome"] == "stored"

    assert [attempt["failure_number"] for attempt in attempts] == [
        1,
        None,
        2,
        None,
    ]

    assert gdelt_server.download_status_history == [
        404,
        503,
        200,
    ]

    runs = get_runs(repository, target)

    assert len(runs) == 4

    assert [run["status"] for run in runs] == [
        "failed",
        "abandoned",
        "failed",
        "partial",
    ]


def test_concurrent_retry_claims(
    orchestrator,
    repository,
    target,
    archive,
    gdelt_server,
):
    source_file = archive.source_file

    gdelt_server.download_status_code = 404

    assert orchestrator.run() == 1

    make_retry_eligible(
        repository,
        target,
        source_file,
    )

    run_ids = [
        repository.create_run(
            source=DataSource.GDELT,
            target_id=target.target_id,
        )
        for _ in range(2)
    ]

    barrier = Barrier(2)

    def claim(run_id):
        barrier.wait(timeout=10)

        return repository.claim_file(
            file_id=source_file.file_id,
            target_id=target.target_id,
            run_id=run_id,
        )

    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [executor.submit(claim, run_id) for run_id in run_ids]

        claims = [future.result(timeout=15) for future in futures]

    successful_claims = [claim for claim in claims if claim is not None]

    assert len(successful_claims) == 1
    assert claims.count(None) == 1

    winning_claim = successful_claims[0]

    assert winning_claim.attempt_number == 2
    assert winning_claim.previous_failure_count == 1
    assert winning_claim.failure_number == 2

    attempts = get_attempts(
        repository,
        target,
        source_file,
    )

    assert len(attempts) == 2
    assert attempts[0]["outcome"] == "download_failed"
    assert attempts[1]["outcome"] == "running"

    state = get_file_state(
        repository,
        target,
        source_file,
    )

    assert state[0] == "in_progress"
    assert state[1] == 2
    assert state[4] is not None

    assert (
        repository.list_pending_files(
            source=DataSource.GDELT,
            target_id=target.target_id,
        )
        == []
    )

    # Finalize the winning claim without claiming that
    # an archive was uploaded.
    repository.finish_attempt(
        winning_claim,
        AttemptCompletion(
            outcome=AttemptOutcome.DOWNLOAD_FAILED,
            retryable=False,
            error_code="TEST_COMPLETION",
            error_message="Concurrent claim test completed",
        ),
    )

    for run_id in run_ids:
        repository.finish_run(
            run_id,
            status=RunStatus.FAILED,
            discovered_count=1,
            stored_count=0,
            skipped_count=0,
            failed_count=int(run_id == winning_claim.run_id),
        )

    attempts = get_attempts(
        repository,
        target,
        source_file,
    )

    assert len(attempts) == 2
    assert attempts[-1]["outcome"] == "download_failed"

    assert gdelt_server.download_requests == 1


def test_mixed_failures_share_retry_budget(
    orchestrator,
    repository,
    storage,
    target,
    archive,
    gdelt_server,
    settings,
):
    source_file = archive.source_file

    retry_settings = settings.model_copy(
        update={"retry_max_failures": 3},
    )

    orchestrator.retry_policy = RetryPolicy(retry_settings)

    # Attempt 1: download failure.
    gdelt_server.download_status_code = 404

    assert orchestrator.run() == 1

    make_retry_eligible(
        repository,
        target,
        source_file,
    )

    # Attempt 2: successful download, failed storage.
    gdelt_server.download_status_code = 200

    with patch.object(
        storage,
        "store",
        side_effect=StorageError(
            "Simulated storage outage",
            http_status=503,
            provider_code="ServiceUnavailable",
        ),
    ):
        assert orchestrator.run() == 1

    make_retry_eligible(
        repository,
        target,
        source_file,
    )

    # Attempt 3: download rate limiting.
    gdelt_server.download_status_code = 429

    assert orchestrator.run() == 1

    attempts = get_attempts(
        repository,
        target,
        source_file,
    )

    assert len(attempts) == 3

    assert [attempt["outcome"] for attempt in attempts] == [
        "download_failed",
        "storage_failed",
        "download_failed",
    ]

    assert [attempt["failure_number"] for attempt in attempts] == [1, 2, 3]

    assert [attempt["error_code"] for attempt in attempts] == [
        "SOURCE_NOT_FOUND",
        "STORAGE_UNAVAILABLE",
        "SOURCE_RATE_LIMITED",
    ]

    assert [attempt["retry_delay_seconds"] for attempt in attempts] == [
        60.0,
        120.0,
        None,
    ]

    assert [attempt["retry_reason"] for attempt in attempts] == [
        "retry_scheduled",
        "retry_scheduled",
        "retry_budget_exhausted",
    ]

    assert [attempt["retryable"] for attempt in attempts] == [
        True,
        True,
        False,
    ]

    assert get_file_state(
        repository,
        target,
        source_file,
    ) == (
        "failed",
        3,
        None,
        None,
        None,
    )

    assert not storage.exists(source_file)

    assert (
        repository.list_pending_files(
            source=DataSource.GDELT,
            target_id=target.target_id,
        )
        == []
    )

    # Both external services are now available.
    gdelt_server.download_status_code = 200

    assert orchestrator.run() == 1

    assert gdelt_server.download_requests == 3

    assert (
        get_attempts(
            repository,
            target,
            source_file,
        )
        == attempts
    )

    assert not storage.exists(source_file)
