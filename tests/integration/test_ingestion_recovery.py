import os
from unittest.mock import patch

import pytest

from services.ingestion.exceptions import (
    InvalidAttemptError,
    InvalidRunError,
)
from shared.contracts.persistence import (
    AttemptCompletion,
    AttemptOutcome,
    PersistentFileStatus,
)

pytestmark = pytest.mark.skipif(
    os.getenv("RUN_RECOVERY_INTEGRATION") != "1",
    reason="Recovery integration tests are opt-in",
)


class SimulatedCrash(RuntimeError):
    """Simulate an unexpected ingestion worker interruption."""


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
