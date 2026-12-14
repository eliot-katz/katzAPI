from threading import Event
from time import monotonic
from unittest.mock import Mock

import pytest

from services.ingestion.exceptions import (
    HeartbeatRenewalError,
    HeartbeatShutdownError,
    LeaseLostError,
)
from services.ingestion.orchestration.heartbeat import (
    HeartbeatWorker,
)


def wait_until(
    predicate,
    *,
    timeout: float = 3.0,
) -> None:
    """Wait for a condition with a bounded timeout."""

    deadline = monotonic() + timeout
    waiter = Event()

    while monotonic() < deadline:
        if predicate():
            return

        waiter.wait(0.005)

    assert predicate(), "Condition was not reached"


@pytest.mark.parametrize(
    "interval",
    [0, -1],
)
def test_invalid_heartbeat_interval(interval):
    with pytest.raises(
        ValueError,
        match="interval must be positive",
    ):
        HeartbeatWorker(
            name="test",
            renew=Mock(),
            interval_seconds=interval,
        )


@pytest.mark.parametrize(
    "timeout",
    [0, -1],
)
def test_invalid_shutdown_timeout(timeout):
    with pytest.raises(
        ValueError,
        match="shutdown timeout must be positive",
    ):
        HeartbeatWorker(
            name="test",
            renew=Mock(),
            interval_seconds=1,
            shutdown_timeout_seconds=timeout,
        )


def test_heartbeat_initial_state():
    worker = HeartbeatWorker(
        name="test",
        renew=Mock(),
        interval_seconds=1,
    )

    assert not worker.is_running
    assert not worker.failed

    worker.check()


def test_heartbeat_renews_lease():
    renew = Mock(return_value=True)

    worker = HeartbeatWorker(
        name="test",
        renew=renew,
        interval_seconds=0.01,
    )

    worker.start()

    try:
        wait_until(lambda: renew.call_count >= 3)

        assert worker.is_running
        assert not worker.failed

        worker.check()

    finally:
        worker.stop()

    assert not worker.is_running


def test_heartbeat_stops_before_first_renewal():
    renew = Mock(return_value=True)

    worker = HeartbeatWorker(
        name="test",
        renew=renew,
        interval_seconds=60,
    )

    worker.start()
    worker.stop()

    assert not worker.is_running

    renew.assert_not_called()


def test_heartbeat_detects_lease_loss():
    renew = Mock(return_value=False)

    worker = HeartbeatWorker(
        name="test",
        renew=renew,
        interval_seconds=0.01,
    )

    worker.start()

    try:
        wait_until(lambda: worker.failed)

        with pytest.raises(
            LeaseLostError,
            match="ownership lost",
        ):
            worker.check()

    finally:
        worker.stop()

    assert not worker.is_running
    assert worker.failed

    renew.assert_called_once()


def test_heartbeat_renewal_failure():
    original_error = RuntimeError("Database unavailable")

    renew = Mock(side_effect=original_error)

    worker = HeartbeatWorker(
        name="test",
        renew=renew,
        interval_seconds=0.01,
    )

    worker.start()

    try:
        wait_until(lambda: worker.failed)

        with pytest.raises(
            HeartbeatRenewalError,
            match="renewal failed",
        ) as captured:
            worker.check()

        assert captured.value.__cause__ is original_error

    finally:
        worker.stop()

    assert not worker.is_running

    renew.assert_called_once()


def test_heartbeat_loses_lease_after_renewals():
    renew = Mock(
        side_effect=[
            True,
            True,
            False,
        ]
    )

    worker = HeartbeatWorker(
        name="test",
        renew=renew,
        interval_seconds=0.01,
    )

    worker.start()

    try:
        wait_until(lambda: worker.failed)

        with pytest.raises(LeaseLostError):
            worker.check()

    finally:
        worker.stop()

    assert renew.call_count == 3
    assert not worker.is_running


def test_heartbeat_cannot_start_twice():
    worker = HeartbeatWorker(
        name="test",
        renew=Mock(return_value=True),
        interval_seconds=60,
    )

    worker.start()

    try:
        with pytest.raises(
            RuntimeError,
            match="already started",
        ):
            worker.start()

    finally:
        worker.stop()


def test_heartbeat_cannot_restart():
    worker = HeartbeatWorker(
        name="test",
        renew=Mock(return_value=True),
        interval_seconds=60,
    )

    worker.start()
    worker.stop()

    with pytest.raises(RuntimeError):
        worker.start()


def test_heartbeat_stop_is_idempotent():
    worker = HeartbeatWorker(
        name="test",
        renew=Mock(return_value=True),
        interval_seconds=60,
    )

    worker.start()
    worker.stop()
    worker.stop()

    assert not worker.is_running


def test_heartbeat_stop_before_start():
    worker = HeartbeatWorker(
        name="test",
        renew=Mock(return_value=True),
        interval_seconds=60,
    )

    worker.stop()

    assert not worker.is_running

    with pytest.raises(
        RuntimeError,
        match="already stopped",
    ):
        worker.start()


def test_heartbeat_shutdown_timeout():
    entered = Event()
    release = Event()

    def blocking_renew():
        entered.set()

        if not release.wait(timeout=5):
            raise RuntimeError("Test renewal timed out")

        return True

    worker = HeartbeatWorker(
        name="test",
        renew=blocking_renew,
        interval_seconds=0.01,
        shutdown_timeout_seconds=0.05,
    )

    worker.start()

    try:
        assert entered.wait(timeout=3)

        with pytest.raises(
            HeartbeatShutdownError,
            match="shutdown timed out",
        ):
            worker.stop()

        assert worker.is_running

    finally:
        release.set()

        wait_until(lambda: not worker.is_running)

        worker.stop()

    assert not worker.is_running


def test_independent_heartbeat_workers():
    run_renew = Mock(return_value=True)
    file_renew = Mock(return_value=False)

    run_worker = HeartbeatWorker(
        name="run",
        renew=run_renew,
        interval_seconds=0.01,
    )

    file_worker = HeartbeatWorker(
        name="file",
        renew=file_renew,
        interval_seconds=0.01,
    )

    run_worker.start()

    try:
        file_worker.start()

        try:
            wait_until(lambda: file_worker.failed)

            wait_until(lambda: run_renew.call_count >= 2)

            assert run_worker.is_running
            assert not run_worker.failed

            with pytest.raises(LeaseLostError):
                file_worker.check()

            run_worker.check()

        finally:
            file_worker.stop()

    finally:
        run_worker.stop()

    assert not run_worker.is_running
    assert not file_worker.is_running


def test_heartbeat_context_manager():
    worker = HeartbeatWorker(
        name="test",
        renew=Mock(return_value=True),
        interval_seconds=60,
    )

    with worker as active_worker:
        assert active_worker is worker
        assert worker.is_running

    assert not worker.is_running


def test_heartbeat_context_stops_on_exception():
    worker = HeartbeatWorker(
        name="test",
        renew=Mock(return_value=True),
        interval_seconds=60,
    )

    with pytest.raises(RuntimeError, match="Execution failed"):
        with worker:
            raise RuntimeError("Execution failed")

    assert not worker.is_running


def test_heartbeat_context_propagates_lease_loss():
    worker = HeartbeatWorker(
        name="test",
        renew=Mock(return_value=False),
        interval_seconds=0.01,
    )

    with pytest.raises(LeaseLostError):
        with worker:
            wait_until(lambda: worker.failed)

    assert not worker.is_running


def test_heartbeat_context_preserves_execution_error():
    worker = HeartbeatWorker(
        name="test",
        renew=Mock(return_value=False),
        interval_seconds=0.01,
    )

    original_error = RuntimeError("Execution failed")

    with pytest.raises(RuntimeError) as captured:
        with worker:
            wait_until(lambda: worker.failed)

            raise original_error

    assert captured.value is original_error
    assert not worker.is_running


@pytest.mark.parametrize("execution_fails", [False, True])
def test_heartbeat_context_shutdown_failure(
    monkeypatch,
    execution_fails,
):
    worker = HeartbeatWorker(
        name="test",
        renew=Mock(return_value=True),
        interval_seconds=60,
    )

    original_stop = worker.stop

    def failing_stop():
        original_stop()

        raise HeartbeatShutdownError("Shutdown failed")

    monkeypatch.setattr(worker, "stop", failing_stop)

    if execution_fails:
        original_error = RuntimeError("Execution failed")

        with pytest.raises(RuntimeError) as captured:
            with worker:
                raise original_error

        assert captured.value is original_error

        assert any("Shutdown failed" in note for note in captured.value.__notes__)

    else:
        with pytest.raises(
            HeartbeatShutdownError,
            match="Shutdown failed",
        ):
            with worker:
                pass

    assert not worker.is_running
