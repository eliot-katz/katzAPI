import logging
from collections.abc import Callable
from threading import Event, Lock, Thread
from types import TracebackType
from typing import Self

from services.ingestion.exceptions import (
    HeartbeatError,
    HeartbeatRenewalError,
    HeartbeatShutdownError,
    LeaseLostError,
)

logger = logging.getLogger(__name__)


class HeartbeatWorker:
    """Periodically renew a lease in a background thread."""

    def __init__(
        self,
        *,
        name: str,
        renew: Callable[[], bool],
        interval_seconds: float,
        shutdown_timeout_seconds: float = 10.0,
    ) -> None:
        if interval_seconds <= 0:
            raise ValueError("Heartbeat interval must be positive")

        if shutdown_timeout_seconds <= 0:
            raise ValueError("Heartbeat shutdown timeout must be positive")

        self.name = name
        self._renew = renew
        self._interval_seconds = interval_seconds
        self._shutdown_timeout_seconds = shutdown_timeout_seconds

        self._stop_event = Event()
        self._failure_event = Event()
        self._state_lock = Lock()

        self._thread: Thread | None = None
        self._failure: HeartbeatError | None = None
        self._failure_cause: Exception | None = None

    @property
    def failed(self) -> bool:
        """Return whether lease renewal has failed."""
        return self._failure_event.is_set()

    @property
    def is_running(self) -> bool:
        """Return whether the background thread is alive."""
        thread = self._thread

        return thread is not None and thread.is_alive()

    def start(self) -> None:
        """Start the single-use heartbeat worker."""

        with self._state_lock:
            if self._thread is not None:
                raise RuntimeError("Heartbeat worker already started")

            if self._stop_event.is_set():
                raise RuntimeError("Heartbeat worker already stopped")

            self._thread = Thread(
                target=self._run,
                name=self.name,
                daemon=True,
            )

            self._thread.start()

        logger.debug(
            "Heartbeat started: name=%s",
            self.name,
        )

    def _record_failure(
        self,
        failure: HeartbeatError,
        *,
        cause: Exception | None = None,
    ) -> None:
        """Publish the first renewal failure."""

        with self._state_lock:
            if self._failure is None:
                self._failure = failure
                self._failure_cause = cause
                self._failure_event.set()

        self._stop_event.set()

        logger.error(
            "Heartbeat failed: name=%s error=%s",
            self.name,
            type(failure).__name__,
        )

    def _run(self) -> None:
        """Renew the lease until stopped or ownership is lost."""

        while not self._stop_event.wait(self._interval_seconds):
            try:
                renewed = self._renew()

            except Exception as error:
                self._record_failure(
                    HeartbeatRenewalError(f"Heartbeat renewal failed: {self.name}"),
                    cause=error,
                )

                return

            if not renewed:
                self._record_failure(LeaseLostError(f"Lease ownership lost: {self.name}"))

                return

    def check(self) -> None:
        """Raise the recorded heartbeat failure, if any."""

        with self._state_lock:
            failure = self._failure
            cause = self._failure_cause

        if failure is not None:
            if cause is not None:
                raise failure from cause

            raise failure

    def stop(self) -> None:
        """Request shutdown and wait for the worker to exit."""

        with self._state_lock:
            self._stop_event.set()
            thread = self._thread

        if thread is None:
            return

        thread.join(timeout=self._shutdown_timeout_seconds)

        if thread.is_alive():
            raise HeartbeatShutdownError(f"Heartbeat shutdown timed out: {self.name}")

        logger.debug(
            "Heartbeat stopped: name=%s",
            self.name,
        )

    def __enter__(self) -> Self:
        """Start the heartbeat when entering the context."""

        self.start()

        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Stop the heartbeat without masking execution errors."""

        try:
            self.stop()

        except HeartbeatShutdownError as error:
            if exc_value is None:
                raise

            exc_value.add_note(f"Heartbeat shutdown also failed: {error}")

            logger.error(
                "Heartbeat shutdown failed: name=%s",
                self.name,
            )

            return

        if exc_value is None:
            self.check()
