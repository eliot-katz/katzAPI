"""PostgreSQL ingestion metadata repository."""

from datetime import datetime
from uuid import UUID, uuid4

from psycopg import Connection

from services.ingestion.config import IngestionSettings
from services.ingestion.exceptions import (
    InvalidAttemptError,
    InvalidRunError,
)
from services.ingestion.repositories.base import IngestionRepository
from shared.contracts.ingestion import DataSource, SourceFile
from shared.contracts.persistence import (
    AttemptClaim,
    AttemptCompletion,
    PersistentFileStatus,
)
from shared.infrastructure.postgres import (
    create_postgres_connection,
)


class PostgresIngestionRepository(IngestionRepository):
    """Persist ingestion metadata in PostgreSQL."""

    def __init__(self, settings: IngestionSettings) -> None:
        self.settings = settings

    def _connect(self) -> Connection:
        return create_postgres_connection(
            host=self.settings.postgres_host,
            port=self.settings.postgres_port,
            database=self.settings.postgres_db,
            user=self.settings.postgres_user,
            password=(self.settings.postgres_password.get_secret_value()),
            connect_timeout=self.settings.postgres_connect_timeout,
        )

    def create_run(
        self,
        *,
        source: DataSource,
        target_id: str,
    ) -> UUID:
        """Create an ingestion run with an initial lease."""
        run_id = uuid4()

        with self._connect() as connection:
            connection.execute(
                """
                    WITH lease_clock AS (
                        SELECT clock_timestamp() AS lease_now
                    )
                    INSERT INTO ingestion.runs (
                        run_id,
                        source,
                        target_id,
                        started_at,
                        status,
                        last_heartbeat_at,
                        lease_expires_at
                    )
                    SELECT
                        %s,
                        %s,
                        %s,
                        c.lease_now,
                        'running',
                        c.lease_now,
                        c.lease_now + (%s * INTERVAL '1 second')
                    FROM lease_clock AS c
                    """,
                (
                    run_id,
                    source.value,
                    target_id,
                    self.settings.run_lease_duration_seconds,
                ),
            )

        return run_id

    def register_publication(
        self,
        *,
        source: DataSource,
        publication_timestamp: datetime,
    ) -> None:
        with self._connect() as connection:
            connection.execute(
                """
                INSERT INTO ingestion.publications (
                    source,
                    publication_timestamp
                )
                VALUES (%s, %s)
                ON CONFLICT (
                    source,
                    publication_timestamp
                )
                DO UPDATE SET
                    last_discovered_at = NOW()
                """,
                (source.value, publication_timestamp),
            )

    def register_file(
        self,
        source_file: SourceFile,
        *,
        target_id: str,
        storage_backend: str,
        storage_bucket: str,
    ) -> None:
        with self._connect() as connection:
            cursor = connection.execute(
                """
                INSERT INTO ingestion.files (
                    file_id,
                    target_id,
                    source,
                    dataset,
                    publication_timestamp,
                    source_url,
                    filename,
                    expected_size,
                    checksum,
                    storage_backend,
                    storage_bucket,
                    object_key
                )
                VALUES (
                    %s, %s, %s, %s,
                    %s, %s, %s, %s,
                    %s, %s, %s, %s
                )
                ON CONFLICT (file_id, target_id)
                DO UPDATE SET
                    updated_at = NOW()
                WHERE
                    ingestion.files.expected_size
                        = EXCLUDED.expected_size
                    AND ingestion.files.checksum
                        = EXCLUDED.checksum
                    AND ingestion.files.object_key
                        = EXCLUDED.object_key
                    AND ingestion.files.storage_backend
                        = EXCLUDED.storage_backend
                    AND ingestion.files.storage_bucket
                        = EXCLUDED.storage_bucket
                    AND ingestion.files.source_url
                        = EXCLUDED.source_url
                    AND ingestion.files.source
                        = EXCLUDED.source
                    AND ingestion.files.dataset
                        = EXCLUDED.dataset
                    AND ingestion.files.publication_timestamp
                        = EXCLUDED.publication_timestamp
                    AND ingestion.files.filename
                        = EXCLUDED.filename
                RETURNING file_id
                """,
                (
                    source_file.file_id,
                    target_id,
                    source_file.source.value,
                    source_file.dataset.value,
                    source_file.publication_timestamp,
                    str(source_file.url),
                    source_file.filename,
                    source_file.expected_size,
                    source_file.checksum.lower(),
                    storage_backend,
                    storage_bucket,
                    source_file.object_key,
                ),
            )

            if cursor.fetchone() is None:
                raise ValueError(f"Conflicting metadata for {source_file.file_id}")

    def finish_run(
        self,
        run_id: UUID,
        *,
        status: str,
        discovered_count: int,
        stored_count: int,
        skipped_count: int,
        failed_count: int,
        error_message: str | None = None,
    ) -> None:
        if status not in {
            "completed",
            "partial",
            "failed",
        }:
            raise ValueError(f"Invalid final run status: {status}")

        with self._connect() as connection:
            run = connection.execute(
                """
                SELECT run_id
                FROM ingestion.runs
                WHERE run_id = %s
                    AND status = 'running'
                FOR UPDATE
                """,
                (run_id,),
            ).fetchone()

            if run is None:
                raise InvalidRunError(f"Run not found or already finalized: {run_id}")

            if not self._is_run_lease_active(
                connection,
                run_id,
            ):
                raise InvalidRunError(f"Run lease expired: {run_id}")

            active_attempt = connection.execute(
                """
                SELECT 1
                FROM ingestion.attempts
                WHERE run_id = %s
                    AND outcome = 'running'
                LIMIT 1
                """,
                (run_id,),
            ).fetchone()

            if active_attempt is not None:
                raise InvalidRunError(f"Run still contains active attempts: {run_id}")
            cursor = connection.execute(
                """
                UPDATE ingestion.runs
                SET
                    status = %s,
                    finished_at = clock_timestamp(),
                    lease_expires_at = NULL,
                    discovered_count = %s,
                    stored_count = %s,
                    skipped_count = %s,
                    failed_count = %s,
                    error_message = %s
                WHERE run_id = %s
                AND status = 'running'
                AND lease_expires_at > clock_timestamp()
                """,
                (
                    status,
                    discovered_count,
                    stored_count,
                    skipped_count,
                    failed_count,
                    error_message,
                    run_id,
                ),
            )

            if cursor.rowcount != 1:
                raise InvalidRunError(f"Unable to finalize active run: {run_id}")

    @staticmethod
    def _count_previous_failures(
        connection: Connection,
        *,
        file_id: str,
        target_id: str,
    ) -> int:
        """Count finalized technical failures for a file and target.

        The caller must hold the corresponding file row lock.
        Abandoned attempts do not consume the retry budget.
        """
        row = connection.execute(
            """
            SELECT COUNT(*)
            FROM ingestion.attempts
            WHERE file_id = %s
                AND target_id = %s
                AND outcome IN (
                    'download_failed',
                    'storage_failed'
                )
            """,
            (file_id, target_id),
        ).fetchone()

        if row is None:
            raise InvalidAttemptError(f"Unable to count previous failures: {file_id}")

        return row[0]

    def claim_file(
        self,
        *,
        file_id: str,
        target_id: str,
        run_id: UUID,
    ) -> AttemptClaim | None:
        with self._connect() as connection:
            run = connection.execute(
                """
                SELECT source, target_id, status
                FROM ingestion.runs
                WHERE run_id = %s
                FOR SHARE
                """,
                (run_id,),
            ).fetchone()

            if run is None:
                raise InvalidRunError(f"Unknown run: {run_id}")

            run_source, run_target, run_status = run

            if run_status != "running":
                raise InvalidRunError(f"Run is not active: {run_id}")

            if not self._is_run_lease_active(
                connection,
                run_id,
            ):
                raise InvalidRunError(f"Run lease expired: {run_id}")

            if run_target != target_id:
                raise InvalidRunError(f"Run target mismatch: {run_id}")

            # Acquire the file lock before evaluating lease validity.
            locked_file = connection.execute(
                """
                SELECT file_id
                FROM ingestion.files
                WHERE file_id = %s
                    AND target_id = %s
                    AND source = %s
                FOR UPDATE
                """,
                (file_id, target_id, run_source),
            ).fetchone()

            # The run may have expired while waiting for the file lock.
            if not self._is_run_lease_active(connection, run_id):
                raise InvalidRunError(f"Run lease expired: {run_id}")

            if locked_file is None:
                return None

            file_row = connection.execute(
                """
                UPDATE ingestion.files
                SET
                    status = 'in_progress',
                    attempt_count = attempt_count + 1,
                    last_attempt_at = clock_timestamp(),
                    updated_at = clock_timestamp(),
                    next_retry_at = NULL,
                    lease_expires_at = clock_timestamp()
                        + (%s * INTERVAL '1 second')
                WHERE file_id = %s
                    AND target_id = %s
                    AND source = %s
                    AND (
                        status = 'discovered'
                        OR (
                            status = 'retry_pending'
                            AND next_retry_at <= clock_timestamp()
                        )
                    )
                RETURNING attempt_count, lease_expires_at
                """,
                (
                    self.settings.lease_duration_seconds,
                    file_id,
                    target_id,
                    run_source,
                ),
            ).fetchone()

            if file_row is None:
                return None

            attempt_number, lease_expires_at = file_row

            previous_failure_count = self._count_previous_failures(
                connection,
                file_id=file_id,
                target_id=target_id,
            )

            attempt_row = connection.execute(
                """
                INSERT INTO ingestion.attempts (
                    file_id,
                    target_id,
                    run_id,
                    attempt_number,
                    started_at
                )
                VALUES (%s, %s, %s, %s, clock_timestamp())
                RETURNING attempt_id, started_at
                """,
                (
                    file_id,
                    target_id,
                    run_id,
                    attempt_number,
                ),
            ).fetchone()

            if attempt_row is None:
                raise InvalidAttemptError("Attempt creation returned no result")

            attempt_id, started_at = attempt_row

            # Roll back the claim if the run expired during attempt creation.
            if not self._is_run_lease_active(connection, run_id):
                raise InvalidRunError(f"Run lease expired: {run_id}")

            return AttemptClaim(
                attempt_id=attempt_id,
                attempt_number=attempt_number,
                previous_failure_count=previous_failure_count,
                file_id=file_id,
                target_id=target_id,
                run_id=run_id,
                started_at=started_at,
                lease_expires_at=lease_expires_at,
            )

    def finish_attempt(
        self,
        claim: AttemptClaim,
        completion: AttemptCompletion,
    ) -> None:
        with self._connect() as connection:
            run = connection.execute(
                """
                SELECT run_id
                FROM ingestion.runs
                WHERE run_id = %s
                    AND target_id = %s
                    AND status = 'running'
                FOR SHARE
                """,
                (claim.run_id, claim.target_id),
            ).fetchone()

            if run is None:
                raise InvalidRunError(f"Run is not active: {claim.run_id}")

            if not self._is_run_lease_active(
                connection,
                claim.run_id,
            ):
                raise InvalidRunError(f"Run lease expired: {claim.run_id}")

            file_row = connection.execute(
                """
                SELECT status, attempt_count, lease_expires_at
                FROM ingestion.files
                WHERE file_id = %s
                    AND target_id = %s
                FOR UPDATE
                """,
                (claim.file_id, claim.target_id),
            ).fetchone()

            if file_row is None:
                raise InvalidAttemptError(f"Unknown file: {claim.file_id}")

            # Revalidate the parent run after acquiring the file lock.
            if not self._is_run_lease_active(
                connection,
                claim.run_id,
            ):
                raise InvalidRunError(f"Run lease expired: {claim.run_id}")

            current_status, current_attempt, lease_expires_at = file_row

            if current_status != "in_progress" or current_attempt != claim.attempt_number:
                raise InvalidAttemptError(f"Stale attempt: {claim.attempt_id}")

            lease_valid = connection.execute(
                """
                SELECT %s::TIMESTAMPTZ > clock_timestamp()
                """,
                (lease_expires_at,),
            ).fetchone()

            if lease_valid is None or lease_valid[0] is not True:
                raise InvalidAttemptError(f"Expired lease: {claim.attempt_id}")

            if completion.failure_number is not None:
                failure_row = connection.execute(
                    """
                    SELECT COUNT(*)
                    FROM ingestion.attempts
                    WHERE file_id = %s
                        AND target_id = %s
                        AND attempt_number < %s
                        AND outcome IN (
                            'download_failed',
                            'storage_failed'
                        )
                    """,
                    (
                        claim.file_id,
                        claim.target_id,
                        claim.attempt_number,
                    ),
                ).fetchone()

                expected_failure_number = failure_row[0] + 1

                if completion.failure_number != expected_failure_number:
                    raise InvalidAttemptError(
                        f"Invalid failure number for attempt: {claim.attempt_id}"
                    )

            cursor = connection.execute(
                """
                            UPDATE ingestion.attempts
                            SET
                                finished_at = clock_timestamp(),
                                outcome = %s,
                                http_status = %s,
                                error_code = %s,
                                error_message = %s,
                                retryable = %s,
                                error_category = %s,
                                failure_number = %s,
                                retry_reason = %s,
                                retry_delay_seconds = %s,
                                next_retry_at = %s,
                                retry_backoff_seconds = %s,
                                retry_cache_delay_seconds = %s,
                                cache_expires_at = %s,
                                cache_age_seconds = %s,
                                cache_freshness_lifetime_seconds = %s,
                                cache_freshness_source = %s
                            WHERE attempt_id = %s
                                AND file_id = %s
                                AND target_id = %s
                                AND run_id = %s
                                AND attempt_number = %s
                                AND outcome = 'running'
                            """,
                (
                    completion.outcome.value,
                    completion.http_status,
                    completion.error_code,
                    completion.error_message,
                    completion.retryable,
                    completion.error_category,
                    completion.failure_number,
                    completion.retry_reason,
                    completion.retry_delay_seconds,
                    (completion.next_retry_at if completion.retry_reason is not None else None),
                    completion.retry_backoff_seconds,
                    completion.retry_cache_delay_seconds,
                    completion.cache_expires_at,
                    completion.cache_age_seconds,
                    completion.cache_freshness_lifetime_seconds,
                    completion.cache_freshness_source,
                    claim.attempt_id,
                    claim.file_id,
                    claim.target_id,
                    claim.run_id,
                    claim.attempt_number,
                ),
            )

            if cursor.rowcount != 1:
                raise InvalidAttemptError(f"Invalid or finalized attempt: {claim.attempt_id}")

            cursor = connection.execute(
                """
                UPDATE ingestion.files
                SET
                    status = %s,
                    updated_at = clock_timestamp(),
                    next_retry_at = %s,
                    last_error = %s,
                    lease_expires_at = NULL,
                    stored_at = CASE
                        WHEN %s THEN COALESCE(stored_at, clock_timestamp())
                        ELSE stored_at
                    END
                WHERE file_id = %s
                    AND target_id = %s
                    AND status = 'in_progress'
                    AND attempt_count = %s
                    AND lease_expires_at > clock_timestamp()
                """,
                (
                    completion.file_status.value,
                    completion.next_retry_at,
                    completion.error_message,
                    completion.successful,
                    claim.file_id,
                    claim.target_id,
                    claim.attempt_number,
                ),
            )

            if cursor.rowcount != 1:
                raise InvalidAttemptError(f"Unable to finalize file: {claim.file_id}")
            # Roll back both updates if the parent run has expired.
            if not self._is_run_lease_active(
                connection,
                claim.run_id,
            ):
                raise InvalidRunError(f"Run lease expired: {claim.run_id}")

    def renew_lease(
        self,
        claim: AttemptClaim,
    ) -> bool:
        """Renew an active attempt without reviving expired leases."""

        with self._connect() as connection:
            run = connection.execute(
                """
                SELECT run_id
                FROM ingestion.runs
                WHERE run_id = %s
                    AND target_id = %s
                    AND status = 'running'
                FOR SHARE
                """,
                (claim.run_id, claim.target_id),
            ).fetchone()

            if run is None:
                return False

            if not self._is_run_lease_active(
                connection,
                claim.run_id,
            ):
                return False

            # Acquire the file lock before evaluating its lease.
            file_row = connection.execute(
                """
                SELECT status, attempt_count
                FROM ingestion.files
                WHERE file_id = %s
                    AND target_id = %s
                FOR UPDATE
                """,
                (claim.file_id, claim.target_id),
            ).fetchone()

            if file_row is None:
                return False

            current_status, current_attempt = file_row

            if current_status != "in_progress" or current_attempt != claim.attempt_number:
                return False

            # The parent run may have expired during lock acquisition.
            if not self._is_run_lease_active(
                connection,
                claim.run_id,
            ):
                return False

            cursor = connection.execute(
                """
                WITH lease_clock AS (
                    SELECT clock_timestamp() AS lease_now
                )
                UPDATE ingestion.files AS f
                SET
                    lease_expires_at = c.lease_now
                        + (%s * INTERVAL '1 second'),
                    updated_at = c.lease_now
                FROM lease_clock AS c
                WHERE f.file_id = %s
                    AND f.target_id = %s
                    AND f.status = 'in_progress'
                    AND f.attempt_count = %s
                    AND f.lease_expires_at > c.lease_now
                    AND EXISTS (
                        SELECT 1
                        FROM ingestion.attempts AS a
                        WHERE a.attempt_id = %s
                            AND a.file_id = f.file_id
                            AND a.target_id = f.target_id
                            AND a.attempt_number = f.attempt_count
                            AND a.run_id = %s
                            AND a.outcome = 'running'
                    )
                    AND EXISTS (
                        SELECT 1
                        FROM ingestion.runs AS r
                        WHERE r.run_id = %s
                            AND r.target_id = f.target_id
                            AND r.status = 'running'
                            AND r.lease_expires_at > c.lease_now
                    )
                """,
                (
                    self.settings.lease_duration_seconds,
                    claim.file_id,
                    claim.target_id,
                    claim.attempt_number,
                    claim.attempt_id,
                    claim.run_id,
                    claim.run_id,
                ),
            )

            return cursor.rowcount == 1

    def recover_expired_attempts(
        self,
        *,
        target_id: str,
        limit: int = 100,
    ) -> int:
        """Recover expired leases in a bounded transaction."""

        if not 1 <= limit <= 1000:
            raise ValueError("Recovery limit must be between 1 and 1000")

        with self._connect() as connection:
            expired_files = connection.execute(
                """
                SELECT
                    file_id,
                    target_id,
                    attempt_count
                FROM ingestion.files
                WHERE target_id = %s
                    AND status = 'in_progress'
                    AND lease_expires_at <= clock_timestamp()
                ORDER BY  file_id
                LIMIT %s
                FOR UPDATE SKIP LOCKED
                """,
                (target_id, limit),
            ).fetchall()

            recovered_count = 0

            for file_id, file_target, attempt_number in expired_files:
                attempt_cursor = connection.execute(
                    """
                    UPDATE ingestion.attempts
                    SET
                        outcome = 'abandoned',
                        finished_at = clock_timestamp(),
                        error_code = 'LEASE_EXPIRED',
                        error_message = 'Ingestion lease expired',
                        retryable = TRUE
                    WHERE file_id = %s
                        AND target_id = %s
                        AND attempt_number = %s
                        AND outcome = 'running'
                    """,
                    (
                        file_id,
                        file_target,
                        attempt_number,
                    ),
                )

                if attempt_cursor.rowcount != 1:
                    raise InvalidAttemptError(f"Missing active attempt for file: {file_id}")

                file_cursor = connection.execute(
                    """
                    UPDATE ingestion.files
                    SET
                        status = 'retry_pending',
                        lease_expires_at = NULL,
                        updated_at = clock_timestamp(),
                        next_retry_at = clock_timestamp()
                            + (%s * INTERVAL '1 second'),
                        last_error = 'Ingestion lease expired'
                    WHERE file_id = %s
                        AND target_id = %s
                        AND status = 'in_progress'
                        AND attempt_count = %s
                        AND lease_expires_at <= clock_timestamp()
                    """,
                    (
                        self.settings.lease_recovery_delay_seconds,
                        file_id,
                        file_target,
                        attempt_number,
                    ),
                )

                if file_cursor.rowcount != 1:
                    raise InvalidAttemptError(f"Unable to recover file: {file_id}")

                recovered_count += 1

            return recovered_count

    def renew_run_lease(
        self,
        run_id: UUID,
    ) -> bool:
        """Renew an active run lease without reviving expired runs."""
        with self._connect() as connection:
            row = connection.execute(
                """
                    SELECT status
                    FROM ingestion.runs
                    WHERE run_id = %s
                    FOR UPDATE
                    """,
                (run_id,),
            ).fetchone()

            if row is None:
                return False

            if row[0] != "running":
                return False

            result = connection.execute(
                """
                    WITH lease_clock AS (
                        SELECT clock_timestamp() AS lease_now
                    )
                    UPDATE ingestion.runs AS r
                    SET
                        last_heartbeat_at = c.lease_now,
                        lease_expires_at = c.lease_now
                            + (%s * INTERVAL '1 second')
                    FROM lease_clock AS c
                    WHERE r.run_id = %s
                    AND r.status = 'running'
                    AND r.lease_expires_at > c.lease_now
                    """,
                (
                    self.settings.run_lease_duration_seconds,
                    run_id,
                ),
            )

            return result.rowcount == 1

    def _recover_run_attempts(
        self,
        connection: Connection,
        *,
        run_id: UUID,
        target_id: str,
    ) -> None:
        """Abandon active attempts owned by an expired run."""

        connection.execute(
            """
                SELECT f.file_id
                FROM ingestion.files AS f
                WHERE f.target_id = %s
                    AND EXISTS (
                        SELECT 1
                        FROM ingestion.attempts AS a
                        WHERE a.file_id = f.file_id
                            AND a.target_id = f.target_id
                            AND a.run_id = %s
                            AND a.outcome = 'running'
                    )
                ORDER BY f.file_id
                FOR UPDATE OF f
                """,
            (target_id, run_id),
        ).fetchall()

        # Re-read attempts after acquiring the file locks.
        attempts = connection.execute(
            """
                SELECT
                    a.attempt_id,
                    a.file_id,
                    a.attempt_number,
                    f.status,
                    f.attempt_count
                FROM ingestion.attempts AS a
                JOIN ingestion.files AS f
                    ON f.file_id = a.file_id
                    AND f.target_id = a.target_id
                WHERE a.run_id = %s
                    AND a.target_id = %s
                    AND a.outcome = 'running'
                ORDER BY a.file_id, a.attempt_id
                """,
            (run_id, target_id),
        ).fetchall()

        for (
            attempt_id,
            file_id,
            attempt_number,
            file_status,
            current_attempt,
        ) in attempts:
            if file_status != "in_progress" or current_attempt != attempt_number:
                raise InvalidAttemptError(f"Inconsistent active attempt: {attempt_id}")

            attempt_cursor = connection.execute(
                """
                    UPDATE ingestion.attempts
                    SET
                        outcome = 'abandoned',
                        finished_at = clock_timestamp(),
                        error_code = 'RUN_LEASE_EXPIRED',
                        error_message = 'Ingestion run lease expired',
                        retryable = TRUE
                    WHERE attempt_id = %s
                        AND run_id = %s
                        AND file_id = %s
                        AND target_id = %s
                        AND attempt_number = %s
                        AND outcome = 'running'
                    """,
                (
                    attempt_id,
                    run_id,
                    file_id,
                    target_id,
                    attempt_number,
                ),
            )

            if attempt_cursor.rowcount != 1:
                raise InvalidAttemptError(f"Unable to abandon attempt: {attempt_id}")

            file_cursor = connection.execute(
                """
                    UPDATE ingestion.files
                    SET
                        status = 'retry_pending',
                        lease_expires_at = NULL,
                        updated_at = clock_timestamp(),
                        next_retry_at = clock_timestamp()
                            + (%s * INTERVAL '1 second'),
                        last_error = 'Ingestion run lease expired'
                    WHERE file_id = %s
                        AND target_id = %s
                        AND status = 'in_progress'
                        AND attempt_count = %s
                    """,
                (
                    self.settings.lease_recovery_delay_seconds,
                    file_id,
                    target_id,
                    attempt_number,
                ),
            )

            if file_cursor.rowcount != 1:
                raise InvalidAttemptError(f"Unable to recover file: {file_id}")

    def recover_expired_runs(
        self,
        *,
        target_id: str,
        limit: int = 100,
    ) -> int:
        """Recover expired runs using one transaction per run."""

        if not 1 <= limit <= 1000:
            raise ValueError("Recovery limit must be between 1 and 1000")

        recovered_count = 0

        for _ in range(limit):
            with self._connect() as connection:
                run = connection.execute(
                    """
                    SELECT run_id
                    FROM ingestion.runs
                    WHERE target_id = %s
                        AND status = 'running'
                        AND lease_expires_at <= clock_timestamp()
                    ORDER BY lease_expires_at, run_id
                    LIMIT 1
                    FOR UPDATE SKIP LOCKED
                    """,
                    (target_id,),
                ).fetchone()

                if run is None:
                    break

                run_id = run[0]

                if self._is_run_lease_active(
                    connection,
                    run_id,
                ):
                    continue

                self._recover_run_attempts(
                    connection,
                    run_id=run_id,
                    target_id=target_id,
                )

                self._finalize_abandoned_run(
                    connection,
                    run_id=run_id,
                    target_id=target_id,
                )

            recovered_count += 1

        return recovered_count

    def _finalize_abandoned_run(
        self,
        connection: Connection,
        *,
        run_id: UUID,
        target_id: str,
    ) -> None:
        """Reconstruct attempt counters and abandon a run."""

        counters = connection.execute(
            """
                SELECT
                    COUNT(*) FILTER (
                        WHERE outcome = 'stored'
                    ),
                    COUNT(*) FILTER (
                        WHERE outcome = 'skipped'
                    ),
                    COUNT(*) FILTER (
                        WHERE outcome IN (
                            'download_failed',
                            'storage_failed',
                            'abandoned'
                        )
                    ),
                    COUNT(*) FILTER (
                        WHERE outcome = 'running'
                    )
                FROM ingestion.attempts
                WHERE run_id = %s
                """,
            (run_id,),
        ).fetchone()

        if counters is None:
            raise InvalidRunError(f"Unable to reconstruct run counters: {run_id}")

        (
            stored_count,
            skipped_count,
            failed_count,
            active_count,
        ) = counters

        if active_count != 0:
            raise InvalidRunError(f"Run still contains active attempts: {run_id}")

        cursor = connection.execute(
            """
                UPDATE ingestion.runs
                SET
                    status = 'abandoned',
                    finished_at = clock_timestamp(),
                    lease_expires_at = NULL,
                    stored_count = %s,
                    skipped_count = %s,
                    failed_count = %s,
                    error_message = 'Ingestion run lease expired'
                WHERE run_id = %s
                    AND target_id = %s
                    AND status = 'running'
                    AND lease_expires_at <= clock_timestamp()
                """,
            (
                stored_count,
                skipped_count,
                failed_count,
                run_id,
                target_id,
            ),
        )

        if cursor.rowcount != 1:
            raise InvalidRunError(f"Unable to abandon run: {run_id}")

    @staticmethod
    def _is_run_lease_active(
        connection,
        run_id: UUID,
    ) -> bool:
        """Check run lease validity using the database clock.

        The caller must already hold a lock on the run row.
        """
        row = connection.execute(
            """
            SELECT
                status = 'running'
                AND lease_expires_at > clock_timestamp()
            FROM ingestion.runs
            WHERE run_id = %s
            """,
            (run_id,),
        ).fetchone()

        return row is not None and row[0] is True

    def get_file_status(
        self,
        *,
        file_id: str,
        target_id: str,
    ) -> PersistentFileStatus | None:
        with self._connect() as connection:
            row = connection.execute(
                """
                SELECT status
                FROM ingestion.files
                WHERE file_id = %s
                AND target_id = %s
                """,
                (file_id, target_id),
            ).fetchone()

        if row is None:
            return None

        return PersistentFileStatus(row[0])

    def list_pending_files(
        self,
        *,
        source: DataSource,
        target_id: str,
        limit: int = 100,
    ) -> list[SourceFile]:
        if not 1 <= limit <= 1000:
            raise ValueError("Backlog limit must be between 1 and 1000")

        with self._connect() as connection:
            rows = connection.execute(
                """
                SELECT
                    source,
                    dataset,
                    publication_timestamp,
                    filename,
                    source_url,
                    expected_size,
                    checksum
                FROM ingestion.files
                WHERE source = %s
                AND target_id = %s
                AND (
                    status = 'discovered'
                    OR (
                        status = 'retry_pending'
                        AND next_retry_at <= statement_timestamp()
                    )
                )
                ORDER BY
                    publication_timestamp ASC,
                    file_id ASC
                LIMIT %s
                """,
                (
                    source.value,
                    target_id,
                    limit,
                ),
            ).fetchall()

        return [
            SourceFile(
                source=row[0],
                dataset=row[1],
                publication_timestamp=row[2],
                filename=row[3],
                url=row[4],
                expected_size=row[5],
                checksum=row[6],
            )
            for row in rows
        ]
