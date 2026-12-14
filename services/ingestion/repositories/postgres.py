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
from shared.contracts.ingestion import SourceFile
from shared.contracts.persistence import (
    AttemptClaim,
    AttemptCompletion,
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
        source: str,
        target_id: str,
    ) -> UUID:
        run_id = uuid4()

        with self._connect() as connection:
            connection.execute(
                """
                INSERT INTO ingestion.runs (
                    run_id,
                    source,
                    target_id
                )
                VALUES (%s, %s, %s)
                """,
                (run_id, source, target_id),
            )

        return run_id

    def register_publication(
        self,
        *,
        source: str,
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
                (source, publication_timestamp),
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
        if status not in {"completed", "partial", "failed"}:
            raise ValueError("Invalid final run status")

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
                    finished_at = NOW(),
                    status = %s,
                    discovered_count = %s,
                    stored_count = %s,
                    skipped_count = %s,
                    failed_count = %s,
                    error_message = %s
                WHERE run_id = %s
                    AND status = 'running'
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
                raise ValueError(f"Run not found or already finalized: {run_id}")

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

            if run_target != target_id:
                raise InvalidRunError(f"Run target mismatch: {run_id}")

            file_row = connection.execute(
                """
                UPDATE ingestion.files
                SET
                    status = 'in_progress',
                    attempt_count = attempt_count + 1,
                    last_attempt_at = NOW(),
                    updated_at = NOW(),
                    next_retry_at = NULL
                WHERE file_id = %s
                    AND target_id = %s
                    AND source = %s
                    AND (
                        status = 'discovered'
                        OR (
                            status = 'retry_pending'
                            AND next_retry_at <= NOW()
                        )
                    )
                RETURNING attempt_count
                """,
                (file_id, target_id, run_source),
            ).fetchone()

            if file_row is None:
                return None

            attempt_number = file_row[0]

            attempt_row = connection.execute(
                """
                INSERT INTO ingestion.attempts (
                    file_id,
                    target_id,
                    run_id,
                    attempt_number
                )
                VALUES (%s, %s, %s, %s)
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

            return AttemptClaim(
                attempt_id=attempt_id,
                attempt_number=attempt_number,
                file_id=file_id,
                target_id=target_id,
                run_id=run_id,
                started_at=started_at,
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
                raise InvalidAttemptError(f"Unknown file: {claim.file_id}")

            current_status, current_attempt = file_row

            if current_status != "in_progress" or current_attempt != claim.attempt_number:
                raise InvalidAttemptError(f"Stale attempt: {claim.attempt_id}")

            cursor = connection.execute(
                """
                UPDATE ingestion.attempts
                SET
                    finished_at = NOW(),
                    outcome = %s,
                    http_status = %s,
                    error_code = %s,
                    error_message = %s,
                    retryable = %s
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
                    updated_at = NOW(),
                    next_retry_at = %s,
                    last_error = %s,
                    stored_at = CASE
                        WHEN %s THEN COALESCE(stored_at, NOW())
                        ELSE stored_at
                    END
                WHERE file_id = %s
                    AND target_id = %s
                    AND status = 'in_progress'
                    AND attempt_count = %s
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
