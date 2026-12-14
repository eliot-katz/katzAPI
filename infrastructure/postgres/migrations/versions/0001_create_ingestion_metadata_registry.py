"""Create ingestion metadata registry."""

from alembic import op

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("CREATE SCHEMA ingestion")

    op.execute("""
        CREATE TABLE ingestion.publications (
            source TEXT NOT NULL,
            publication_timestamp TIMESTAMPTZ NOT NULL,

            discovered_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            last_discovered_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

            PRIMARY KEY (source, publication_timestamp)
        )
    """)

    op.execute("""
        CREATE TABLE ingestion.runs (
            run_id UUID PRIMARY KEY,

            source TEXT NOT NULL,
            target_id TEXT NOT NULL,

            started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            finished_at TIMESTAMPTZ,

            status TEXT NOT NULL DEFAULT 'running',

            discovered_count INTEGER NOT NULL DEFAULT 0,
            stored_count INTEGER NOT NULL DEFAULT 0,
            skipped_count INTEGER NOT NULL DEFAULT 0,
            failed_count INTEGER NOT NULL DEFAULT 0,

            error_message TEXT,

            CHECK (
                status IN (
                    'running',
                    'completed',
                    'partial',
                    'failed'
                )
            ),

            CHECK (
                discovered_count >= 0
                AND stored_count >= 0
                AND skipped_count >= 0
                AND failed_count >= 0
            ),

            CHECK (
                finished_at IS NULL
                OR finished_at >= started_at
            )
        )
    """)

    op.execute("""
        CREATE TABLE ingestion.files (
            file_id TEXT NOT NULL,
            target_id TEXT NOT NULL,

            source TEXT NOT NULL,
            dataset TEXT NOT NULL,
            publication_timestamp TIMESTAMPTZ NOT NULL,

            source_url TEXT NOT NULL,
            filename TEXT NOT NULL,

            expected_size BIGINT NOT NULL,
            checksum TEXT NOT NULL,

            storage_backend TEXT NOT NULL,
            storage_bucket TEXT NOT NULL,
            object_key TEXT NOT NULL,

            status TEXT NOT NULL DEFAULT 'discovered',

            attempt_count INTEGER NOT NULL DEFAULT 0,

            discovered_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            last_attempt_at TIMESTAMPTZ,
            next_retry_at TIMESTAMPTZ,
            stored_at TIMESTAMPTZ,

            last_error TEXT,

            PRIMARY KEY (file_id, target_id),

            FOREIGN KEY (source, publication_timestamp)
                REFERENCES ingestion.publications (
                    source,
                    publication_timestamp
                ),

            UNIQUE (target_id, object_key),

            CHECK (expected_size > 0),
            CHECK (attempt_count >= 0),

            CHECK (checksum ~ '^[0-9a-f]{32}$'),

            CHECK (
                storage_backend IN ('local', 'aws')
            ),

            CHECK (
                status IN (
                    'discovered',
                    'in_progress',
                    'stored',
                    'retry_pending',
                    'failed'
                )
            ),

            CHECK (
                status <> 'stored'
                OR stored_at IS NOT NULL
            )
        )
    """)

    op.execute("""
        CREATE TABLE ingestion.attempts (
            attempt_id BIGINT GENERATED ALWAYS AS IDENTITY
                PRIMARY KEY,

            file_id TEXT NOT NULL,
            target_id TEXT NOT NULL,
            run_id UUID NOT NULL,

            attempt_number INTEGER NOT NULL,

            started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            finished_at TIMESTAMPTZ,

            outcome TEXT NOT NULL DEFAULT 'running',

            http_status INTEGER,
            error_code TEXT,
            error_message TEXT,
            retryable BOOLEAN,

            FOREIGN KEY (file_id, target_id)
                REFERENCES ingestion.files (
                    file_id,
                    target_id
                ),

            FOREIGN KEY (run_id)
                REFERENCES ingestion.runs (run_id),

            UNIQUE (
                file_id,
                target_id,
                attempt_number
            ),

            CHECK (attempt_number > 0),

            CHECK (
                outcome IN (
                    'running',
                    'stored',
                    'skipped',
                    'download_failed',
                    'storage_failed'
                )
            ),

            CHECK (
                http_status IS NULL
                OR http_status BETWEEN 100 AND 599
            ),

            CHECK (
                finished_at IS NULL
                OR finished_at >= started_at
            )
        )
    """)

    op.execute("""
        CREATE INDEX idx_ingestion_files_pending
        ON ingestion.files (
            target_id,
            next_retry_at
        )
        WHERE status = 'retry_pending'
    """)

    op.execute("""
        CREATE INDEX idx_ingestion_files_publication
        ON ingestion.files (
            source,
            publication_timestamp
        )
    """)

    op.execute("""
        CREATE INDEX idx_ingestion_attempts_run
        ON ingestion.attempts (run_id)
    """)


def downgrade() -> None:
    op.execute("DROP TABLE ingestion.attempts")
    op.execute("DROP TABLE ingestion.files")
    op.execute("DROP TABLE ingestion.runs")
    op.execute("DROP TABLE ingestion.publications")
    op.execute("DROP SCHEMA ingestion")
