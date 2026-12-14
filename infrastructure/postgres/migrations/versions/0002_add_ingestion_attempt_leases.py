"""Add ingestion attempt leases."""

from alembic import op

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # Prevent concurrent writes during the schema transition.
    op.execute("""
        LOCK TABLE ingestion.runs,
                   ingestion.files,
                   ingestion.attempts
        IN ACCESS EXCLUSIVE MODE
    """)

    # Existing active attempts must be resolved before migration.
    op.execute("""
        DO $$
        BEGIN
            IF EXISTS (
                SELECT 1
                FROM ingestion.files
                WHERE status = 'in_progress'
            ) OR EXISTS (
                SELECT 1
                FROM ingestion.attempts
                WHERE outcome = 'running'
            ) OR EXISTS (
                SELECT 1
                FROM ingestion.runs
                WHERE status = 'running'
            ) THEN
                RAISE EXCEPTION
                    'Cannot migrate while ingestion is active';
            END IF;
        END
        $$;
    """)

    op.execute("""
        ALTER TABLE ingestion.files
        ADD COLUMN lease_expires_at TIMESTAMPTZ
    """)

    op.execute("""
        ALTER TABLE ingestion.files
        ADD CONSTRAINT ck_ingestion_files_lease_status
        CHECK (
            (
                status = 'in_progress'
                AND lease_expires_at IS NOT NULL
            )
            OR
            (
                status <> 'in_progress'
                AND lease_expires_at IS NULL
            )
        )
    """)

    op.execute("""
        CREATE INDEX idx_ingestion_files_expired_leases
        ON ingestion.files (
            target_id,
            lease_expires_at
        )
        WHERE status = 'in_progress'
    """)

    op.execute("""
        ALTER TABLE ingestion.attempts
        DROP CONSTRAINT attempts_outcome_check
    """)

    op.execute("""
        ALTER TABLE ingestion.attempts
        ADD CONSTRAINT ck_ingestion_attempts_outcome
        CHECK (
            outcome IN (
                'running',
                'stored',
                'skipped',
                'download_failed',
                'storage_failed',
                'abandoned'
            )
        )
    """)


def downgrade() -> None:
    op.execute("""
        LOCK TABLE ingestion.runs,
                   ingestion.files,
                   ingestion.attempts
        IN ACCESS EXCLUSIVE MODE
    """)

    # Do not silently discard historical information.
    op.execute("""
        DO $$
        BEGIN
            IF EXISTS (
                SELECT 1
                FROM ingestion.files
                WHERE status = 'in_progress'
            ) OR EXISTS (
                SELECT 1
                FROM ingestion.attempts
                WHERE outcome IN ('running', 'abandoned')
            ) OR EXISTS (
                SELECT 1
                FROM ingestion.runs
                WHERE status = 'running'
            ) THEN
                RAISE EXCEPTION
                    'Cannot downgrade with active or abandoned attempts';
            END IF;
        END
        $$;
    """)

    op.execute("""
        ALTER TABLE ingestion.attempts
        DROP CONSTRAINT ck_ingestion_attempts_outcome
    """)

    op.execute("""
        ALTER TABLE ingestion.attempts
        ADD CONSTRAINT attempts_outcome_check
        CHECK (
            outcome IN (
                'running',
                'stored',
                'skipped',
                'download_failed',
                'storage_failed'
            )
        )
    """)

    op.execute("""
        DROP INDEX ingestion.idx_ingestion_files_expired_leases
    """)

    op.execute("""
        ALTER TABLE ingestion.files
        DROP CONSTRAINT ck_ingestion_files_lease_status
    """)

    op.execute("""
        ALTER TABLE ingestion.files
        DROP COLUMN lease_expires_at
    """)
