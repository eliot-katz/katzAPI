"""Add ingestion run leases."""

from alembic import op

revision = "0003"
down_revision = "0002"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("""
        LOCK TABLE ingestion.runs,
                   ingestion.files,
                   ingestion.attempts
        IN ACCESS EXCLUSIVE MODE
    """)

    # Require a quiescent ingestion registry.
    op.execute("""
        DO $$
        BEGIN
            IF EXISTS (
                SELECT 1
                FROM ingestion.runs
                WHERE status = 'running'
            ) OR EXISTS (
                SELECT 1
                FROM ingestion.files
                WHERE status = 'in_progress'
            ) OR EXISTS (
                SELECT 1
                FROM ingestion.attempts
                WHERE outcome = 'running'
            ) THEN
                RAISE EXCEPTION
                    'Cannot migrate while ingestion is active';
            END IF;
        END
        $$;
    """)

    op.execute("""
        ALTER TABLE ingestion.runs
        ADD COLUMN lease_expires_at TIMESTAMPTZ,
        ADD COLUMN last_heartbeat_at TIMESTAMPTZ
    """)

    op.execute("""
        ALTER TABLE ingestion.runs
        DROP CONSTRAINT runs_status_check
    """)

    op.execute("""
        ALTER TABLE ingestion.runs
        ADD CONSTRAINT ck_ingestion_runs_status
        CHECK (
            status IN (
                'running',
                'completed',
                'partial',
                'failed',
                'abandoned'
            )
        )
    """)

    op.execute("""
        ALTER TABLE ingestion.runs
        ADD CONSTRAINT ck_ingestion_runs_lease_status
        CHECK (
            (
                status = 'running'
                AND lease_expires_at IS NOT NULL
                AND last_heartbeat_at IS NOT NULL
                AND finished_at IS NULL
            )
            OR
            (
                status <> 'running'
                AND lease_expires_at IS NULL
                AND finished_at IS NOT NULL
            )
        )
    """)

    op.execute("""
        ALTER TABLE ingestion.runs
        ADD CONSTRAINT ck_ingestion_runs_lease_interval
        CHECK (
            lease_expires_at IS NULL
            OR lease_expires_at > last_heartbeat_at
        )
    """)

    op.execute("""
        CREATE INDEX idx_ingestion_runs_expired_leases
        ON ingestion.runs (
            target_id,
            lease_expires_at
        )
        WHERE status = 'running'
    """)


def downgrade() -> None:
    op.execute("""
        LOCK TABLE ingestion.runs,
                   ingestion.files,
                   ingestion.attempts
        IN ACCESS EXCLUSIVE MODE
    """)

    op.execute("""
        DO $$
        BEGIN
            IF EXISTS (
                SELECT 1
                FROM ingestion.runs
                WHERE status IN ('running', 'abandoned')
            ) OR EXISTS (
                SELECT 1
                FROM ingestion.files
                WHERE status = 'in_progress'
            ) OR EXISTS (
                SELECT 1
                FROM ingestion.attempts
                WHERE outcome = 'running'
            ) THEN
                RAISE EXCEPTION
                    'Cannot downgrade with active or abandoned runs';
            END IF;
        END
        $$;
    """)

    op.execute("""
        DROP INDEX ingestion.idx_ingestion_runs_expired_leases
    """)

    op.execute("""
        ALTER TABLE ingestion.runs
        DROP CONSTRAINT ck_ingestion_runs_lease_interval,
        DROP CONSTRAINT ck_ingestion_runs_lease_status,
        DROP CONSTRAINT ck_ingestion_runs_status
    """)

    op.execute("""
        ALTER TABLE ingestion.runs
        ADD CONSTRAINT runs_status_check
        CHECK (
            status IN (
                'running',
                'completed',
                'partial',
                'failed'
            )
        )
    """)

    op.execute("""
        ALTER TABLE ingestion.runs
        DROP COLUMN lease_expires_at,
        DROP COLUMN last_heartbeat_at
    """)
