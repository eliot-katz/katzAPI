"""Add persistent ingestion retry decisions."""

from alembic import op

revision = "0004"
down_revision = "0003"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("""
        ALTER TABLE ingestion.attempts
        ADD COLUMN error_category TEXT,
        ADD COLUMN failure_number INTEGER,
        ADD COLUMN retry_reason TEXT,
        ADD COLUMN retry_delay_seconds DOUBLE PRECISION,
        ADD COLUMN next_retry_at TIMESTAMPTZ
    """)

    op.execute("""
        ALTER TABLE ingestion.attempts
        ADD CONSTRAINT ck_ingestion_attempts_retry_decision
        CHECK (
            (
                error_category IS NULL
                AND failure_number IS NULL
                AND retry_reason IS NULL
                AND retry_delay_seconds IS NULL
                AND next_retry_at IS NULL
            )
            OR
            (
                outcome IN (
                    'download_failed',
                    'storage_failed'
                )
                AND error_category IS NOT NULL
                AND LENGTH(TRIM(error_category)) > 0
                AND error_code IS NOT NULL
                AND LENGTH(TRIM(error_code)) > 0
                AND error_message IS NOT NULL
                AND LENGTH(TRIM(error_message)) > 0
                AND failure_number IS NOT NULL
                AND failure_number > 0
                AND failure_number <= attempt_number
                AND retry_reason IS NOT NULL
                AND retryable IS NOT NULL
                AND finished_at IS NOT NULL
                AND (
                    (
                        retry_reason = 'retry_scheduled'
                        AND retryable = TRUE
                        AND retry_delay_seconds IS NOT NULL
                        AND retry_delay_seconds > 0
                        AND retry_delay_seconds
                            < 'Infinity'::DOUBLE PRECISION
                        AND next_retry_at IS NOT NULL
                    )
                    OR
                    (
                        retry_reason IN (
                            'non_retryable_error',
                            'retry_budget_exhausted'
                        )
                        AND retryable = FALSE
                        AND retry_delay_seconds IS NULL
                        AND next_retry_at IS NULL
                    )
                )
            )
        )
    """)


def downgrade() -> None:
    op.execute("""
        ALTER TABLE ingestion.attempts
        DROP CONSTRAINT ck_ingestion_attempts_retry_decision
    """)

    op.execute("""
        ALTER TABLE ingestion.attempts
        DROP COLUMN next_retry_at,
        DROP COLUMN retry_delay_seconds,
        DROP COLUMN retry_reason,
        DROP COLUMN failure_number,
        DROP COLUMN error_category
    """)
