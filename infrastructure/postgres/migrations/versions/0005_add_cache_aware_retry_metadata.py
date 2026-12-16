"""Add cache-aware ingestion retry metadata."""

from alembic import op

revision = "0005"
down_revision = "0004"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("""
        ALTER TABLE ingestion.attempts
        ADD COLUMN retry_backoff_seconds DOUBLE PRECISION,
        ADD COLUMN retry_cache_delay_seconds DOUBLE PRECISION,
        ADD COLUMN cache_expires_at TIMESTAMPTZ,
        ADD COLUMN cache_age_seconds DOUBLE PRECISION,
        ADD COLUMN cache_freshness_lifetime_seconds DOUBLE PRECISION,
        ADD COLUMN cache_freshness_source TEXT
    """)

    # HTTP cache observations are independent of retry decisions.
    op.execute("""
        ALTER TABLE ingestion.attempts
        ADD CONSTRAINT ck_ingestion_attempts_cache_observation
        CHECK (
            (
                cache_expires_at IS NULL
                AND cache_age_seconds IS NULL
                AND cache_freshness_lifetime_seconds IS NULL
                AND cache_freshness_source IS NULL
            )
            OR
            (
                outcome = 'download_failed'
                AND http_status IS NOT NULL
                AND http_status = 404

                AND cache_expires_at IS NOT NULL
                AND isfinite(cache_expires_at)

                AND cache_age_seconds IS NOT NULL
                AND cache_age_seconds >= 0
                AND cache_age_seconds
                    < 'Infinity'::DOUBLE PRECISION

                AND cache_freshness_lifetime_seconds IS NOT NULL
                AND cache_freshness_lifetime_seconds >= 0
                AND cache_freshness_lifetime_seconds
                    < 'Infinity'::DOUBLE PRECISION

                AND cache_freshness_source IS NOT NULL
                AND cache_freshness_source IN (
                    's-maxage',
                    'max-age',
                    'expires'
                )
            )
        )
    """)

    # Classical backoff remains available independently of cache usage.
    op.execute("""
        ALTER TABLE ingestion.attempts
        ADD CONSTRAINT ck_ingestion_attempts_retry_backoff
        CHECK (
            retry_backoff_seconds IS NULL
            OR
            (
                outcome IN (
                    'download_failed',
                    'storage_failed'
                )
                AND retry_reason IS NOT NULL
                AND retry_reason = 'retry_scheduled'
                AND retryable IS TRUE

                AND retry_backoff_seconds > 0
                AND retry_backoff_seconds
                    < 'Infinity'::DOUBLE PRECISION

                AND retry_delay_seconds IS NOT NULL
                AND next_retry_at IS NOT NULL

                AND retry_delay_seconds = GREATEST(
                    retry_backoff_seconds,
                    COALESCE(retry_cache_delay_seconds, 0)
                )
            )
        )
    """)

    # A cache delay requires a valid HTTP observation and backoff.
    op.execute("""
        ALTER TABLE ingestion.attempts
        ADD CONSTRAINT ck_ingestion_attempts_cache_retry_delay
        CHECK (
            retry_cache_delay_seconds IS NULL
            OR
            (
                outcome = 'download_failed'

                AND http_status IS NOT NULL
                AND http_status = 404

                AND error_code IS NOT NULL
                AND error_code = 'SOURCE_NOT_FOUND'

                AND retry_reason IS NOT NULL
                AND retry_reason = 'retry_scheduled'
                AND retryable IS TRUE

                AND retry_backoff_seconds IS NOT NULL
                AND retry_cache_delay_seconds > 0
                AND retry_cache_delay_seconds
                    < 'Infinity'::DOUBLE PRECISION

                AND cache_expires_at IS NOT NULL
                AND cache_age_seconds IS NOT NULL
                AND cache_freshness_lifetime_seconds IS NOT NULL
                AND cache_freshness_source IS NOT NULL

                AND cache_age_seconds
                    < cache_freshness_lifetime_seconds

                AND retry_delay_seconds IS NOT NULL
                AND retry_delay_seconds = GREATEST(
                    retry_backoff_seconds,
                    retry_cache_delay_seconds
                )
            )
        )
    """)


def downgrade() -> None:
    op.execute("""
        ALTER TABLE ingestion.attempts
        DROP CONSTRAINT ck_ingestion_attempts_cache_retry_delay,
        DROP CONSTRAINT ck_ingestion_attempts_retry_backoff,
        DROP CONSTRAINT ck_ingestion_attempts_cache_observation
    """)

    op.execute("""
        ALTER TABLE ingestion.attempts
        DROP COLUMN cache_freshness_source,
        DROP COLUMN cache_freshness_lifetime_seconds,
        DROP COLUMN cache_age_seconds,
        DROP COLUMN cache_expires_at,
        DROP COLUMN retry_cache_delay_seconds,
        DROP COLUMN retry_backoff_seconds
    """)
