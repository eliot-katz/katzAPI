"""PostgreSQL connectivity for the API."""

from psycopg import Connection

from services.api.app.config import Settings
from shared.infrastructure.postgres import (
    create_postgres_connection,
)


def get_connection(settings: Settings) -> Connection:
    return create_postgres_connection(
        host=settings.postgres_host,
        port=settings.postgres_port,
        database=settings.postgres_db,
        user=settings.postgres_user,
        password=settings.postgres_password.get_secret_value(),
        connect_timeout=3,
    )


def check_postgres_connection(settings: Settings) -> bool:
    with get_connection(settings) as connection:
        with connection.cursor() as cursor:
            cursor.execute("SELECT 1")
            return cursor.fetchone() == (1,)
