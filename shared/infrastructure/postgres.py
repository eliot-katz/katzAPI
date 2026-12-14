"""Shared PostgreSQL connection factory."""

import psycopg
from psycopg import Connection


def create_postgres_connection(
    *,
    host: str,
    port: int,
    database: str,
    user: str,
    password: str,
    connect_timeout: int = 5,
) -> Connection:
    """Create a PostgreSQL connection."""

    return psycopg.connect(
        host=host,
        port=port,
        dbname=database,
        user=user,
        password=password,
        connect_timeout=connect_timeout,
    )
