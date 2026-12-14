from unittest.mock import patch

from shared.infrastructure.postgres import (
    create_postgres_connection,
)


def test_create_postgres_connection() -> None:
    with patch("shared.infrastructure.postgres.psycopg.connect") as mock_connect:
        connection = create_postgres_connection(
            host="localhost",
            port=5432,
            database="industriascope",
            user="test_user",
            password="test_password",
            connect_timeout=5,
        )

        mock_connect.assert_called_once_with(
            host="localhost",
            port=5432,
            dbname="industriascope",
            user="test_user",
            password="test_password",
            connect_timeout=5,
        )

        assert connection is mock_connect.return_value
