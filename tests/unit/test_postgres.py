from unittest.mock import MagicMock, patch

from services.api.app.config import Settings
from services.api.app.database.postgres import (
    check_postgres_connection,
    get_connection,
)

MODULE = "services.api.app.database.postgres"


def test_get_connection():
    settings = Settings(
        postgres_host="test-host",
        postgres_port=5432,
        postgres_db="test-db",
        postgres_user="test-user",
        postgres_password="test-password",
    )

    with patch(f"{MODULE}.create_postgres_connection") as connect:
        connection = get_connection(settings)

    connect.assert_called_once_with(
        host="test-host",
        port=5432,
        database="test-db",
        user="test-user",
        password="test-password",
        connect_timeout=3,
    )

    assert connection is connect.return_value


def test_check_postgres_connection_success():
    settings = Settings()
    connection = MagicMock()

    cursor = connection.__enter__.return_value.cursor.return_value.__enter__.return_value

    cursor.fetchone.return_value = (1,)

    with patch(
        f"{MODULE}.get_connection",
        return_value=connection,
    ):
        result = check_postgres_connection(settings)

    assert result is True
    cursor.execute.assert_called_once_with("SELECT 1")


def test_check_postgres_connection_invalid_response():
    settings = Settings()
    connection = MagicMock()

    cursor = connection.__enter__.return_value.cursor.return_value.__enter__.return_value

    cursor.fetchone.return_value = None

    with patch(
        f"{MODULE}.get_connection",
        return_value=connection,
    ):
        result = check_postgres_connection(settings)

    assert result is False
