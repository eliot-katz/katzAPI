from unittest.mock import patch

import psycopg
from botocore.exceptions import EndpointConnectionError
from fastapi.testclient import TestClient

from services.api.app.main import app

client = TestClient(app)

MODULE = "services.api.app.routers.health"


def test_readiness_success():
    with (
        patch(
            f"{MODULE}.check_postgres_connection",
            return_value=True,
        ),
        patch(
            f"{MODULE}.check_s3_connection",
            return_value=True,
        ),
    ):
        response = client.get("/ready")

    assert response.status_code == 200
    assert response.json() == {
        "status": "ready",
        "checks": {
            "postgres": True,
            "object_storage": True,
        },
    }


def test_readiness_object_storage_connection_error():
    with (
        patch(
            f"{MODULE}.check_postgres_connection",
            return_value=True,
        ),
        patch(
            f"{MODULE}.check_s3_connection",
            side_effect=EndpointConnectionError(endpoint_url="http://minio:9000"),
        ),
    ):
        response = client.get("/ready")

    assert response.status_code == 503
    assert response.json() == {
        "status": "unavailable",
        "checks": {
            "postgres": True,
            "object_storage": False,
        },
    }


def test_readiness_postgres_unavailable():
    with (
        patch(
            f"{MODULE}.check_postgres_connection",
            side_effect=psycopg.OperationalError("Unavailable"),
        ),
        patch(
            f"{MODULE}.check_s3_connection",
            return_value=True,
        ),
    ):
        response = client.get("/ready")

    assert response.status_code == 503
    assert response.json()["checks"]["postgres"] is False
    assert response.json()["checks"]["object_storage"] is True


def test_readiness_object_storage_unavailable():
    with (
        patch(
            f"{MODULE}.check_postgres_connection",
            return_value=True,
        ),
        patch(
            f"{MODULE}.check_s3_connection",
            return_value=False,
        ),
    ):
        response = client.get("/ready")

    assert response.status_code == 503
    assert response.json()["checks"]["object_storage"] is False


def test_readiness_all_services_unavailable():
    with (
        patch(
            f"{MODULE}.check_postgres_connection",
            return_value=False,
        ),
        patch(
            f"{MODULE}.check_s3_connection",
            return_value=False,
        ),
    ):
        response = client.get("/ready")

    assert response.status_code == 503
    assert response.json()["status"] == "unavailable"
