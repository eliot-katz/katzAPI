from fastapi.testclient import TestClient

from services.api.app.main import app

client = TestClient(app)


def test_root():
    response = client.get("/")

    assert response.status_code == 200
    assert response.json()["name"] == "IndustriaScope"


def test_health():
    response = client.get("/health")

    assert response.status_code == 200
    assert response.json()["status"] == "healthy"


def test_unknown_endpoint():
    response = client.get("/unknown")

    assert response.status_code == 404


def test_invalid_http_method():
    response = client.post("/health")

    assert response.status_code == 405


def test_openapi_schema():
    response = client.get("/openapi.json")

    assert response.status_code == 200
    assert "/health" in response.json()["paths"]
