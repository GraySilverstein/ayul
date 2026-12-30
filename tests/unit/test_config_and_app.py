"""Unit tests for configuration, FastAPI startup, liveness, and Celery config."""

from fastapi.testclient import TestClient

from ayul.api.main import create_app
from ayul.core.config import Settings
from ayul.workers.celery_app import celery_app, ping


def test_settings_defaults() -> None:
    settings = Settings()
    assert settings.app_name == "ayul"
    assert settings.api_port == 8000
    assert settings.database_url.startswith("postgresql+asyncpg://")


def test_app_startup_and_openapi() -> None:
    app = create_app()
    assert app.title == "AYUL API"
    client = TestClient(app)
    resp = client.get("/openapi.json")
    assert resp.status_code == 200
    schema = resp.json()
    assert "/health/live" in schema["paths"]
    assert "/health/ready" in schema["paths"]


def test_health_live_endpoint() -> None:
    app = create_app()
    client = TestClient(app)
    resp = client.get("/health/live")
    assert resp.status_code == 200
    assert resp.json() == {"status": "ok"}


def test_celery_worker_configuration() -> None:
    assert celery_app.main == "ayul"
    assert celery_app.conf.task_serializer == "json"
    assert celery_app.conf.enable_utc is True
    assert celery_app.conf.task_acks_late is True
    assert ping() == {"status": "ok"}
