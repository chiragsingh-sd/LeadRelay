import pytest

from app.celery_app import celery_app
from app.config import Settings
from app.main import app


@pytest.mark.unit
def test_settings_load() -> None:
    """Unit test: verify typed Settings loads safe local defaults and invariants."""
    loaded = Settings(_env_file=None)
    assert loaded.DATABASE_URL.startswith("postgresql+asyncpg://leadrelay_app:")
    assert loaded.DATABASE_OWNER_URL is None
    assert loaded.OPENAI_API_KEY is None
    assert loaded.CRM_LEASE_SECONDS > loaded.DISPATCH_HARD_TIME_LIMIT_SECONDS
    assert loaded.QUALIFY_LEASE_SECONDS > loaded.QUALIFY_HARD_TIME_LIMIT_SECONDS


@pytest.mark.unit
def test_app_imports() -> None:
    """Unit test: verify FastAPI app and JSON-only Celery app import cleanly."""
    routes = {route.path for route in app.routes}
    assert "/health" in routes
    assert celery_app.conf.task_serializer == "json"
    assert celery_app.conf.accept_content == ["json"]
    assert celery_app.conf.result_serializer == "json"
