import logging
import time

import httpx
import pytest

from app.config import settings
from app.core.logging import LogEvents
from app.main import app


@pytest.mark.integration
@pytest.mark.docker
async def test_live_health_ready_healthy_200_covers_all_components_and_queues() -> None:
    """Docker integration test: GET /health and GET /health/ready return 200 on live stack covering all 3 Celery queues."""
    async with httpx.AsyncClient(base_url="http://127.0.0.1:8000", timeout=10.0) as client:
        live = await client.get("/health")
        assert live.status_code == 200
        assert live.json() == {"status": "booted"}

        started = time.perf_counter()
        ready = await client.get("/health/ready")
        elapsed = time.perf_counter() - started

    assert ready.status_code == 200, ready.text
    assert elapsed < settings.READINESS_OVERALL_TIMEOUT_SECONDS
    data = ready.json()
    assert data["status"] == "ok"
    assert data["components"]["postgres"]["status"] == "ok"
    assert data["components"]["redis"]["status"] == "ok"
    assert data["components"]["celery"]["status"] == "ok"
    assert data["components"]["celery"]["workers_responding"] >= 1
    assert set(data["components"]["celery"]["queues_covered"]) == {
        "qualification",
        "dispatch",
        "maintenance",
    }
    for secret_fragment in (
        settings.DATABASE_URL,
        settings.REDIS_URL,
        "leadrelay_app_local",
        "leadrelay_owner_local",
    ):
        assert secret_fragment not in ready.text


@pytest.mark.integration
@pytest.mark.harness
async def test_synthetic_harness_unreachable_redis_returns_503_with_component_name(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Synthetic harness test (not a real outage): pointing REDIS_URL to an unreachable port causes /health/ready to return 503 naming redis."""
    caplog.set_level(logging.WARNING)
    monkeypatch.setattr(settings, "REDIS_URL", "redis://127.0.0.1:16379/0")
    monkeypatch.setattr(settings, "READINESS_REDIS_TIMEOUT_SECONDS", 0.5)
    monkeypatch.setattr(settings, "READINESS_OVERALL_TIMEOUT_SECONDS", 2.5)

    started = time.perf_counter()
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://testserver",
        timeout=5.0,
    ) as client:
        resp = await client.get("/health/ready")
        live = await client.get("/health")
    elapsed = time.perf_counter() - started

    assert live.status_code == 200
    assert resp.status_code == 503
    assert elapsed < 2.5
    body = resp.json()
    assert body["status"] == "degraded"
    assert body["components"]["postgres"]["status"] == "ok"
    assert body["components"]["redis"]["status"] == "failed"
    assert body["components"]["redis"]["reason"]
    assert "16379" not in resp.text
    assert any(
        getattr(rec, "event", None) == LogEvents.READINESS_CHECK_FAILED
        and getattr(rec, "component", None) == "redis"
        for rec in caplog.records
    )
