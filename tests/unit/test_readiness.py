import asyncio
from contextlib import asynccontextmanager
import json
import logging
import time
from typing import Any

import httpx
import pytest

from app.config import settings
from app.core.logging import LogEvents
from app.main import app
from app.services import readiness


@pytest.mark.unit
async def test_readiness_checkers_success_timeout_and_exception(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Unit test: postgres, redis, and celery checkers handle real query/ping/queue checks, per-check timeouts, and secret-free error reasons."""
    executed_sql: list[str] = []

    class _FakeScalarResult:
        def __init__(self, val: int) -> None:
            self._val = val

        def scalar_one(self) -> int:
            return self._val

    class _FakeSession:
        async def execute(self, stmt: Any) -> _FakeScalarResult:
            executed_sql.append(str(stmt))
            return _FakeScalarResult(1)

    @asynccontextmanager
    async def _fake_sys_session():
        yield _FakeSession()

    monkeypatch.setattr(readiness, "system_session", _fake_sys_session)
    pg_ok = await readiness.check_postgres(timeout_seconds=0.5)
    assert pg_ok["status"] == "ok"
    assert executed_sql == ["SELECT 1"]

    class _FakeRedis:
        async def ping(self) -> bool:
            return True

        async def aclose(self) -> None:
            return None

    monkeypatch.setattr(readiness.aioredis, "from_url", lambda *a, **kw: _FakeRedis())
    redis_ok = await readiness.check_redis(redis_url="redis://fake:6379/0", timeout_seconds=0.5)
    assert redis_ok["status"] == "ok"

    class _FakeInspect:
        def __init__(self, *, ping_reply: Any, queues_reply: Any) -> None:
            self._ping = ping_reply
            self._queues = queues_reply

        def ping(self) -> Any:
            return self._ping

        def active_queues(self) -> Any:
            return self._queues

    class _FakeControl:
        def __init__(self, inspect_obj: _FakeInspect) -> None:
            self._inspect = inspect_obj

        def inspect(self, timeout: float = 1.0) -> _FakeInspect:
            return self._inspect

    monkeypatch.setattr(
        readiness.celery_app,
        "control",
        _FakeControl(
            _FakeInspect(
                ping_reply={"celery@w1": {"ok": "pong"}},
                queues_reply={
                    "celery@w1": [
                        {"name": "qualification"},
                        {"name": "dispatch"},
                        {"name": "maintenance"},
                    ]
                },
            )
        ),
    )
    cel_ok = await readiness.check_celery(timeout_seconds=0.5)
    assert cel_ok["status"] == "ok"
    assert cel_ok["workers_responding"] == 1
    assert cel_ok["queues_covered"] == ["qualification", "dispatch", "maintenance"]

    # Missing worker reply -> WorkerUnavailableError
    monkeypatch.setattr(
        readiness.celery_app,
        "control",
        _FakeControl(_FakeInspect(ping_reply={}, queues_reply={})),
    )
    cel_down = await readiness.check_celery(timeout_seconds=0.5)
    assert cel_down["status"] == "failed"
    assert cel_down["reason"] == "WorkerUnavailableError"

    # Worker missing required queues -> MissingWorkerQueuesError
    monkeypatch.setattr(
        readiness.celery_app,
        "control",
        _FakeControl(
            _FakeInspect(
                ping_reply={"celery@w1": {"ok": "pong"}},
                queues_reply={"celery@w1": [{"name": "qualification"}]},
            )
        ),
    )
    cel_missing_q = await readiness.check_celery(timeout_seconds=0.5)
    assert cel_missing_q["status"] == "failed"
    assert cel_missing_q["reason"] == "MissingWorkerQueuesError"

    # Per-check timeout tests (each sleeps 0.35s under a 0.05s per-check timeout with 2.0s overall budget)
    async def _slow_pg() -> None:
        await asyncio.sleep(0.35)

    async def _slow_redis(_url: str, _t: float) -> None:
        await asyncio.sleep(0.35)

    def _slow_celery(_t: float) -> tuple[int, list[str]]:
        time.sleep(0.35)
        return 1, ["qualification", "dispatch", "maintenance"]

    ok_timeout, timeout_payload = await readiness.evaluate_readiness(
        db_timeout_seconds=0.05,
        redis_timeout_seconds=0.05,
        celery_timeout_seconds=0.05,
        overall_timeout_seconds=2.0,
        postgres_probe=_slow_pg,
        redis_probe=_slow_redis,
        celery_sync_probe=_slow_celery,
    )
    assert ok_timeout is False
    for name in ("postgres", "redis", "celery"):
        assert timeout_payload["components"][name]["status"] == "failed"
        assert timeout_payload["components"][name]["reason"] == "TimeoutError"

    # Exception message containing sensitive URL/password must never appear in reason or response
    secret_msg = "failed postgresql+asyncpg://leadrelay_owner:supersecret@db.internal:5432/leadrelay"

    async def _err_pg() -> None:
        raise ConnectionRefusedError(secret_msg)

    pg_err = await readiness.check_postgres(timeout_seconds=0.5, probe=_err_pg)
    assert pg_err["status"] == "failed"
    assert pg_err["reason"] == "ConnectionRefusedError"
    assert "supersecret" not in json.dumps(pg_err)
    assert "db.internal" not in json.dumps(pg_err)


@pytest.mark.unit
async def test_health_ready_503_on_any_failure_never_leaks_urls_and_logs_only_failures(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Unit test: /health/ready returns 200 only when all checks pass, 503 on any failure, zero secrets in JSON, and logs only failures."""
    caplog.set_level(logging.INFO)

    async def _ok_pg() -> None:
        return None

    async def _ok_redis(_url: str, _t: float) -> None:
        return None

    def _ok_celery(_t: float) -> tuple[int, list[str]]:
        return 2, ["qualification", "dispatch", "maintenance"]

    monkeypatch.setattr(readiness, "_default_postgres_probe", _ok_pg)
    monkeypatch.setattr(readiness, "_default_redis_probe", _ok_redis)
    monkeypatch.setattr(readiness, "_default_celery_inspect_probe", _ok_celery)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://testserver",
    ) as client:
        healthy = await client.get("/health/ready")

    assert healthy.status_code == 200
    body_ok = healthy.json()
    assert body_ok["status"] == "ok"
    assert body_ok["components"]["postgres"]["status"] == "ok"
    assert body_ok["components"]["redis"]["status"] == "ok"
    assert body_ok["components"]["celery"]["queues_covered"] == [
        "qualification",
        "dispatch",
        "maintenance",
    ]
    assert not any(
        getattr(rec, "event", None) == LogEvents.READINESS_CHECK_FAILED
        for rec in caplog.records
    )

    # Single component failing (Redis raises ConnectionError with URL in exc text) -> 503 + event logged once
    caplog.clear()

    async def _fail_redis(_url: str, _t: float) -> None:
        raise ConnectionError(f"Cannot reach {settings.REDIS_URL} or {settings.DATABASE_URL}")

    monkeypatch.setattr(readiness, "_default_redis_probe", _fail_redis)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://testserver",
    ) as client:
        degraded = await client.get("/health/ready")

    assert degraded.status_code == 503
    raw_text = degraded.text
    for forbidden in (
        settings.DATABASE_URL,
        settings.REDIS_URL,
        "leadrelay_app_local",
        "leadrelay_owner_local",
        "postgresql",
        "redis://",
        "postgres:5432",
        "redis:6379",
    ):
        assert forbidden not in raw_text

    body_deg = degraded.json()
    assert body_deg["status"] == "degraded"
    assert body_deg["components"]["postgres"]["status"] == "ok"
    assert body_deg["components"]["redis"]["status"] == "failed"
    assert body_deg["components"]["redis"]["reason"] == "ConnectionError"
    assert body_deg["components"]["celery"]["status"] == "ok"
    assert any(
        getattr(rec, "event", None) == LogEvents.READINESS_CHECK_FAILED
        and getattr(rec, "component", None) == "redis"
        for rec in caplog.records
    )


@pytest.mark.unit
async def test_health_ready_celery_ping_does_not_block_event_loop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Unit test: while a slow Celery inspect ping runs in thread executor, GET /health returns promptly."""
    async def _ok_pg() -> None:
        return None

    async def _ok_redis(_url: str, _t: float) -> None:
        return None

    def _slow_sync_celery(_t: float) -> tuple[int, list[str]]:
        time.sleep(0.4)
        return 1, ["qualification", "dispatch", "maintenance"]

    monkeypatch.setattr(readiness, "_default_postgres_probe", _ok_pg)
    monkeypatch.setattr(readiness, "_default_redis_probe", _ok_redis)
    monkeypatch.setattr(readiness, "_default_celery_inspect_probe", _slow_sync_celery)
    monkeypatch.setattr(settings, "READINESS_CELERY_TIMEOUT_SECONDS", 1.0)
    monkeypatch.setattr(settings, "READINESS_OVERALL_TIMEOUT_SECONDS", 2.0)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://testserver",
    ) as client:
        ready_task = asyncio.create_task(client.get("/health/ready"))
        await asyncio.sleep(0.05)

        t0 = time.perf_counter()
        live_resp = await client.get("/health")
        live_elapsed = time.perf_counter() - t0

        ready_resp = await ready_task

    assert live_resp.status_code == 200
    assert live_resp.json() == {"status": "booted"}
    assert live_elapsed < 0.15, f"GET /health was blocked by Celery inspect: {live_elapsed:.3f}s"
    assert ready_resp.status_code == 200
