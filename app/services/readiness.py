import asyncio
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
import logging
import time
from typing import Any

import redis.asyncio as aioredis
from sqlalchemy import text

from app.celery_app import celery_app
from app.config import settings
from app.core.logging import LogEvents, log_event
from app.db.session import system_session

logger = logging.getLogger(__name__)

REQUIRED_CELERY_QUEUES: tuple[str, ...] = ("qualification", "dispatch", "maintenance")


class WorkerUnavailableError(RuntimeError):
    """Raised when no Celery worker responds to a bounded control ping."""


class MissingWorkerQueuesError(RuntimeError):
    """Raised when live Celery workers do not cover all required queues."""


def _elapsed_ms(started: float) -> int:
    return max(0, int((time.monotonic() - started) * 1000))


async def _default_postgres_probe() -> None:
    """Execute a real SELECT 1 query as the runtime app role inside system_session."""
    async with system_session() as session:
        result = (await session.execute(text("SELECT 1"))).scalar_one()
        if int(result) != 1:
            raise RuntimeError("Unexpected SELECT 1 response")


async def _default_redis_probe(redis_url: str, timeout_seconds: float) -> None:
    """Ping Redis cleanly within bounded socket and wait timeouts."""
    client = aioredis.from_url(
        redis_url,
        socket_connect_timeout=timeout_seconds,
        socket_timeout=timeout_seconds,
    )
    try:
        pong = await client.ping()
        if not pong:
            raise RuntimeError("Redis ping returned falsy")
    finally:
        await client.aclose()


def _default_celery_inspect_probe(timeout_seconds: float) -> tuple[int, list[str]]:
    """Run synchronous Celery worker ping + active_queues concurrently off the event loop."""
    # Celery broadcast inspect waits the full inspect timeout for replies, so run
    # ping and active_queues concurrently well within the outer wait_for budget.
    inspect_wait = max(0.2, min(1.0, float(timeout_seconds) * 0.6))
    pool = ThreadPoolExecutor(max_workers=2)
    try:
        ping_future = pool.submit(
            lambda: celery_app.control.inspect(timeout=inspect_wait).ping()
        )
        queues_future = pool.submit(
            lambda: celery_app.control.inspect(timeout=inspect_wait).active_queues()
        )
        ping_reply = ping_future.result(timeout=float(timeout_seconds))
        queues_reply = queues_future.result(timeout=float(timeout_seconds))
    finally:
        pool.shutdown(wait=False)

    if not isinstance(ping_reply, dict) or not ping_reply:
        raise WorkerUnavailableError("No responsive Celery worker")

    responsive_workers = [
        name
        for name, payload in ping_reply.items()
        if isinstance(payload, dict) and payload.get("ok") == "pong"
    ]
    if not responsive_workers:
        raise WorkerUnavailableError("Celery worker ping missing pong acknowledgement")

    covered_queues: set[str] = set()
    if isinstance(queues_reply, dict):
        for worker_name in responsive_workers:
            entries = queues_reply.get(worker_name)
            if isinstance(entries, list):
                for entry in entries:
                    if isinstance(entry, dict) and isinstance(entry.get("name"), str):
                        covered_queues.add(entry["name"])

    ordered_covered = [q for q in REQUIRED_CELERY_QUEUES if q in covered_queues]
    missing = [q for q in REQUIRED_CELERY_QUEUES if q not in covered_queues]
    if missing:
        raise MissingWorkerQueuesError("Required Celery queues are not covered")

    return len(responsive_workers), ordered_covered


async def check_postgres(
    *,
    timeout_seconds: float,
    probe: Callable[[], Any] | None = None,
) -> dict[str, Any]:
    """Verify PostgreSQL connectivity via a real app-role query bounded by timeout_seconds."""
    started = time.monotonic()
    probe_fn = probe or _default_postgres_probe
    try:
        await asyncio.wait_for(probe_fn(), timeout=timeout_seconds)
        return {"status": "ok", "latency_ms": _elapsed_ms(started)}
    except Exception as exc:
        return {
            "status": "failed",
            "reason": type(exc).__name__,
            "latency_ms": _elapsed_ms(started),
        }


async def check_redis(
    *,
    redis_url: str,
    timeout_seconds: float,
    probe: Callable[[str, float], Any] | None = None,
) -> dict[str, Any]:
    """Verify Redis connectivity via PING bounded by timeout_seconds."""
    started = time.monotonic()
    probe_fn = probe or _default_redis_probe
    try:
        await asyncio.wait_for(
            probe_fn(redis_url, timeout_seconds),
            timeout=timeout_seconds,
        )
        return {"status": "ok", "latency_ms": _elapsed_ms(started)}
    except Exception as exc:
        return {
            "status": "failed",
            "reason": type(exc).__name__,
            "latency_ms": _elapsed_ms(started),
        }


async def check_celery(
    *,
    timeout_seconds: float,
    sync_probe: Callable[[float], tuple[int, list[str]]] | None = None,
) -> dict[str, Any]:
    """Verify responsive Celery worker and required queues off the asyncio event loop."""
    started = time.monotonic()
    probe_fn = sync_probe or _default_celery_inspect_probe
    try:
        workers_responding, queues_covered = await asyncio.wait_for(
            asyncio.to_thread(probe_fn, timeout_seconds),
            timeout=timeout_seconds,
        )
        return {
            "status": "ok",
            "latency_ms": _elapsed_ms(started),
            "workers_responding": int(workers_responding),
            "queues_covered": list(queues_covered),
        }
    except Exception as exc:
        return {
            "status": "failed",
            "reason": type(exc).__name__,
            "latency_ms": _elapsed_ms(started),
            "workers_responding": 0,
            "queues_covered": [],
        }


async def evaluate_readiness(
    *,
    redis_url: str | None = None,
    db_timeout_seconds: float | None = None,
    redis_timeout_seconds: float | None = None,
    celery_timeout_seconds: float | None = None,
    overall_timeout_seconds: float | None = None,
    postgres_probe: Callable[[], Any] | None = None,
    redis_probe: Callable[[str, float], Any] | None = None,
    celery_sync_probe: Callable[[float], tuple[int, list[str]]] | None = None,
) -> tuple[bool, dict[str, Any]]:
    """Run all readiness checks concurrently under per-component and overall timeouts."""
    started = time.monotonic()
    resolved_redis_url = redis_url or settings.REDIS_URL
    db_t = (
        float(settings.READINESS_DB_TIMEOUT_SECONDS)
        if db_timeout_seconds is None
        else float(db_timeout_seconds)
    )
    redis_t = (
        float(settings.READINESS_REDIS_TIMEOUT_SECONDS)
        if redis_timeout_seconds is None
        else float(redis_timeout_seconds)
    )
    celery_t = (
        float(settings.READINESS_CELERY_TIMEOUT_SECONDS)
        if celery_timeout_seconds is None
        else float(celery_timeout_seconds)
    )
    overall_t = (
        float(settings.READINESS_OVERALL_TIMEOUT_SECONDS)
        if overall_timeout_seconds is None
        else float(overall_timeout_seconds)
    )

    try:
        postgres_res, redis_res, celery_res = await asyncio.wait_for(
            asyncio.gather(
                check_postgres(timeout_seconds=db_t, probe=postgres_probe),
                check_redis(
                    redis_url=resolved_redis_url,
                    timeout_seconds=redis_t,
                    probe=redis_probe,
                ),
                check_celery(
                    timeout_seconds=celery_t,
                    sync_probe=celery_sync_probe,
                ),
            ),
            timeout=overall_t,
        )
    except TimeoutError:
        postgres_res = {
            "status": "failed",
            "reason": "TimeoutError",
            "latency_ms": _elapsed_ms(started),
        }
        redis_res = {
            "status": "failed",
            "reason": "TimeoutError",
            "latency_ms": _elapsed_ms(started),
        }
        celery_res = {
            "status": "failed",
            "reason": "TimeoutError",
            "latency_ms": _elapsed_ms(started),
            "workers_responding": 0,
            "queues_covered": [],
        }

    components: dict[str, dict[str, Any]] = {
        "postgres": postgres_res,
        "redis": redis_res,
        "celery": celery_res,
    }
    is_ready = all(comp.get("status") == "ok" for comp in components.values())

    if not is_ready:
        failing = {
            name: str(comp.get("reason") or "UnknownError")
            for name, comp in components.items()
            if comp.get("status") != "ok"
        }
        for comp_name, err_cls in failing.items():
            log_event(
                logger,
                logging.WARNING,
                LogEvents.READINESS_CHECK_FAILED,
                component=comp_name,
                error_class=err_cls,
            )

    payload = {
        "status": "ok" if is_ready else "degraded",
        "total_latency_ms": _elapsed_ms(started),
        "components": components,
    }
    return is_ready, payload
