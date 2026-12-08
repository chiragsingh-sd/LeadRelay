"""Reproducible local benchmark for the webhook ingestion endpoint.

Run inside the api container:
    docker compose exec -T api python -m app.scripts.benchmark_webhook
"""

from __future__ import annotations

import asyncio
import json
import math
import os
import platform
import time
import uuid
from pathlib import Path

import httpx
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from app.config import settings
from app.core.security import compute_webhook_signature
from app.db.session import create_runtime_engine
from scripts.seed_tenants import SYNTHETIC_TENANTS, seed_tenants

_WARMUP_COUNT = 10
_SEQUENTIAL_COUNT = 100
_CONCURRENT_BURST_COUNT = 50
_TARGET_URL = "http://127.0.0.1:8000/v1/webhooks/tenant-a/leads"


def _resolve_owner_url() -> str:
    url = settings.DATABASE_OWNER_URL or settings.TEST_DATABASE_OWNER_URL
    if not url:
        raise SystemExit(
            "ERROR: DATABASE_OWNER_URL or TEST_DATABASE_OWNER_URL must be set to seed and clean up benchmark rows."
        )
    return url


def _percentile_ms(values: list[float], fraction: float) -> float:
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, math.ceil(fraction * len(ordered)) - 1))
    return ordered[idx]


def _read_ram_total_gb() -> str:
    meminfo = Path("/proc/meminfo")
    if meminfo.exists():
        for line in meminfo.read_text(encoding="utf-8").splitlines():
            if line.startswith("MemTotal:"):
                kb = int(line.split()[1])
                return f"{kb / (1024 * 1024):.2f} GiB"
    return "unknown"


def _inspect_db_pool_settings() -> str:
    engine = create_runtime_engine()
    pool = engine.pool
    pool_cls = pool.__class__.__name__
    size_fn = getattr(pool, "size", None)
    pool_size = size_fn() if callable(size_fn) else "n/a"
    max_overflow = getattr(pool, "_max_overflow", "n/a")
    timeout = getattr(pool, "_timeout", "n/a")
    engine.sync_engine.dispose()
    return (
        f"class={pool_cls}, pool_size={pool_size}, "
        f"max_overflow={max_overflow}, pool_timeout={timeout}s"
    )


async def _ensure_tenant_a(owner_url: str) -> tuple[uuid.UUID, str]:
    await seed_tenants(owner_url)
    fallback_secret = next(
        item["webhook_secret"]
        for item in SYNTHETIC_TENANTS
        if item["slug"] == "tenant-a"
    )
    engine = create_async_engine(owner_url, poolclass=NullPool)
    try:
        async with engine.connect() as conn:
            row = (
                await conn.execute(
                    text("SELECT id, webhook_secret FROM tenants WHERE slug = 'tenant-a'")
                )
            ).mappings().one()
            return uuid.UUID(str(row["id"])), str(row["webhook_secret"] or fallback_secret)
    finally:
        await engine.dispose()


async def _cleanup_benchmark_leads(owner_url: str, tenant_id: uuid.UUID) -> int:
    engine = create_async_engine(owner_url, poolclass=NullPool)
    try:
        async with engine.begin() as conn:
            result = await conn.execute(
                text(
                    "DELETE FROM leads "
                    "WHERE tenant_id = :tid AND external_lead_id LIKE 'bench-%'"
                ),
                {"tid": tenant_id},
            )
            return int(result.rowcount or 0)
    finally:
        await engine.dispose()


def _build_signed_request(
    *,
    secret: str,
    external_lead_id: str,
) -> tuple[bytes, dict[str, str]]:
    raw_body = json.dumps(
        {
            "external_lead_id": external_lead_id,
            "name": "Benchmark Lead",
            "company": "Bench Corp",
            "email": "bench-synthetic@example.invalid",
            "message": "Synthetic latency benchmark lead",
            "source_metadata": {"benchmark": True},
        },
        separators=(",", ":"),
    ).encode("utf-8")
    headers = {
        "Content-Type": "application/json",
        "X-LeadRelay-Signature": compute_webhook_signature(secret, raw_body),
        "X-Idempotency-Key": external_lead_id,
    }
    return raw_body, headers


async def _send_timed_request(
    client: httpx.AsyncClient,
    *,
    secret: str,
    external_lead_id: str,
) -> float:
    raw_body, headers = _build_signed_request(
        secret=secret, external_lead_id=external_lead_id
    )
    started = time.perf_counter()
    resp = await client.post(_TARGET_URL, content=raw_body, headers=headers)
    elapsed_ms = (time.perf_counter() - started) * 1000.0
    if resp.status_code not in (200, 202):
        raise RuntimeError(
            f"Unexpected webhook status {resp.status_code} during benchmark"
        )
    return elapsed_ms


def _print_latency_summary(label: str, samples_ms: list[float], wall_ms: float | None = None) -> None:
    p50 = _percentile_ms(samples_ms, 0.50)
    p95 = _percentile_ms(samples_ms, 0.95)
    p99 = _percentile_ms(samples_ms, 0.99)
    max_ms = max(samples_ms)
    extra = f", wall={wall_ms:.2f} ms" if wall_ms is not None else ""
    print(
        f"{label} (n={len(samples_ms)}): "
        f"p50={p50:.2f} ms, p95={p95:.2f} ms, p99={p99:.2f} ms, max={max_ms:.2f} ms{extra}"
    )


async def run_benchmark() -> None:
    owner_url = _resolve_owner_url()
    tenant_id, webhook_secret = await _ensure_tenant_a(owner_url)
    run_tag = uuid.uuid4().hex[:8]
    pool_info = _inspect_db_pool_settings()

    limits = httpx.Limits(max_connections=64, max_keepalive_connections=64)
    try:
        async with httpx.AsyncClient(timeout=15.0, limits=limits) as client:
            for idx in range(_WARMUP_COUNT):
                await _send_timed_request(
                    client,
                    secret=webhook_secret,
                    external_lead_id=f"bench-warmup-{run_tag}-{idx}",
                )

            sequential_ms: list[float] = []
            seq_wall_start = time.perf_counter()
            for idx in range(_SEQUENTIAL_COUNT):
                sequential_ms.append(
                    await _send_timed_request(
                        client,
                        secret=webhook_secret,
                        external_lead_id=f"bench-seq-{run_tag}-{idx}",
                    )
                )
            seq_wall_ms = (time.perf_counter() - seq_wall_start) * 1000.0

            burst_wall_start = time.perf_counter()
            burst_ms = list(
                await asyncio.gather(
                    *[
                        _send_timed_request(
                            client,
                            secret=webhook_secret,
                            external_lead_id=f"bench-burst-{run_tag}-{idx}",
                        )
                        for idx in range(_CONCURRENT_BURST_COUNT)
                    ]
                )
            )
            burst_wall_ms = (time.perf_counter() - burst_wall_start) * 1000.0
    finally:
        deleted_count = await _cleanup_benchmark_leads(owner_url, tenant_id)

    print("=== Webhook Ingestion Benchmark Environment ===")
    print(f"Target URL: {_TARGET_URL}")
    print(f"CPU count: {os.cpu_count()}")
    print(f"RAM total: {_read_ram_total_gb()}")
    print(f"OS: {platform.platform()}")
    print(f"Python: {platform.python_version()}")
    print(f"DB pool: {pool_info}")
    print("=== Webhook Ingestion Benchmark Results ===")
    _print_latency_summary("Sequential", sequential_ms, wall_ms=seq_wall_ms)
    _print_latency_summary("Concurrent burst", burst_ms, wall_ms=burst_wall_ms)
    print(f"Cleaned up bench-* leads: {deleted_count}")


def main() -> None:
    asyncio.run(run_benchmark())


if __name__ == "__main__":
    main()
