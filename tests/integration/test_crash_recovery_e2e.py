import asyncio
import hashlib
import hmac
import json
import time
import uuid
from collections.abc import AsyncIterator
from datetime import datetime, timedelta, timezone
from typing import Any
from weakref import WeakKeyDictionary

import httpx
import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from sqlalchemy.pool import NullPool

from app.config import settings
from app.main import app
from app.services import webhook_ingestion
from app.tasks.maintenance import reconcile_stale_work
from app.tasks.qualify import compute_delivery_id

_ENGINE_TENANTS: WeakKeyDictionary[AsyncEngine, list[uuid.UUID]] = WeakKeyDictionary()


def _owner_url() -> str:
    url = settings.TEST_DATABASE_OWNER_URL
    assert url, "TEST_DATABASE_OWNER_URL must be set for integration tests"
    return url


def _mock_llm_stats_url() -> str:
    base = settings.MOCK_LLM_URL.rsplit("/", 1)[0]
    return f"{base}/stats"


def _mock_crm_stats_url() -> str:
    base = settings.MOCK_CRM_URL.rsplit("/", 1)[0]
    return f"{base}/stats"


async def _get_llm_lead_calls(lead_id: uuid.UUID) -> int:
    async with httpx.AsyncClient(timeout=5.0) as client:
        resp = await client.get(_mock_llm_stats_url())
        assert resp.status_code == 200
        return int(resp.json().get("per_lead_counts", {}).get(str(lead_id), 0))


async def _get_crm_stats() -> dict[str, int]:
    async with httpx.AsyncClient(timeout=5.0) as client:
        resp = await client.get(_mock_crm_stats_url())
        assert resp.status_code == 200
        return resp.json()


async def _prime_mock_crm(delivery_id: uuid.UUID, times: int) -> None:
    """Prime /mock-crm/leads for a specific delivery_id (503 on calls 1-2, 200 on 3)."""
    async with httpx.AsyncClient(timeout=5.0) as client:
        for _ in range(times):
            resp = await client.post(
                settings.MOCK_CRM_URL,
                json={"primed": True},
                headers={"X-Delivery-ID": str(delivery_id)},
            )
            assert resp.status_code in (503, 200)


def _sign_webhook(secret: str, raw_body: bytes, *, corr_id: str, idem_key: str) -> dict[str, str]:
    sig = hmac.new(secret.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()
    return {
        "Content-Type": "application/json",
        "X-LeadRelay-Signature": sig,
        "X-Idempotency-Key": idem_key,
        "X-Correlation-ID": corr_id,
    }


async def _create_tenant(
    engine: AsyncEngine,
    *,
    label: str = "e2e",
) -> tuple[uuid.UUID, str, str, str]:
    tenant_id = uuid.uuid4()
    slug = f"{label}-{tenant_id.hex[:8]}"
    secret = f"whsec_{label}_{tenant_id.hex[:10]}"
    api_key = f"key_{label}_{tenant_id.hex[:12]}"
    api_hash = hashlib.sha256(api_key.encode("utf-8")).hexdigest()

    async with engine.begin() as conn:
        await conn.execute(
            text(
                """
                INSERT INTO tenants (
                    id, slug, name, webhook_secret, crm_webhook_url, api_key_hash, is_active
                )
                VALUES (
                    :id, :slug, :name, :whsec, :crm_url, :api_hash, true
                )
                """
            ),
            {
                "id": tenant_id,
                "slug": slug,
                "name": f"Crash Recovery Tenant {label}",
                "whsec": secret,
                "crm_url": "http://mock_upstreams:8001/mock-crm/leads",
                "api_hash": api_hash,
            },
        )
    _ENGINE_TENANTS.setdefault(engine, []).append(tenant_id)
    return tenant_id, slug, secret, api_key


async def _poll_lead_terminal(
    engine: AsyncEngine,
    *,
    lead_id: uuid.UUID,
    expected_statuses: set[str],
    timeout_seconds: float = 25.0,
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_seconds
    last_row: dict[str, Any] | None = None
    while time.monotonic() < deadline:
        async with engine.connect() as conn:
            row = (
                await conn.execute(
                    text("SELECT * FROM leads WHERE id = :lid"),
                    {"lid": lead_id},
                )
            ).mappings().one_or_none()
        if row is not None:
            last_row = dict(row)
            if str(last_row["status"]) in expected_statuses:
                return last_row
        await asyncio.sleep(0.1)
    raise AssertionError(
        f"Timed out waiting for lead {lead_id} in {expected_statuses}; last={last_row}"
    )


async def _trigger_reconcile_on_worker() -> dict[str, Any]:
    async_res = reconcile_stale_work.apply_async(ignore_result=False)
    out = await asyncio.to_thread(async_res.get, timeout=15)
    assert async_res.state == "SUCCESS"
    assert out["status"] == "ok"
    assert out["observed_tenant_id"] == ""
    return out


@pytest.fixture
async def e2e_owner_engine() -> AsyncIterator[AsyncEngine]:
    engine = create_async_engine(_owner_url(), poolclass=NullPool)
    _ENGINE_TENANTS[engine] = []
    try:
        yield engine
    finally:
        for tid in _ENGINE_TENANTS.pop(engine, []):
            for attempt in range(6):
                try:
                    async with engine.begin() as conn:
                        await conn.execute(
                            text("DELETE FROM tenants WHERE id = :id"), {"id": tid}
                        )
                    break
                except Exception as exc:
                    if "deadlock detected" in str(exc).lower() and attempt < 5:
                        await asyncio.sleep(0.05)
                        continue
                    raise
        await engine.dispose()


@pytest.mark.integration
@pytest.mark.docker
@pytest.mark.harness
async def test_e2e_webhook_through_qualify_and_crm_dispatch_to_dispatched(
    e2e_owner_engine: AsyncEngine,
) -> None:
    """Full live E2E: HTTP POST webhook -> qualify worker -> mock CRM 503x2->200 -> GET lead detail."""
    tenant_id, slug, secret, api_key = await _create_tenant(e2e_owner_engine, label="full")
    corr_id = f"corr-e2e-full-{uuid.uuid4().hex[:8]}"
    ext_id = f"ext-e2e-full-{uuid.uuid4().hex[:8]}"
    raw_body = json.dumps(
        {
            "external_lead_id": ext_id,
            "name": "E2E Prospect",
            "company": "Relay Enterprise",
            "email": "e2e@example.com",
            "message": "Need pricing urgently TRIGGER_HOT",
            "source_metadata": {"campaign": "stage11_e2e"},
        }
    ).encode("utf-8")
    headers = _sign_webhook(
        secret, raw_body, corr_id=corr_id, idem_key=f"idem-{ext_id}"
    )

    async with httpx.AsyncClient(base_url="http://127.0.0.1:8000", timeout=15.0) as client:
        post_resp = await client.post(
            f"/v1/webhooks/{slug}/leads",
            content=raw_body,
            headers=headers,
        )
        assert post_resp.status_code == 202
        lead_id = uuid.UUID(post_resp.json()["lead_id"])

        await _poll_lead_terminal(
            e2e_owner_engine, lead_id=lead_id, expected_statuses={"DISPATCHED"}
        )

        get_resp = await client.get(
            f"/v1/leads/{lead_id}",
            headers={"X-API-Key": api_key},
        )
        assert get_resp.status_code == 200
        detail = get_resp.json()

    assert detail["status"] == "DISPATCHED"
    assert detail["correlation_id"] == corr_id
    assert detail["qualification"]["score"] == 92
    assert detail["qualification"]["tier"] == "HOT"
    assert detail["qualification"]["attempts_used"] == 1

    expected_delivery_id = str(compute_delivery_id(tenant_id, lead_id, "LEAD_QUALIFIED", 1))
    assert detail["outbox"]["status"] == "DELIVERED"
    assert detail["outbox"]["delivery_id"] == expected_delivery_id
    assert detail["outbox"]["attempt_count"] == 3
    assert detail["outbox"]["last_http_status"] == 200

    async with e2e_owner_engine.connect() as conn:
        attempts = (
            await conn.execute(
                text(
                    """
                    SELECT attempt_number, http_status
                    FROM delivery_attempts da
                    JOIN outbox_events oe ON oe.id = da.outbox_event_id
                    WHERE oe.lead_id = :lid
                    ORDER BY attempt_number ASC
                    """
                ),
                {"lid": lead_id},
            )
        ).mappings().all()
    assert [(int(r["attempt_number"]), int(r["http_status"])) for r in attempts] == [
        (1, 503),
        (2, 503),
        (3, 200),
    ]
    assert await _get_llm_lead_calls(lead_id) == 1


@pytest.mark.integration
@pytest.mark.docker
@pytest.mark.harness
async def test_crash_point_p1_broker_down_ingest_recovered_by_reconcile(
    e2e_owner_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Crash Point P1: webhook commits INGESTED while broker fails; reconcile drives to DISPATCHED."""
    tenant_id, slug, secret, _ = await _create_tenant(e2e_owner_engine, label="p1")

    def _broker_outage(tid: uuid.UUID, lid: uuid.UUID, corr: str) -> None:
        raise ConnectionError("Simulated broker outage during P1 webhook ingest")

    monkeypatch.setattr(webhook_ingestion, "_publish_qualification_task", _broker_outage)

    ext_id = f"ext-p1-{uuid.uuid4().hex[:8]}"
    corr_id = f"corr-p1-{uuid.uuid4().hex[:8]}"
    raw_body = json.dumps(
        {
            "external_lead_id": ext_id,
            "name": "Crash P1 Lead",
            "company": "BrokerDown LLC",
            "email": "p1@example.com",
            "message": "Evaluate enterprise rollout TRIGGER_WARM",
        }
    ).encode("utf-8")
    headers = _sign_webhook(
        secret, raw_body, corr_id=corr_id, idem_key=f"idem-{ext_id}"
    )

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        resp = await client.post(
            f"/v1/webhooks/{slug}/leads",
            content=raw_body,
            headers=headers,
        )
        assert resp.status_code == 202
        lead_id = uuid.UUID(resp.json()["lead_id"])

    monkeypatch.undo()

    # Age lead past STALE_INGESTED_SECONDS so Beat reconciler treats it as stranded
    stale_created_at = datetime.now(timezone.utc) - timedelta(
        seconds=settings.STALE_INGESTED_SECONDS + 30
    )
    async with e2e_owner_engine.begin() as conn:
        await conn.execute(
            text("UPDATE leads SET created_at = :ts WHERE id = :lid"),
            {"ts": stale_created_at, "lid": lead_id},
        )

    sweep = await _trigger_reconcile_on_worker()
    assert sweep["enqueued_qualify"] >= 1

    final_lead = await _poll_lead_terminal(
        e2e_owner_engine, lead_id=lead_id, expected_statuses={"DISPATCHED"}
    )
    assert final_lead["status"] == "DISPATCHED"
    assert int(final_lead["qualify_attempts"]) == 1
    assert await _get_llm_lead_calls(lead_id) == 1


@pytest.mark.integration
@pytest.mark.docker
@pytest.mark.harness
async def test_crash_point_p2_expired_lease_reclaimed_and_exhausted_dead_lettered(
    e2e_owner_engine: AsyncEngine,
) -> None:
    """Crash Point P2: expired INGESTED lease reclaims to DISPATCHED; exhausted moves FAILED_PERMANENT."""
    tenant_id, _, _, _ = await _create_tenant(e2e_owner_engine, label="p2")
    recoverable_id = uuid.uuid4()
    exhausted_id = uuid.uuid4()
    stale_created = datetime.now(timezone.utc) - timedelta(
        seconds=settings.STALE_INGESTED_SECONDS + 60
    )
    expired_lease = datetime.now(timezone.utc) - timedelta(seconds=15)

    async with e2e_owner_engine.begin() as conn:
        await conn.execute(
            text(
                """
                INSERT INTO leads (
                    id, tenant_id, external_lead_id, name, company, email, message,
                    status, qualify_attempts, qualify_lease_expires_at, correlation_id, created_at
                )
                VALUES (
                    :lid, :tid, :ext, 'Recoverable P2', 'P2Co', 'p2a@example.com',
                    'Recover me TRIGGER_HOT', 'INGESTED', 1, :lease_exp, :corr, :created_at
                )
                """
            ),
            {
                "lid": recoverable_id,
                "tid": tenant_id,
                "ext": f"ext-p2-rec-{recoverable_id.hex[:8]}",
                "lease_exp": expired_lease,
                "corr": f"corr-p2-rec-{recoverable_id.hex[:8]}",
                "created_at": stale_created,
            },
        )
        await conn.execute(
            text(
                """
                INSERT INTO leads (
                    id, tenant_id, external_lead_id, name, company, email, message,
                    status, qualify_attempts, qualify_lease_expires_at, correlation_id, created_at
                )
                VALUES (
                    :lid, :tid, :ext, 'Exhausted P2', 'P2Co', 'p2b@example.com',
                    'Never call LLM', 'INGESTED', :max_att, :lease_exp, :corr, :created_at
                )
                """
            ),
            {
                "lid": exhausted_id,
                "tid": tenant_id,
                "ext": f"ext-p2-exh-{exhausted_id.hex[:8]}",
                "max_att": settings.MAX_QUALIFY_ATTEMPTS,
                "lease_exp": expired_lease,
                "corr": f"corr-p2-exh-{exhausted_id.hex[:8]}",
                "created_at": stale_created,
            },
        )

    sweep = await _trigger_reconcile_on_worker()
    assert sweep["enqueued_qualify"] >= 2

    rec_row = await _poll_lead_terminal(
        e2e_owner_engine, lead_id=recoverable_id, expected_statuses={"DISPATCHED"}
    )
    assert int(rec_row["qualify_attempts"]) == 2
    assert rec_row["qualify_lease_expires_at"] is None
    assert await _get_llm_lead_calls(recoverable_id) == 1

    exh_row = await _poll_lead_terminal(
        e2e_owner_engine, lead_id=exhausted_id, expected_statuses={"FAILED_PERMANENT"}
    )
    assert exh_row["qualify_lease_expires_at"] is None
    assert int(exh_row["qualify_attempts"]) == settings.MAX_QUALIFY_ATTEMPTS
    assert await _get_llm_lead_calls(exhausted_id) == 0

    async with e2e_owner_engine.connect() as conn:
        dlqs = (
            await conn.execute(
                text("SELECT * FROM qualification_dead_letters WHERE lead_id = :lid"),
                {"lid": exhausted_id},
            )
        ).mappings().all()
    assert len(dlqs) == 1
    assert dlqs[0]["error_class"] == "QualifyAttemptsExhausted"


@pytest.mark.integration
@pytest.mark.docker
@pytest.mark.harness
async def test_crash_point_p3_orphaned_scored_recovers_without_llm_call(
    e2e_owner_engine: AsyncEngine,
) -> None:
    """Crash Point P3: SCORED + qualification_results missing outbox creates outbox & dispatches cleanly."""
    tenant_id, _, _, _ = await _create_tenant(e2e_owner_engine, label="p3")
    lead_id = uuid.uuid4()
    corr_id = f"corr-p3-{lead_id.hex[:8]}"
    stale_ts = datetime.now(timezone.utc) - timedelta(
        seconds=settings.STALE_INGESTED_SECONDS + 45
    )

    async with e2e_owner_engine.begin() as conn:
        await conn.execute(
            text(
                """
                INSERT INTO leads (
                    id, tenant_id, external_lead_id, name, company, email, message,
                    status, qualify_attempts, correlation_id, created_at, updated_at
                )
                VALUES (
                    :lid, :tid, :ext, 'Crash P3 Lead', 'ScoredCo', 'p3@example.com',
                    'Already scored before crash', 'SCORED', 1, :corr, :ts, :ts
                )
                """
            ),
            {
                "lid": lead_id,
                "tid": tenant_id,
                "ext": f"ext-p3-{lead_id.hex[:8]}",
                "corr": corr_id,
                "ts": stale_ts,
            },
        )
        await conn.execute(
            text(
                """
                INSERT INTO qualification_results (
                    id, tenant_id, lead_id, score, tier, intent_category,
                    reasoning, attempts_used, model_name
                )
                VALUES (
                    :qid, :tid, :lid, 91, 'HOT', 'enterprise_purchase',
                    'Scored prior to crash before outbox write.', 1, 'mock-qualify-v1'
                )
                """
            ),
            {"qid": uuid.uuid4(), "tid": tenant_id, "lid": lead_id},
        )

    sweep = await _trigger_reconcile_on_worker()
    assert sweep["enqueued_qualify"] >= 1

    final_lead = await _poll_lead_terminal(
        e2e_owner_engine, lead_id=lead_id, expected_statuses={"DISPATCHED"}
    )
    assert final_lead["status"] == "DISPATCHED"
    assert await _get_llm_lead_calls(lead_id) == 0

    expected_delivery_id = compute_delivery_id(tenant_id, lead_id, "LEAD_QUALIFIED", 1)
    async with e2e_owner_engine.connect() as conn:
        obx_rows = (
            await conn.execute(
                text("SELECT * FROM outbox_events WHERE lead_id = :lid"),
                {"lid": lead_id},
            )
        ).mappings().all()
    assert len(obx_rows) == 1
    assert obx_rows[0]["status"] == "DELIVERED"
    assert uuid.UUID(str(obx_rows[0]["delivery_id"])) == expected_delivery_id


@pytest.mark.integration
@pytest.mark.docker
@pytest.mark.harness
async def test_crash_point_p4_expired_inflight_outbox_reclaimed_with_same_delivery_id(
    e2e_owner_engine: AsyncEngine,
) -> None:
    """Crash Point P4: expired IN_FLIGHT outbox row reclaims via reconcile, reuses delivery_id, reaches DELIVERED."""
    tenant_id, _, _, _ = await _create_tenant(e2e_owner_engine, label="p4")
    lead_id = uuid.uuid4()
    outbox_id = uuid.uuid4()
    delivery_id = compute_delivery_id(tenant_id, lead_id, "LEAD_QUALIFIED", 1)
    corr_id = f"corr-p4-{lead_id.hex[:8]}"
    expired_lease = datetime.now(timezone.utc) - timedelta(seconds=30)

    payload = {
        "payload_version": 1,
        "event_type": "LEAD_QUALIFIED",
        "tenant_id": str(tenant_id),
        "lead_id": str(lead_id),
        "external_lead_id": f"ext-p4-{lead_id.hex[:8]}",
        "name": "Crash P4 Lead",
        "company": "OutboxP4Co",
        "email": "p4@example.com",
        "message": "Dispatched before crash",
        "correlation_id": corr_id,
        "qualification": {
            "score": 89,
            "tier": "HOT",
            "intent_category": "enterprise_purchase",
            "reasoning": "Ready for CRM delivery.",
            "attempts_used": 1,
            "model_name": "mock-qualify-v1",
        },
    }

    async with e2e_owner_engine.begin() as conn:
        await conn.execute(
            text(
                """
                INSERT INTO leads (
                    id, tenant_id, external_lead_id, name, company, email, message,
                    status, correlation_id
                )
                VALUES (
                    :lid, :tid, :ext, 'Crash P4 Lead', 'OutboxP4Co', 'p4@example.com',
                    'Dispatched before crash', 'DISPATCH_PENDING', :corr
                )
                """
            ),
            {
                "lid": lead_id,
                "tid": tenant_id,
                "ext": f"ext-p4-{lead_id.hex[:8]}",
                "corr": corr_id,
            },
        )
        await conn.execute(
            text(
                """
                INSERT INTO outbox_events (
                    id, tenant_id, lead_id, event_type, payload, delivery_id,
                    status, attempt_count, attempt_floor, lease_expires_at, claimed_by
                )
                VALUES (
                    :oid, :tid, :lid, 'LEAD_QUALIFIED', CAST(:payload AS jsonb), :del_id,
                    'IN_FLIGHT', 1, 0, :lease_exp, 'crashed-p4-worker:deadbeef'
                )
                """
            ),
            {
                "oid": outbox_id,
                "tid": tenant_id,
                "lid": lead_id,
                "payload": json.dumps(payload),
                "del_id": delivery_id,
                "lease_exp": expired_lease,
            },
        )
        await conn.execute(
            text(
                """
                INSERT INTO delivery_attempts (
                    id, tenant_id, outbox_event_id, attempt_number, started_at, finished_at,
                    http_status, error_class, error_detail, latency_ms, correlation_id
                )
                VALUES (
                    :aid, :tid, :oid, 1, pg_catalog.now() - interval '40 seconds',
                    pg_catalog.now() - interval '39 seconds', 503, 'TransientCRMError',
                    'Simulated attempt 1 before crash', 25, :corr
                )
                """
            ),
            {"aid": uuid.uuid4(), "tid": tenant_id, "oid": outbox_id, "corr": corr_id},
        )

    # Prime mock CRM with calls 1 & 2 so the reclaimed delivery (attempt_number=2) receives 200
    await _prime_mock_crm(delivery_id, times=2)
    crm_before = await _get_crm_stats()

    sweep = await _trigger_reconcile_on_worker()
    assert sweep["enqueued_dispatch"] >= 1

    final_lead = await _poll_lead_terminal(
        e2e_owner_engine, lead_id=lead_id, expected_statuses={"DISPATCHED"}
    )
    assert final_lead["status"] == "DISPATCHED"

    crm_after = await _get_crm_stats()
    assert crm_after["total_attempts"] - crm_before["total_attempts"] == 1
    assert crm_after["duplicate_conflicts"] == crm_before["duplicate_conflicts"]

    async with e2e_owner_engine.connect() as conn:
        obx = (
            await conn.execute(
                text("SELECT * FROM outbox_events WHERE id = :oid"),
                {"oid": outbox_id},
            )
        ).mappings().one()
        attempts = (
            await conn.execute(
                text(
                    "SELECT attempt_number, http_status FROM delivery_attempts WHERE outbox_event_id = :oid ORDER BY attempt_number ASC"
                ),
                {"oid": outbox_id},
            )
        ).mappings().all()

    assert obx["status"] == "DELIVERED"
    assert uuid.UUID(str(obx["delivery_id"])) == delivery_id
    assert int(obx["attempt_count"]) == 2
    assert [(int(r["attempt_number"]), int(r["http_status"])) for r in attempts] == [
        (1, 503),
        (2, 200),
    ]


@pytest.mark.integration
@pytest.mark.docker
@pytest.mark.harness
async def test_multi_tenant_rls_isolation_during_reconciliation(
    e2e_owner_engine: AsyncEngine,
) -> None:
    """Reconciliation across Tenant A and Tenant B recovers both cleanly with strict RLS isolation."""
    tenant_a, _, _, api_key_a = await _create_tenant(e2e_owner_engine, label="iso_a")
    tenant_b, _, _, api_key_b = await _create_tenant(e2e_owner_engine, label="iso_b")

    lead_a_id = uuid.uuid4()
    lead_b_id = uuid.uuid4()
    outbox_b_id = uuid.uuid4()
    delivery_b_id = compute_delivery_id(tenant_b, lead_b_id, "LEAD_QUALIFIED", 1)

    stale_ts = datetime.now(timezone.utc) - timedelta(
        seconds=settings.STALE_INGESTED_SECONDS + 45
    )
    expired_lease = datetime.now(timezone.utc) - timedelta(seconds=20)

    payload_b = {
        "payload_version": 1,
        "event_type": "LEAD_QUALIFIED",
        "tenant_id": str(tenant_b),
        "lead_id": str(lead_b_id),
        "external_lead_id": f"ext-iso-b-{lead_b_id.hex[:8]}",
        "name": "Tenant B Lead",
        "company": "TenantB Corp",
        "email": "b@example.com",
        "message": "Tenant B outbox recovery",
        "correlation_id": f"corr-iso-b-{lead_b_id.hex[:8]}",
        "qualification": {
            "score": 65,
            "tier": "WARM",
            "intent_category": "product_evaluation",
            "reasoning": "Warm evaluation.",
            "attempts_used": 1,
            "model_name": "mock-qualify-v1",
        },
    }

    async with e2e_owner_engine.begin() as conn:
        await conn.execute(
            text(
                """
                INSERT INTO leads (
                    id, tenant_id, external_lead_id, name, company, email, message,
                    status, correlation_id, created_at
                )
                VALUES (
                    :lid, :tid, :ext, 'Tenant A Lead', 'TenantA Corp', 'a@example.com',
                    'Stale ingest TRIGGER_HOT', 'INGESTED', :corr, :ts
                )
                """
            ),
            {
                "lid": lead_a_id,
                "tid": tenant_a,
                "ext": f"ext-iso-a-{lead_a_id.hex[:8]}",
                "corr": f"corr-iso-a-{lead_a_id.hex[:8]}",
                "ts": stale_ts,
            },
        )
        await conn.execute(
            text(
                """
                INSERT INTO leads (
                    id, tenant_id, external_lead_id, name, company, email, message,
                    status, correlation_id, created_at
                )
                VALUES (
                    :lid, :tid, :ext, 'Tenant B Lead', 'TenantB Corp', 'b@example.com',
                    'Tenant B outbox recovery', 'DISPATCH_PENDING', :corr, :ts
                )
                """
            ),
            {
                "lid": lead_b_id,
                "tid": tenant_b,
                "ext": f"ext-iso-b-{lead_b_id.hex[:8]}",
                "corr": f"corr-iso-b-{lead_b_id.hex[:8]}",
                "ts": stale_ts,
            },
        )
        await conn.execute(
            text(
                """
                INSERT INTO outbox_events (
                    id, tenant_id, lead_id, event_type, payload, delivery_id,
                    status, attempt_count, attempt_floor, lease_expires_at, claimed_by
                )
                VALUES (
                    :oid, :tid, :lid, 'LEAD_QUALIFIED', CAST(:payload AS jsonb), :del_id,
                    'IN_FLIGHT', 0, 0, :lease_exp, 'crashed-b:deadbeef'
                )
                """
            ),
            {
                "oid": outbox_b_id,
                "tid": tenant_b,
                "lid": lead_b_id,
                "payload": json.dumps(payload_b),
                "del_id": delivery_b_id,
                "lease_exp": expired_lease,
            },
        )

    await _prime_mock_crm(delivery_b_id, times=2)

    sweep = await _trigger_reconcile_on_worker()
    assert sweep["enqueued_qualify"] >= 1
    assert sweep["enqueued_dispatch"] >= 1

    await _poll_lead_terminal(
        e2e_owner_engine, lead_id=lead_a_id, expected_statuses={"DISPATCHED"}
    )
    await _poll_lead_terminal(
        e2e_owner_engine, lead_id=lead_b_id, expected_statuses={"DISPATCHED"}
    )

    async with httpx.AsyncClient(base_url="http://127.0.0.1:8000", timeout=10.0) as client:
        a_own = await client.get(f"/v1/leads/{lead_a_id}", headers={"X-API-Key": api_key_a})
        a_cross = await client.get(f"/v1/leads/{lead_b_id}", headers={"X-API-Key": api_key_a})
        b_own = await client.get(f"/v1/leads/{lead_b_id}", headers={"X-API-Key": api_key_b})
        b_cross = await client.get(f"/v1/leads/{lead_a_id}", headers={"X-API-Key": api_key_b})

    assert a_own.status_code == 200 and a_own.json()["status"] == "DISPATCHED"
    assert a_cross.status_code == 404
    assert b_own.status_code == 200 and b_own.json()["status"] == "DISPATCHED"
    assert b_cross.status_code == 404
