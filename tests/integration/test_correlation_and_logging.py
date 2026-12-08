import asyncio
import hashlib
import hmac
import json
import time
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass

import httpx
import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from sqlalchemy.pool import NullPool

from app.config import settings
from app.db.session import tenant_session
from app.tasks.qualify import compute_delivery_id


def _owner_url() -> str:
    url = settings.TEST_DATABASE_OWNER_URL
    assert url, "TEST_DATABASE_OWNER_URL must be set for integration tests"
    return url


def _sign(secret: str, raw_body: bytes) -> str:
    return hmac.new(secret.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()


@dataclass(frozen=True)
class SeededCorrelationTenant:
    tenant_id: uuid.UUID
    slug: str
    secret: str
    api_key: str
    owner_engine: AsyncEngine


@pytest.fixture
async def seeded_correlation_tenant() -> AsyncIterator[SeededCorrelationTenant]:
    owner_engine = create_async_engine(_owner_url(), poolclass=NullPool)
    tenant_id = uuid.uuid4()
    slug = f"corr-tenant-{tenant_id.hex[:8]}"
    secret = f"local_corr_whsec_{tenant_id.hex[:12]}"
    api_key = f"local_corr_apikey_{tenant_id.hex[:12]}"
    api_key_hash = hashlib.sha256(api_key.encode("utf-8")).hexdigest()

    async with owner_engine.begin() as conn:
        await conn.execute(
            text(
                """
                INSERT INTO tenants (
                    id, slug, name, webhook_secret, crm_webhook_url, api_key_hash, is_active
                )
                VALUES (
                    :id, :slug, 'Correlation E2E Tenant', :secret, :crm_url, :api_hash, true
                )
                """
            ),
            {
                "id": tenant_id,
                "slug": slug,
                "secret": secret,
                "crm_url": settings.MOCK_CRM_URL,
                "api_hash": api_key_hash,
            },
        )

    try:
        yield SeededCorrelationTenant(
            tenant_id=tenant_id,
            slug=slug,
            secret=secret,
            api_key=api_key,
            owner_engine=owner_engine,
        )
    finally:
        async with owner_engine.begin() as conn:
            await conn.execute(
                text("DELETE FROM delivery_attempts WHERE tenant_id = :tid"),
                {"tid": tenant_id},
            )
            await conn.execute(
                text("DELETE FROM outbox_events WHERE tenant_id = :tid"),
                {"tid": tenant_id},
            )
            await conn.execute(
                text("DELETE FROM qualification_dead_letters WHERE tenant_id = :tid"),
                {"tid": tenant_id},
            )
            await conn.execute(
                text("DELETE FROM qualification_results WHERE tenant_id = :tid"),
                {"tid": tenant_id},
            )
            await conn.execute(
                text("DELETE FROM leads WHERE tenant_id = :tid"),
                {"tid": tenant_id},
            )
            await conn.execute(
                text("DELETE FROM tenants WHERE id = :tid"),
                {"tid": tenant_id},
            )
        await owner_engine.dispose()


@pytest.mark.integration
@pytest.mark.docker
async def test_live_e2e_correlation_propagation_api_db_worker_crm(
    seeded_correlation_tenant: SeededCorrelationTenant,
) -> None:
    """Docker integration test: verify X-Correlation-ID propagates through API 401/202, Postgres, Celery worker, and mock CRM deliveries."""
    tenant = seeded_correlation_tenant
    mock_llm_base = settings.MOCK_LLM_URL.rsplit("/", 1)[0]
    mock_crm_base = settings.MOCK_CRM_URL.rsplit("/", 1)[0]

    async with httpx.AsyncClient(timeout=10.0) as mock_client:
        assert (await mock_client.post(f"{mock_llm_base}/reset")).status_code == 200
        assert (await mock_client.post(f"{mock_crm_base}/reset")).status_code == 200

    bad_corr = f"bad-sig-corr-{uuid.uuid4().hex[:10]}"
    good_corr = f"e2e-corr-{uuid.uuid4().hex[:12]}"
    raw_body = json.dumps(
        {
            "external_lead_id": f"corr-lead-{uuid.uuid4().hex[:8]}",
            "name": "Correlation Trace Lead",
            "company": "Traceable Corp",
            "email": "trace@example.com",
            "message": "TRIGGER_HOT Please trace this correlation end to end",
        }
    ).encode("utf-8")

    async with httpx.AsyncClient(base_url="http://127.0.0.1:8000", timeout=15.0) as api_client:
        # 1. Invalid signature must still return X-Correlation-ID on 401.
        rejected = await api_client.post(
            f"/v1/webhooks/{tenant.slug}/leads",
            content=raw_body,
            headers={
                "Content-Type": "application/json",
                "X-LeadRelay-Signature": "0" * 64,
                "X-Correlation-ID": bad_corr,
            },
        )
        assert rejected.status_code == 401
        assert rejected.headers.get("X-Correlation-ID") == bad_corr

        # 2. Valid webhook with explicit correlation_id returns 202 + same header + body field.
        accepted = await api_client.post(
            f"/v1/webhooks/{tenant.slug}/leads",
            content=raw_body,
            headers={
                "Content-Type": "application/json",
                "X-LeadRelay-Signature": _sign(tenant.secret, raw_body),
                "X-Correlation-ID": good_corr,
            },
        )
        assert accepted.status_code == 202, accepted.text
        assert accepted.headers.get("X-Correlation-ID") == good_corr
        body = accepted.json()
        assert body["correlation_id"] == good_corr
        lead_id = uuid.UUID(body["lead_id"])

    # 3. Poll tenant-scoped Postgres session until live worker completes CRM delivery (DISPATCHED).
    deadline = time.monotonic() + 35.0
    final_lead_row: dict | None = None
    attempt_rows: list[dict] = []

    while time.monotonic() < deadline:
        async with tenant_session(tenant.tenant_id) as session:
            lead_row = (
                await session.execute(
                    text("SELECT status, correlation_id FROM leads WHERE id = :lid"),
                    {"lid": lead_id},
                )
            ).mappings().one_or_none()
            if lead_row is not None and str(lead_row["status"]) == "DISPATCHED":
                final_lead_row = dict(lead_row)
                attempt_rows = [
                    dict(r)
                    for r in (
                        await session.execute(
                            text(
                                """
                                SELECT attempt_number, http_status, correlation_id
                                FROM delivery_attempts
                                ORDER BY attempt_number ASC
                                """
                            )
                        )
                    ).mappings().all()
                ]
                break
        await asyncio.sleep(0.25)

    assert final_lead_row is not None, "Timed out waiting for lead to reach DISPATCHED"
    assert final_lead_row["correlation_id"] == good_corr
    assert len(attempt_rows) >= 3
    assert all(row["correlation_id"] == good_corr for row in attempt_rows)

    expected_delivery_id = str(
        compute_delivery_id(
            tenant.tenant_id,
            lead_id,
            event_type="LEAD_QUALIFIED",
            payload_version=1,
        )
    )

    # 4. Assert mock CRM received X-Correlation-ID on every recorded delivery attempt.
    async with httpx.AsyncClient(timeout=10.0) as crm_client:
        deliveries_resp = await crm_client.get(
            f"{mock_crm_base}/deliveries",
            params={"correlation_id": good_corr},
        )
        assert deliveries_resp.status_code == 200
        deliveries_data = deliveries_resp.json()

    deliveries = deliveries_data["deliveries"]
    assert len(deliveries) == len(attempt_rows)
    assert all(d["correlation_id"] == good_corr for d in deliveries)
    assert all(d["delivery_id"] == expected_delivery_id for d in deliveries)
    assert deliveries[-1]["status_code"] == 200
