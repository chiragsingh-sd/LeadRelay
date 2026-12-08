import asyncio
import json
import logging
import threading
import uuid
from dataclasses import dataclass

import httpx
import pytest
import redis.asyncio as aioredis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from sqlalchemy.pool import NullPool

from app.config import settings
from app.core.security import compute_webhook_signature
from app.db.session import (
    create_runtime_engine,
    create_session_factory,
    dispose_runtime_engines,
)
from app.main import app
from app.schemas.webhook import WebhookLeadIn
from app.services import webhook_ingestion


@dataclass(frozen=True)
class SeededWebhookTenants:
    active_tenant_id: uuid.UUID
    active_slug: str
    active_secret: str
    inactive_tenant_id: uuid.UUID
    inactive_slug: str
    inactive_secret: str
    owner_engine: AsyncEngine


# ---------------------------------------------------------------------------
# Isolated owner-only fixture helpers (setup, teardown & row count checks only)
# ---------------------------------------------------------------------------


def _owner_url() -> str:
    url = settings.TEST_DATABASE_OWNER_URL
    assert url, "TEST_DATABASE_OWNER_URL must be set for integration fixture setup"
    return url


async def _owner_count_leads(
    owner_engine: AsyncEngine,
    *,
    tenant_id: uuid.UUID,
    external_lead_id: str | None = None,
) -> int:
    async with owner_engine.connect() as conn:
        if external_lead_id is not None:
            return int(
                (
                    await conn.execute(
                        text(
                            "SELECT count(*) FROM leads "
                            "WHERE tenant_id = :tid AND external_lead_id = :ext"
                        ),
                        {"tid": tenant_id, "ext": external_lead_id},
                    )
                ).scalar_one()
            )
        return int(
            (
                await conn.execute(
                    text("SELECT count(*) FROM leads WHERE tenant_id = :tid"),
                    {"tid": tenant_id},
                )
            ).scalar_one()
        )


async def _owner_fetch_lead(
    owner_engine: AsyncEngine,
    *,
    lead_id: uuid.UUID,
) -> dict[str, object]:
    async with owner_engine.connect() as conn:
        row = (
            await conn.execute(
                text(
                    "SELECT id, tenant_id, external_lead_id, idempotency_key, status, correlation_id "
                    "FROM leads WHERE id = :id"
                ),
                {"id": lead_id},
            )
        ).mappings().one()
        return dict(row)


@pytest.fixture
async def seeded_webhook_tenants() -> SeededWebhookTenants:
    owner_engine = create_async_engine(_owner_url(), poolclass=NullPool)
    active_id = uuid.uuid4()
    active_slug = f"wh-active-{active_id.hex[:8]}"
    active_secret = f"local_test_wh_secret_active_{active_id.hex}"

    inactive_id = uuid.uuid4()
    inactive_slug = f"wh-inactive-{inactive_id.hex[:8]}"
    inactive_secret = f"local_test_wh_secret_inactive_{inactive_id.hex}"

    async with owner_engine.begin() as conn:
        for tid, slug, secret, active in (
            (active_id, active_slug, active_secret, True),
            (inactive_id, inactive_slug, inactive_secret, False),
        ):
            await conn.execute(
                text(
                    """
                    INSERT INTO tenants (
                        id, slug, name, webhook_secret, crm_webhook_url, api_key_hash, is_active
                    )
                    VALUES (
                        :id, :slug, :name, :secret,
                        'http://mock_upstreams:8001/mock-crm/leads', :api_hash, :active
                    )
                    """
                ),
                {
                    "id": tid,
                    "slug": slug,
                    "name": f"Webhook Test Tenant {slug}",
                    "secret": secret,
                    "api_hash": uuid.uuid4().hex + uuid.uuid4().hex,
                    "active": active,
                },
            )

    try:
        yield SeededWebhookTenants(
            active_tenant_id=active_id,
            active_slug=active_slug,
            active_secret=active_secret,
            inactive_tenant_id=inactive_id,
            inactive_slug=inactive_slug,
            inactive_secret=inactive_secret,
            owner_engine=owner_engine,
        )
    finally:
        await dispose_runtime_engines()
        for tid in (active_id, inactive_id):
            for attempt in range(6):
                try:
                    async with owner_engine.begin() as conn:
                        await conn.execute(
                            text("DELETE FROM tenants WHERE id = :id"), {"id": tid}
                        )
                    break
                except Exception as exc:
                    if "deadlock detected" in str(exc).lower() and attempt < 5:
                        await asyncio.sleep(0.05)
                        continue
                    raise
        await owner_engine.dispose()


def _signed_headers(
    secret: str,
    raw_body: bytes,
    *,
    idempotency_key: str | None = None,
    correlation_id: str | None = None,
) -> dict[str, str]:
    headers: dict[str, str] = {
        "Content-Type": "application/json",
        "X-LeadRelay-Signature": compute_webhook_signature(secret, raw_body),
    }
    if idempotency_key is not None:
        headers["X-Idempotency-Key"] = idempotency_key
    if correlation_id is not None:
        headers["X-Correlation-ID"] = correlation_id
    return headers


# ---------------------------------------------------------------------------
# Live ASGI + PostgreSQL Webhook Edge Integration Tests
# ---------------------------------------------------------------------------


@pytest.mark.integration
async def test_webhook_auth_and_redaction(
    seeded_webhook_tenants: SeededWebhookTenants,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG)
    tenants = seeded_webhook_tenants
    secret_email = "pii-sensitive-alice@example.com"
    secret_message = "Confidential pricing inquiry from CEO"
    raw_body = json.dumps(
        {
            "external_lead_id": "auth-lead-1",
            "name": "Alice Auth",
            "company": "Acme Corp",
            "email": secret_email,
            "message": secret_message,
        },
        indent=2,
    ).encode("utf-8")
    valid_sig = compute_webhook_signature(tenants.active_secret, raw_body)
    expected_body = {"detail": "Invalid webhook signature or tenant"}

    reserialized_body = json.dumps(
        json.loads(raw_body), separators=(",", ":"), sort_keys=True
    ).encode("utf-8")
    assert reserialized_body != raw_body

    tampered_body = raw_body.replace(b"Acme Corp", b"Tampered ")
    inactive_sig = compute_webhook_signature(tenants.inactive_secret, raw_body)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        cases = [
            # Missing signature
            (tenants.active_slug, raw_body, {"Content-Type": "application/json"}),
            # Wrong signature
            (
                tenants.active_slug,
                raw_body,
                {"Content-Type": "application/json", "X-LeadRelay-Signature": "0" * 64},
            ),
            # Tampered body with valid signature for original body
            (
                tenants.active_slug,
                tampered_body,
                {"Content-Type": "application/json", "X-LeadRelay-Signature": valid_sig},
            ),
            # Re-serialized JSON body with valid signature for original formatting
            (
                tenants.active_slug,
                reserialized_body,
                {"Content-Type": "application/json", "X-LeadRelay-Signature": valid_sig},
            ),
            # Unknown tenant slug
            (
                "nonexistent-tenant-slug-xyz",
                raw_body,
                {"Content-Type": "application/json", "X-LeadRelay-Signature": valid_sig},
            ),
            # Inactive tenant with valid signature
            (
                tenants.inactive_slug,
                raw_body,
                {"Content-Type": "application/json", "X-LeadRelay-Signature": inactive_sig},
            ),
        ]

        for slug, body_bytes, headers in cases:
            resp = await client.post(
                f"/v1/webhooks/{slug}/leads",
                content=body_bytes,
                headers=headers,
            )
            assert resp.status_code == 401
            assert resp.json() == expected_body

    assert tenants.active_secret not in caplog.text
    assert tenants.inactive_secret not in caplog.text
    assert valid_sig not in caplog.text
    assert inactive_sig not in caplog.text
    assert secret_email not in caplog.text
    assert secret_message not in caplog.text
    assert await _owner_count_leads(
        tenants.owner_engine, tenant_id=tenants.active_tenant_id
    ) == 0
    assert await _owner_count_leads(
        tenants.owner_engine, tenant_id=tenants.inactive_tenant_id
    ) == 0


@pytest.mark.integration
async def test_webhook_first_accept_and_sequential_duplicate(
    seeded_webhook_tenants: SeededWebhookTenants,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenants = seeded_webhook_tenants
    enqueued: list[tuple[uuid.UUID, uuid.UUID, str]] = []
    monkeypatch.setattr(
        webhook_ingestion,
        "_publish_qualification_task",
        lambda tid, lid, corr: enqueued.append((tid, lid, corr)),
    )

    raw_body = json.dumps(
        {
            "external_lead_id": "seq-lead-1",
            "name": "Bob Builder",
            "company": "BuildIt",
            "email": "bob@example.com",
            "message": "Need quote",
            "source_metadata": {"campaign": "spring"},
        }
    ).encode("utf-8")
    headers = _signed_headers(
        tenants.active_secret,
        raw_body,
        idempotency_key="seq-idem-1",
        correlation_id="corr-seq-001",
    )

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        first = await client.post(
            f"/v1/webhooks/{tenants.active_slug}/leads",
            content=raw_body,
            headers=headers,
        )
        assert first.status_code == 202
        assert first.headers.get("X-Correlation-ID") == "corr-seq-001"
        first_json = first.json()
        assert first_json["status"] == "INGESTED"
        assert first_json["duplicate"] is False
        assert first_json["correlation_id"] == "corr-seq-001"
        lead_id = uuid.UUID(first_json["lead_id"])

        assert len(enqueued) == 1
        assert enqueued[0] == (tenants.active_tenant_id, lead_id, "corr-seq-001")
        assert (
            await _owner_count_leads(
                tenants.owner_engine,
                tenant_id=tenants.active_tenant_id,
                external_lead_id="seq-lead-1",
            )
            == 1
        )
        db_row = await _owner_fetch_lead(tenants.owner_engine, lead_id=lead_id)
        assert db_row["status"] == "INGESTED"

        second = await client.post(
            f"/v1/webhooks/{tenants.active_slug}/leads",
            content=raw_body,
            headers=headers,
        )
        assert second.status_code == 200
        second_json = second.json()
        assert second_json["lead_id"] == str(lead_id)
        assert second_json["duplicate"] is True
        assert second_json["status"] == "INGESTED"
        assert len(enqueued) == 1


@pytest.mark.integration
async def test_webhook_idempotency_key_conflict_returns_409(
    seeded_webhook_tenants: SeededWebhookTenants,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenants = seeded_webhook_tenants
    enqueued: list[tuple[uuid.UUID, uuid.UUID, str]] = []
    monkeypatch.setattr(
        webhook_ingestion,
        "_publish_qualification_task",
        lambda tid, lid, corr: enqueued.append((tid, lid, corr)),
    )

    body_1 = json.dumps(
        {
            "external_lead_id": "ext-conflict-1",
            "name": "Carol One",
            "email": "carol1@example.com",
        }
    ).encode("utf-8")
    body_2 = json.dumps(
        {
            "external_lead_id": "ext-conflict-2",
            "name": "Carol Two",
            "email": "carol2@example.com",
        }
    ).encode("utf-8")

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        r1 = await client.post(
            f"/v1/webhooks/{tenants.active_slug}/leads",
            content=body_1,
            headers=_signed_headers(
                tenants.active_secret, body_1, idempotency_key="shared-idem-key"
            ),
        )
        assert r1.status_code == 202

        r2 = await client.post(
            f"/v1/webhooks/{tenants.active_slug}/leads",
            content=body_2,
            headers=_signed_headers(
                tenants.active_secret, body_2, idempotency_key="shared-idem-key"
            ),
        )
        assert r2.status_code == 409

    assert len(enqueued) == 1
    assert (
        await _owner_count_leads(
            tenants.owner_engine, tenant_id=tenants.active_tenant_id
        )
        == 1
    )


@pytest.mark.integration
async def test_webhook_header_idempotency_fallback(
    seeded_webhook_tenants: SeededWebhookTenants,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenants = seeded_webhook_tenants
    monkeypatch.setattr(
        webhook_ingestion,
        "_publish_qualification_task",
        lambda tid, lid, corr: None,
    )

    body_omitted = json.dumps(
        {
            "name": "Dana Omitted",
            "email": "dana@example.com",
        }
    ).encode("utf-8")
    body_blank_ext = json.dumps(
        {
            "external_lead_id": "   ",
            "name": "Evan BlankExt",
            "email": "evan@example.com",
        }
    ).encode("utf-8")

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        r1 = await client.post(
            f"/v1/webhooks/{tenants.active_slug}/leads",
            content=body_omitted,
            headers=_signed_headers(
                tenants.active_secret,
                body_omitted,
                idempotency_key="fallback-idem-omitted",
            ),
        )
        assert r1.status_code == 202
        db1 = await _owner_fetch_lead(
            tenants.owner_engine, lead_id=uuid.UUID(r1.json()["lead_id"])
        )
        assert db1["external_lead_id"] == "fallback-idem-omitted"

        r2 = await client.post(
            f"/v1/webhooks/{tenants.active_slug}/leads",
            content=body_blank_ext,
            headers=_signed_headers(
                tenants.active_secret,
                body_blank_ext,
                idempotency_key="fallback-idem-blank",
            ),
        )
        assert r2.status_code == 202
        db2 = await _owner_fetch_lead(
            tenants.owner_engine, lead_id=uuid.UUID(r2.json()["lead_id"])
        )
        assert db2["external_lead_id"] == "fallback-idem-blank"


@pytest.mark.integration
async def test_webhook_50_request_concurrent_burst(
    seeded_webhook_tenants: SeededWebhookTenants,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenants = seeded_webhook_tenants
    lock = threading.Lock()
    enqueued: list[tuple[uuid.UUID, uuid.UUID, str]] = []

    def _record_enqueue(tid: uuid.UUID, lid: uuid.UUID, corr: str) -> None:
        with lock:
            enqueued.append((tid, lid, corr))

    monkeypatch.setattr(
        webhook_ingestion, "_publish_qualification_task", _record_enqueue
    )

    raw_body = json.dumps(
        {
            "external_lead_id": "burst-lead-1",
            "name": "Burst Lead",
            "company": "Concurrent Inc",
            "email": "burst@example.com",
            "message": "50x burst",
        }
    ).encode("utf-8")
    headers = _signed_headers(
        tenants.active_secret,
        raw_body,
        idempotency_key="burst-idem-1",
    )

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        responses = await asyncio.gather(
            *[
                client.post(
                    f"/v1/webhooks/{tenants.active_slug}/leads",
                    content=raw_body,
                    headers=headers,
                )
                for _ in range(50)
            ]
        )

    statuses = [resp.status_code for resp in responses]
    assert all(code in (200, 202) for code in statuses), f"Unexpected codes: {statuses}"
    assert statuses.count(202) == 1
    assert statuses.count(200) == 49

    returned_ids = {resp.json()["lead_id"] for resp in responses}
    assert len(returned_ids) == 1

    assert (
        await _owner_count_leads(
            tenants.owner_engine,
            tenant_id=tenants.active_tenant_id,
            external_lead_id="burst-lead-1",
        )
        == 1
    )
    assert len(enqueued) == 1


@pytest.mark.integration
async def test_webhook_broker_down_resilience_crash_point_p1(
    seeded_webhook_tenants: SeededWebhookTenants,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.WARNING)
    tenants = seeded_webhook_tenants

    def _broken_broker(tid: uuid.UUID, lid: uuid.UUID, corr: str) -> None:
        raise ConnectionError("redis unavailable")

    monkeypatch.setattr(
        webhook_ingestion, "_publish_qualification_task", _broken_broker
    )

    pii_email = "p1-sensitive@example.com"
    pii_message = "P1 crash resilience confidential note"
    raw_body = json.dumps(
        {
            "external_lead_id": "p1-broker-down-1",
            "name": "Crash Point P1",
            "email": pii_email,
            "message": pii_message,
        }
    ).encode("utf-8")
    headers = _signed_headers(
        tenants.active_secret,
        raw_body,
        correlation_id="corr-p1-001",
    )

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        resp = await client.post(
            f"/v1/webhooks/{tenants.active_slug}/leads",
            content=raw_body,
            headers=headers,
        )

    assert resp.status_code == 202
    body = resp.json()
    lead_id = uuid.UUID(body["lead_id"])
    assert body["status"] == "INGESTED"
    assert body["duplicate"] is False

    db_row = await _owner_fetch_lead(tenants.owner_engine, lead_id=lead_id)
    assert db_row["status"] == "INGESTED"
    assert db_row["external_lead_id"] == "p1-broker-down-1"

    assert "enqueue_failed" in caplog.text
    assert any(
        getattr(rec, "event", None) == "enqueue_failed"
        and getattr(rec, "error_class", None) == "ConnectionError"
        for rec in caplog.records
    )
    assert tenants.active_secret not in caplog.text
    assert headers["X-LeadRelay-Signature"] not in caplog.text
    assert pii_email not in caplog.text
    assert pii_message not in caplog.text


@pytest.mark.integration
async def test_webhook_live_api_30_concurrent_burst(
    seeded_webhook_tenants: SeededWebhookTenants,
) -> None:
    tenants = seeded_webhook_tenants
    corr_id = f"live-burst-30-{tenants.active_tenant_id.hex[:8]}"
    raw_body = json.dumps(
        {
            "external_lead_id": "live-burst-30-lead-1",
            "name": "Live Burst 30",
            "company": "Network Burst Inc",
            "email": "liveburst30@example.com",
            "message": "30x concurrent network burst",
        }
    ).encode("utf-8")
    headers = _signed_headers(
        tenants.active_secret,
        raw_body,
        idempotency_key="live-burst-30-idem-1",
        correlation_id=corr_id,
    )

    broker_redis = aioredis.from_url(settings.CELERY_BROKER_URL)
    backend_redis = aioredis.from_url(settings.CELERY_RESULT_BACKEND)
    tid_bytes = str(tenants.active_tenant_id).encode("utf-8")
    mock_llm_base = settings.MOCK_LLM_URL.rsplit("/", 1)[0]

    try:
        async with httpx.AsyncClient(
            base_url="http://127.0.0.1:8000", timeout=15.0
        ) as client:
            responses = await asyncio.gather(
                *[
                    client.post(
                        f"/v1/webhooks/{tenants.active_slug}/leads",
                        content=raw_body,
                        headers=headers,
                    )
                    for _ in range(30)
                ]
            )

        statuses = [resp.status_code for resp in responses]
        assert all(code in (200, 202) for code in statuses), f"Unexpected codes: {statuses}"
        assert statuses.count(202) == 1
        assert statuses.count(200) == 29

        returned_ids = {resp.json()["lead_id"] for resp in responses}
        assert len(returned_ids) == 1
        lead_id = uuid.UUID(next(iter(returned_ids)))

        # Poll DB state with timeout until live worker completes qualification
        db_row: dict[str, object] | None = None
        for _ in range(100):
            db_row = await _owner_fetch_lead(tenants.owner_engine, lead_id=lead_id)
            if db_row and db_row["status"] in {"DISPATCH_PENDING", "DISPATCHED"}:
                break
            await asyncio.sleep(0.1)

        assert db_row is not None
        assert db_row["status"] in {"DISPATCH_PENDING", "DISPATCHED"}

        # Verify broker queue + unacked drained for this tenant and no results leaked
        matching_queued = 0
        for _ in range(30):
            queued_msgs = await broker_redis.lrange("qualification", 0, -1)
            unacked_vals = await broker_redis.hvals("unacked")
            matching_queued = sum(
                1 for raw in queued_msgs + unacked_vals if tid_bytes in raw
            )
            if matching_queued == 0:
                break
            await asyncio.sleep(0.05)

        leaked_metas: list[str] = []
        async for key in backend_redis.scan_iter(match="celery-task-meta-*"):
            raw_meta = await backend_redis.get(key)
            if raw_meta and tid_bytes in raw_meta:
                leaked_metas.append(key.decode("utf-8"))
    finally:
        await broker_redis.aclose()
        await backend_redis.aclose()

    assert (
        await _owner_count_leads(
            tenants.owner_engine,
            tenant_id=tenants.active_tenant_id,
            external_lead_id="live-burst-30-lead-1",
        )
        == 1
    )

    async with tenants.owner_engine.connect() as conn:
        result_count = int(
            (
                await conn.execute(
                    text("SELECT count(*) FROM qualification_results WHERE lead_id = :lid"),
                    {"lid": lead_id},
                )
            ).scalar_one()
        )
        outbox_count = int(
            (
                await conn.execute(
                    text("SELECT count(*) FROM outbox_events WHERE lead_id = :lid"),
                    {"lid": lead_id},
                )
            ).scalar_one()
        )

    assert result_count == 1
    assert outbox_count == 1
    assert matching_queued == 0
    assert leaked_metas == []

    async with httpx.AsyncClient(timeout=5.0) as mock_client:
        stats_resp = await mock_client.get(f"{mock_llm_base}/stats")
        assert stats_resp.status_code == 200
        per_lead = stats_resp.json().get("per_lead_counts", {})
        assert per_lead.get(str(lead_id)) == 1


@pytest.mark.integration
async def test_persist_lead_idempotently_30_concurrent_pooled_connections(
    seeded_webhook_tenants: SeededWebhookTenants,
) -> None:
    tenants = seeded_webhook_tenants
    engine = create_runtime_engine(pool_size=30, max_overflow=0)
    factory = create_session_factory(engine)
    raw_obj = {
        "external_lead_id": "db-burst-30-lead-1",
        "name": "DB Burst 30",
        "company": "Pooled Inc",
        "email": "dbburst30@example.com",
        "message": "30 concurrent DB connections",
    }
    payload = WebhookLeadIn.model_validate(raw_obj)

    try:
        results = await asyncio.gather(
            *[
                webhook_ingestion._persist_lead_idempotently(
                    tenant_id=tenants.active_tenant_id,
                    canonical_external_id="db-burst-30-lead-1",
                    clean_idempotency_key="db-burst-30-idem-1",
                    payload=payload,
                    raw_obj=raw_obj,
                    correlation_id=f"corr-db-burst-{idx}",
                    session_factory=factory,
                )
                for idx in range(30)
            ]
        )
    finally:
        await engine.dispose()

    winners = [is_winner for _, _, is_winner in results]
    assert winners.count(True) == 1
    assert winners.count(False) == 29
    assert len({lead_id for lead_id, _, _ in results}) == 1
    assert all(lead_status == "INGESTED" for _, lead_status, _ in results)
    assert (
        await _owner_count_leads(
            tenants.owner_engine,
            tenant_id=tenants.active_tenant_id,
            external_lead_id="db-burst-30-lead-1",
        )
        == 1
    )


@pytest.mark.integration
async def test_webhook_non_ascii_signature_returns_401(
    seeded_webhook_tenants: SeededWebhookTenants,
) -> None:
    tenants = seeded_webhook_tenants
    raw_body = b'{"external_lead_id":"nonascii-1","name":"NonAscii","email":"nonascii@example.com"}'
    request_bytes = (
        f"POST /v1/webhooks/{tenants.active_slug}/leads HTTP/1.1\r\n"
        "Host: 127.0.0.1:8000\r\n"
        "Content-Type: application/json\r\n"
        "X-LeadRelay-Signature: deadbeef\xe9\r\n"
        f"Content-Length: {len(raw_body)}\r\n"
        "Connection: close\r\n\r\n"
    ).encode("latin-1") + raw_body

    reader, writer = await asyncio.open_connection("127.0.0.1", 8000)
    try:
        writer.write(request_bytes)
        await writer.drain()
        raw_response = await reader.read()
    finally:
        writer.close()
        await writer.wait_closed()

    head, _, body = raw_response.decode("latin-1").partition("\r\n\r\n")
    status_line = head.splitlines()[0]
    assert "401 Unauthorized" in status_line, f"Unexpected HTTP response: {status_line}"
    assert json.loads(body) == {"detail": "Invalid webhook signature or tenant"}


@pytest.mark.integration
async def test_webhook_deterministic_existing_lead_lookup(
    seeded_webhook_tenants: SeededWebhookTenants,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenants = seeded_webhook_tenants
    enqueued: list[tuple[uuid.UUID, uuid.UUID, str]] = []
    monkeypatch.setattr(
        webhook_ingestion,
        "_publish_qualification_task",
        lambda tid, lid, corr: enqueued.append((tid, lid, corr)),
    )

    body_1 = json.dumps(
        {"external_lead_id": "det-ext-1", "name": "Det One", "email": "det1@example.com"}
    ).encode("utf-8")
    body_2 = json.dumps(
        {"external_lead_id": "det-ext-2", "name": "Det Two", "email": "det2@example.com"}
    ).encode("utf-8")
    body_new_ext = json.dumps(
        {"external_lead_id": "det-ext-new", "name": "Det New", "email": "detnew@example.com"}
    ).encode("utf-8")

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        r1 = await client.post(
            f"/v1/webhooks/{tenants.active_slug}/leads",
            content=body_1,
            headers=_signed_headers(
                tenants.active_secret, body_1, idempotency_key="det-idem-1"
            ),
        )
        assert r1.status_code == 202
        lead_1_id = r1.json()["lead_id"]

        r2 = await client.post(
            f"/v1/webhooks/{tenants.active_slug}/leads",
            content=body_2,
            headers=_signed_headers(
                tenants.active_secret, body_2, idempotency_key="det-idem-2"
            ),
        )
        assert r2.status_code == 202

        # 1. idempotency_key matches Lead 1 with different external_lead_id -> 409
        r_conflict = await client.post(
            f"/v1/webhooks/{tenants.active_slug}/leads",
            content=body_new_ext,
            headers=_signed_headers(
                tenants.active_secret, body_new_ext, idempotency_key="det-idem-1"
            ),
        )
        assert r_conflict.status_code == 409

        # 2. external_lead_id matches Lead 1 with a fresh/different unused key -> 200 duplicate
        r_ext_dup = await client.post(
            f"/v1/webhooks/{tenants.active_slug}/leads",
            content=body_1,
            headers=_signed_headers(
                tenants.active_secret, body_1, idempotency_key="det-idem-unused"
            ),
        )
        assert r_ext_dup.status_code == 200
        assert r_ext_dup.json()["duplicate"] is True
        assert r_ext_dup.json()["lead_id"] == lead_1_id

        # 3. external_lead_id matches Lead 1 WHILE idempotency_key matches Lead 2 -> deterministic 409
        r_cross_conflict = await client.post(
            f"/v1/webhooks/{tenants.active_slug}/leads",
            content=body_1,
            headers=_signed_headers(
                tenants.active_secret, body_1, idempotency_key="det-idem-2"
            ),
        )
        assert r_cross_conflict.status_code == 409

    assert len(enqueued) == 2
    assert (
        await _owner_count_leads(
            tenants.owner_engine, tenant_id=tenants.active_tenant_id
        )
        == 2
    )


@pytest.mark.integration
async def test_webhook_oversize_content_length_and_body_returns_413(
    seeded_webhook_tenants: SeededWebhookTenants,
) -> None:
    tenants = seeded_webhook_tenants
    oversize_body = (
        b'{"external_lead_id":"big-1","name":"Big","email":"big@example.com","message":"'
        + (b"a" * (settings.WEBHOOK_MAX_BODY_BYTES + 100))
        + b'"}'
    )
    sig = compute_webhook_signature(tenants.active_secret, oversize_body)

    async def _chunked_stream():
        chunk_size = 16384
        for offset in range(0, len(oversize_body), chunk_size):
            yield oversize_body[offset : offset + chunk_size]

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        # 1. Explicit Content-Length exceeding limit -> 413 pre-check
        r_cl = await client.post(
            f"/v1/webhooks/{tenants.active_slug}/leads",
            content=oversize_body,
            headers={"Content-Type": "application/json", "X-LeadRelay-Signature": sig},
        )
        assert r_cl.status_code == 413
        assert r_cl.json() == {"detail": "Payload too large"}

        # 2. Streaming/chunked body without Content-Length exceeding limit -> 413 after read
        r_chunked = await client.post(
            f"/v1/webhooks/{tenants.active_slug}/leads",
            content=_chunked_stream(),
            headers={"Content-Type": "application/json", "X-LeadRelay-Signature": sig},
        )
        assert r_chunked.status_code == 413
        assert r_chunked.json() == {"detail": "Payload too large"}


@pytest.mark.integration
async def test_webhook_invalid_json_with_valid_signature_returns_422(
    seeded_webhook_tenants: SeededWebhookTenants,
) -> None:
    tenants = seeded_webhook_tenants
    malformed_json = b'{"external_lead_id": "bad",'
    non_object_json = b'["not", "an", "object"]'

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        r_malformed = await client.post(
            f"/v1/webhooks/{tenants.active_slug}/leads",
            content=malformed_json,
            headers=_signed_headers(tenants.active_secret, malformed_json),
        )
        assert r_malformed.status_code == 422

        r_array = await client.post(
            f"/v1/webhooks/{tenants.active_slug}/leads",
            content=non_object_json,
            headers=_signed_headers(tenants.active_secret, non_object_json),
        )
        assert r_array.status_code == 422
