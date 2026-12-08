import asyncio
import hashlib
import json
import time
import uuid
from collections.abc import AsyncIterator
from datetime import datetime, timedelta, timezone
from typing import Any

import httpx
import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from sqlalchemy.pool import NullPool

from app.config import settings
from app.db.session import system_session
from app.tasks.qualify import compute_delivery_id, qualify_lead


def _owner_url() -> str:
    url = settings.TEST_DATABASE_OWNER_URL
    assert url, "TEST_DATABASE_OWNER_URL must be set for integration fixtures"
    return url


def _mock_llm_base() -> str:
    return settings.MOCK_LLM_URL.rsplit("/", 1)[0]


@pytest.fixture
async def qualify_tenant() -> AsyncIterator[tuple[uuid.UUID, AsyncEngine]]:
    owner_engine = create_async_engine(_owner_url(), poolclass=NullPool)
    tenant_id = uuid.uuid4()
    slug = f"qualify-{tenant_id.hex[:8]}"

    async with owner_engine.begin() as conn:
        await conn.execute(
            text(
                """
                INSERT INTO tenants (
                    id, slug, name, webhook_secret, crm_webhook_url, api_key_hash, is_active
                )
                VALUES (
                    :id, :slug, :name, 'whsec_qualify_test',
                    'http://mock_upstreams:8001/mock-crm/leads', :api_hash, true
                )
                """
            ),
            {
                "id": tenant_id,
                "slug": slug,
                "name": "Qualify Pipeline Tenant",
                "api_hash": hashlib.sha256(slug.encode("utf-8")).hexdigest(),
            },
        )

    try:
        yield tenant_id, owner_engine
    finally:
        for attempt in range(4):
            try:
                async with owner_engine.begin() as conn:
                    await conn.execute(
                        text("DELETE FROM tenants WHERE id = :id"), {"id": tenant_id}
                    )
                break
            except Exception as exc:
                if "deadlock detected" in str(exc).lower() and attempt < 3:
                    await asyncio.sleep(0.05)
                    continue
                raise
        await owner_engine.dispose()


async def _insert_lead(
    owner_engine: AsyncEngine,
    *,
    tenant_id: uuid.UUID,
    message: str,
    correlation_id: str | None = None,
    lease_expires_at: datetime | None = None,
    created_at: datetime | None = None,
) -> tuple[uuid.UUID, str]:
    lead_id = uuid.uuid4()
    corr = correlation_id or f"corr-q-{lead_id.hex[:8]}"
    ext_id = f"ext-q-{lead_id.hex[:10]}"

    async with owner_engine.begin() as conn:
        if created_at is not None:
            await conn.execute(
                text(
                    """
                    INSERT INTO leads (
                        id, tenant_id, external_lead_id, name, company, email,
                        message, source_metadata, raw_payload, status,
                        qualify_lease_expires_at, correlation_id, created_at
                    )
                    VALUES (
                        :id, :tid, :ext, 'Alex Lead', 'RelayCo', 'alex.lead@example.com',
                        :msg, CAST(:meta AS jsonb), CAST(:raw AS jsonb), 'INGESTED',
                        :lease_exp, :corr, :created_at
                    )
                    """
                ),
                {
                    "id": lead_id,
                    "tid": tenant_id,
                    "ext": ext_id,
                    "msg": message,
                    "meta": json.dumps({"source": "web"}),
                    "raw": json.dumps({"external_lead_id": ext_id}),
                    "lease_exp": lease_expires_at,
                    "corr": corr,
                    "created_at": created_at,
                },
            )
        else:
            await conn.execute(
                text(
                    """
                    INSERT INTO leads (
                        id, tenant_id, external_lead_id, name, company, email,
                        message, source_metadata, raw_payload, status,
                        qualify_lease_expires_at, correlation_id
                    )
                    VALUES (
                        :id, :tid, :ext, 'Alex Lead', 'RelayCo', 'alex.lead@example.com',
                        :msg, CAST(:meta AS jsonb), CAST(:raw AS jsonb), 'INGESTED',
                        :lease_exp, :corr
                    )
                    """
                ),
                {
                    "id": lead_id,
                    "tid": tenant_id,
                    "ext": ext_id,
                    "msg": message,
                    "meta": json.dumps({"source": "web"}),
                    "raw": json.dumps({"external_lead_id": ext_id}),
                    "lease_exp": lease_expires_at,
                    "corr": corr,
                },
            )
    return lead_id, corr


async def _poll_lead_status(
    owner_engine: AsyncEngine,
    *,
    lead_id: uuid.UUID,
    expected_statuses: set[str],
    timeout_seconds: float = 15.0,
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_seconds
    last_row: dict[str, Any] | None = None
    while time.monotonic() < deadline:
        async with owner_engine.connect() as conn:
            row = (
                await conn.execute(
                    text(
                        """
                        SELECT id, status, qualify_lease_expires_at, qualify_attempts, correlation_id
                        FROM leads
                        WHERE id = :lid
                        """
                    ),
                    {"lid": lead_id},
                )
            ).mappings().one_or_none()
        if row is not None:
            last_row = dict(row)
            if str(last_row["status"]) in expected_statuses:
                return last_row
        await asyncio.sleep(0.05)
    raise AssertionError(
        f"Timed out waiting for lead {lead_id} in {expected_statuses}; last={last_row}"
    )


async def _fetch_lead_artifacts(
    owner_engine: AsyncEngine,
    *,
    lead_id: uuid.UUID,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    async with owner_engine.connect() as conn:
        results = [
            dict(r)
            for r in (
                await conn.execute(
                    text("SELECT * FROM qualification_results WHERE lead_id = :lid"),
                    {"lid": lead_id},
                )
            ).mappings().all()
        ]
        outboxes = [
            dict(r)
            for r in (
                await conn.execute(
                    text("SELECT * FROM outbox_events WHERE lead_id = :lid"),
                    {"lid": lead_id},
                )
            ).mappings().all()
        ]
        dlqs = [
            dict(r)
            for r in (
                await conn.execute(
                    text("SELECT * FROM qualification_dead_letters WHERE lead_id = :lid"),
                    {"lid": lead_id},
                )
            ).mappings().all()
        ]
    return results, outboxes, dlqs


async def _get_mock_lead_calls(lead_id: uuid.UUID) -> int:
    async with httpx.AsyncClient(timeout=5.0) as client:
        resp = await client.get(f"{_mock_llm_base()}/stats")
        assert resp.status_code == 200
        return int(resp.json().get("per_lead_counts", {}).get(str(lead_id), 0))


@pytest.mark.integration
@pytest.mark.docker
@pytest.mark.parametrize(
    ("trigger", "expected_tier"),
    [
        ("TRIGGER_HOT", "HOT"),
        ("TRIGGER_WARM", "WARM"),
        ("TRIGGER_COLD", "COLD"),
    ],
)
async def test_qualify_hot_warm_cold_creates_result_outbox_and_delivery_id(
    qualify_tenant: tuple[uuid.UUID, AsyncEngine],
    trigger: str,
    expected_tier: str,
) -> None:
    """Integration test: HOT/WARM/COLD store results, outbox without CRM URL, DISPATCH_PENDING."""
    tenant_id, owner_engine = qualify_tenant
    lead_id, corr_id = await _insert_lead(
        owner_engine, tenant_id=tenant_id, message=f"Inbound {trigger}"
    )

    qualify_lead.apply_async(
        kwargs={
            "tenant_id": str(tenant_id),
            "lead_id": str(lead_id),
            "correlation_id": corr_id,
        },
        headers={"x_correlation_id": corr_id},
    )

    lead_row = await _poll_lead_status(
        owner_engine, lead_id=lead_id, expected_statuses={"DISPATCH_PENDING", "DISPATCHED"}
    )
    assert lead_row["qualify_lease_expires_at"] is None
    assert lead_row["qualify_attempts"] == 1

    results, outboxes, dlqs = await _fetch_lead_artifacts(owner_engine, lead_id=lead_id)
    assert len(results) == 1
    assert len(outboxes) == 1
    assert dlqs == []

    res = results[0]
    assert 0 <= int(res["score"]) <= 100
    assert res["tier"] == expected_tier
    assert len(str(res["intent_category"]).strip()) > 0
    assert len(str(res["reasoning"])) <= 250
    assert res["attempts_used"] == 1

    obx = outboxes[0]
    expected_delivery_id = compute_delivery_id(tenant_id, lead_id, "LEAD_QUALIFIED", 1)
    assert uuid.UUID(str(obx["delivery_id"])) == expected_delivery_id
    assert compute_delivery_id(tenant_id, lead_id, "LEAD_QUALIFIED", 1) == expected_delivery_id
    payload_str = json.dumps(obx["payload"])
    assert "mock-crm" not in payload_str
    assert "crm_webhook_url" not in payload_str
    assert await _get_mock_lead_calls(lead_id) == 1


@pytest.mark.integration
@pytest.mark.docker
async def test_qualify_malformed_once_corrected_and_always_malformed_dead_letters(
    qualify_tenant: tuple[uuid.UUID, AsyncEngine],
) -> None:
    """Integration test: malformed-once recovers (attempts_used=2); always-malformed dead-letters."""
    tenant_id, owner_engine = qualify_tenant

    once_lead_id, once_corr = await _insert_lead(
        owner_engine, tenant_id=tenant_id, message="Please score TRIGGER_MALFORMED_ONCE"
    )
    qualify_lead.apply_async(
        kwargs={"tenant_id": str(tenant_id), "lead_id": str(once_lead_id), "correlation_id": once_corr},
        headers={"x_correlation_id": once_corr},
    )
    await _poll_lead_status(
        owner_engine, lead_id=once_lead_id, expected_statuses={"DISPATCH_PENDING", "DISPATCHED"}
    )
    once_res, once_obx, once_dlq = await _fetch_lead_artifacts(owner_engine, lead_id=once_lead_id)
    assert len(once_res) == 1
    assert once_res[0]["attempts_used"] == 2
    assert len(once_obx) == 1
    assert once_dlq == []
    assert await _get_mock_lead_calls(once_lead_id) == 2

    bad_lead_id, bad_corr = await _insert_lead(
        owner_engine, tenant_id=tenant_id, message="Please score TRIGGER_MALFORMED_JSON"
    )
    qualify_lead.apply_async(
        kwargs={"tenant_id": str(tenant_id), "lead_id": str(bad_lead_id), "correlation_id": bad_corr},
        headers={"x_correlation_id": bad_corr},
    )
    bad_row = await _poll_lead_status(
        owner_engine, lead_id=bad_lead_id, expected_statuses={"FAILED_PERMANENT"}
    )
    assert bad_row["qualify_lease_expires_at"] is None
    bad_res, bad_obx, bad_dlq = await _fetch_lead_artifacts(owner_engine, lead_id=bad_lead_id)
    assert bad_res == []
    assert bad_obx == []
    assert len(bad_dlq) == 1
    assert bad_dlq[0]["error_class"] == "SchemaValidationExhausted"
    assert bad_dlq[0]["attempts"] == settings.LLM_MAX_CORRECTION_ATTEMPTS
    assert bad_dlq[0]["correlation_id"] == bad_corr
    assert await _get_mock_lead_calls(bad_lead_id) == settings.LLM_MAX_CORRECTION_ATTEMPTS


@pytest.mark.integration
@pytest.mark.docker
@pytest.mark.parametrize(
    "trigger",
    [
        "TRIGGER_SCHEMA_INVALID_SCORE",
        "TRIGGER_SCHEMA_INVALID_TIER",
        "TRIGGER_LONG_REASONING",
        "TRIGGER_EXTRA_FIELD",
    ],
)
async def test_qualify_schema_invalid_variants_rejected_and_dead_lettered(
    qualify_tenant: tuple[uuid.UUID, AsyncEngine],
    trigger: str,
) -> None:
    """Integration test: every schema-invalid trigger fails validation and dead-letters."""
    tenant_id, owner_engine = qualify_tenant
    lead_id, corr_id = await _insert_lead(
        owner_engine, tenant_id=tenant_id, message=f"Run {trigger}"
    )

    qualify_lead.apply_async(
        kwargs={"tenant_id": str(tenant_id), "lead_id": str(lead_id), "correlation_id": corr_id},
        headers={"x_correlation_id": corr_id},
    )

    await _poll_lead_status(
        owner_engine, lead_id=lead_id, expected_statuses={"FAILED_PERMANENT"}
    )
    res, obx, dlq = await _fetch_lead_artifacts(owner_engine, lead_id=lead_id)
    assert res == []
    assert obx == []
    assert len(dlq) == 1
    assert dlq[0]["error_class"] == "SchemaValidationExhausted"
    assert await _get_mock_lead_calls(lead_id) == settings.LLM_MAX_CORRECTION_ATTEMPTS


@pytest.mark.integration
@pytest.mark.docker
async def test_qualify_503_once_retries_then_succeeds(
    qualify_tenant: tuple[uuid.UUID, AsyncEngine],
) -> None:
    """Integration test: TRIGGER_503_ONCE triggers transient retry and succeeds on attempt 2."""
    tenant_id, owner_engine = qualify_tenant
    lead_id, corr_id = await _insert_lead(
        owner_engine, tenant_id=tenant_id, message="Test TRIGGER_503_ONCE recovery"
    )

    qualify_lead.apply_async(
        kwargs={"tenant_id": str(tenant_id), "lead_id": str(lead_id), "correlation_id": corr_id},
        headers={"x_correlation_id": corr_id},
    )

    lead_row = await _poll_lead_status(
        owner_engine, lead_id=lead_id, expected_statuses={"DISPATCH_PENDING", "DISPATCHED"}
    )
    assert lead_row["qualify_attempts"] == 2
    res, obx, dlq = await _fetch_lead_artifacts(owner_engine, lead_id=lead_id)
    assert len(res) == 1
    assert len(obx) == 1
    assert dlq == []
    assert await _get_mock_lead_calls(lead_id) == 2


@pytest.mark.integration
@pytest.mark.docker
async def test_qualify_429_honours_retry_after_and_caps_retries(
    qualify_tenant: tuple[uuid.UUID, AsyncEngine],
) -> None:
    """Integration test: 429 honours Retry-After header across retries up to LLM_MAX_RETRIES."""
    tenant_id, owner_engine = qualify_tenant
    lead_id, corr_id = await _insert_lead(
        owner_engine, tenant_id=tenant_id, message="Rate limit TRIGGER_429"
    )

    started = time.monotonic()
    qualify_lead.apply_async(
        kwargs={"tenant_id": str(tenant_id), "lead_id": str(lead_id), "correlation_id": corr_id},
        headers={"x_correlation_id": corr_id},
    )

    lead_row = await _poll_lead_status(
        owner_engine,
        lead_id=lead_id,
        expected_statuses={"FAILED_PERMANENT"},
        timeout_seconds=15.0,
    )
    elapsed = time.monotonic() - started

    # Mock sends Retry-After: 1; 4 retries must take >= ~3.5s even with RETRY_BACKOFF_BASE=0.1
    assert elapsed >= 3.5
    assert lead_row["qualify_lease_expires_at"] is None
    assert await _get_mock_lead_calls(lead_id) == settings.LLM_MAX_RETRIES + 1

    res, obx, dlq = await _fetch_lead_artifacts(owner_engine, lead_id=lead_id)
    assert res == []
    assert obx == []
    assert len(dlq) == 1
    assert dlq[0]["error_class"] == "MaxRetriesExceededError"


@pytest.mark.integration
@pytest.mark.docker
async def test_qualify_400_is_permanent_without_retry(
    qualify_tenant: tuple[uuid.UUID, AsyncEngine],
) -> None:
    """Integration test: permanent 400 fails immediately with 1 LLM call, FAILED_PERMANENT + DLQ."""
    tenant_id, owner_engine = qualify_tenant
    lead_id, corr_id = await _insert_lead(
        owner_engine, tenant_id=tenant_id, message="Client failure TRIGGER_400"
    )

    qualify_lead.apply_async(
        kwargs={"tenant_id": str(tenant_id), "lead_id": str(lead_id), "correlation_id": corr_id},
        headers={"x_correlation_id": corr_id},
    )

    lead_row = await _poll_lead_status(
        owner_engine, lead_id=lead_id, expected_statuses={"FAILED_PERMANENT"}
    )
    assert lead_row["qualify_attempts"] == 1
    assert lead_row["qualify_lease_expires_at"] is None
    assert await _get_mock_lead_calls(lead_id) == 1

    res, obx, dlq = await _fetch_lead_artifacts(owner_engine, lead_id=lead_id)
    assert res == []
    assert obx == []
    assert len(dlq) == 1
    assert dlq[0]["error_class"] == "PermanentLLMError"
    assert dlq[0]["attempts"] == 1
    assert dlq[0]["task_id"] is not None
    assert dlq[0]["correlation_id"] == corr_id
    assert "alex.lead@example.com" not in (dlq[0]["last_response_excerpt"] or "")


@pytest.mark.integration
@pytest.mark.docker
async def test_qualify_redelivery_and_preexisting_result_idempotency(
    qualify_tenant: tuple[uuid.UUID, AsyncEngine],
) -> None:
    """Integration test: task redelivery & pre-existing qualification_results produce 1 result + 1 outbox."""
    tenant_id, owner_engine = qualify_tenant
    lead_id, corr_id = await _insert_lead(
        owner_engine, tenant_id=tenant_id, message="Normal lead redelivery TRIGGER_HOT"
    )

    qualify_lead.apply_async(
        kwargs={"tenant_id": str(tenant_id), "lead_id": str(lead_id), "correlation_id": corr_id},
        headers={"x_correlation_id": corr_id},
    )
    await _poll_lead_status(
        owner_engine, lead_id=lead_id, expected_statuses={"DISPATCH_PENDING", "DISPATCHED"}
    )

    # Redeliver identical task explicitly waiting for completion
    redeliv = qualify_lead.apply_async(
        kwargs={"tenant_id": str(tenant_id), "lead_id": str(lead_id), "correlation_id": corr_id},
        headers={"x_correlation_id": corr_id},
        ignore_result=False,
    )
    redeliv_out = await asyncio.to_thread(redeliv.get, timeout=10)
    assert redeliv_out["status"] == "no_op"

    res, obx, _ = await _fetch_lead_artifacts(owner_engine, lead_id=lead_id)
    assert len(res) == 1
    assert len(obx) == 1
    assert await _get_mock_lead_calls(lead_id) == 1

    # Also test ON CONFLICT (lead_id) DO NOTHING when result already exists on an INGESTED lead
    conflict_lead_id, conflict_corr = await _insert_lead(
        owner_engine, tenant_id=tenant_id, message="TRIGGER_WARM preexisting result"
    )
    async with owner_engine.begin() as conn:
        await conn.execute(
            text(
                """
                INSERT INTO qualification_results (
                    id, tenant_id, lead_id, score, tier, intent_category,
                    reasoning, attempts_used, model_name
                )
                VALUES (
                    :id, :tid, :lid, 70, 'WARM', 'prior_score',
                    'Existing score row before outbox completion.', 1, 'mock-qualify-v1'
                )
                """
            ),
            {"id": uuid.uuid4(), "tid": tenant_id, "lid": conflict_lead_id},
        )

    qualify_lead.apply_async(
        kwargs={
            "tenant_id": str(tenant_id),
            "lead_id": str(conflict_lead_id),
            "correlation_id": conflict_corr,
        },
        headers={"x_correlation_id": conflict_corr},
    )
    await _poll_lead_status(
        owner_engine, lead_id=conflict_lead_id, expected_statuses={"DISPATCH_PENDING", "DISPATCHED"}
    )
    c_res, c_obx, c_dlq = await _fetch_lead_artifacts(owner_engine, lead_id=conflict_lead_id)
    assert len(c_res) == 1
    assert len(c_obx) == 1
    assert c_dlq == []


@pytest.mark.integration
@pytest.mark.docker
async def test_qualify_concurrent_tasks_and_active_lease_make_one_llm_call(
    qualify_tenant: tuple[uuid.UUID, AsyncEngine],
) -> None:
    """Integration test: concurrent qualify tasks & held-lease leads do not double-call LLM."""
    tenant_id, owner_engine = qualify_tenant
    lead_id, corr_id = await _insert_lead(
        owner_engine, tenant_id=tenant_id, message="Concurrent claim TRIGGER_HOT"
    )

    def _enqueue() -> None:
        qualify_lead.apply_async(
            kwargs={
                "tenant_id": str(tenant_id),
                "lead_id": str(lead_id),
                "correlation_id": corr_id,
            },
            headers={"x_correlation_id": corr_id},
        )

    await asyncio.gather(asyncio.to_thread(_enqueue), asyncio.to_thread(_enqueue))
    await _poll_lead_status(
        owner_engine, lead_id=lead_id, expected_statuses={"DISPATCH_PENDING", "DISPATCHED"}
    )
    await asyncio.sleep(0.25)

    res, obx, _ = await _fetch_lead_artifacts(owner_engine, lead_id=lead_id)
    assert len(res) == 1
    assert len(obx) == 1
    assert await _get_mock_lead_calls(lead_id) == 1

    # Explicitly prove active lease blocks a second worker from claiming or calling LLM
    leased_lead_id, leased_corr = await _insert_lead(
        owner_engine,
        tenant_id=tenant_id,
        message="Active lease should block claim TRIGGER_HOT",
        lease_expires_at=datetime.now(timezone.utc) + timedelta(seconds=45),
    )
    blocked_res = qualify_lead.apply_async(
        kwargs={
            "tenant_id": str(tenant_id),
            "lead_id": str(leased_lead_id),
            "correlation_id": leased_corr,
        },
        ignore_result=False,
    )
    blocked_out = await asyncio.to_thread(blocked_res.get, timeout=10)
    assert blocked_out["status"] == "no_op"
    assert await _get_mock_lead_calls(leased_lead_id) == 0


@pytest.mark.integration
@pytest.mark.docker
async def test_qualify_deleted_lead_harmless_and_active_lease_not_stale(
    qualify_tenant: tuple[uuid.UUID, AsyncEngine],
) -> None:
    """Integration test: stale message for deleted lead no-ops; leased lead excluded from stale work."""
    tenant_id, owner_engine = qualify_tenant

    deleted_lead_id = uuid.uuid4()
    missing_res = qualify_lead.apply_async(
        kwargs={
            "tenant_id": str(tenant_id),
            "lead_id": str(deleted_lead_id),
        },
        ignore_result=False,
    )
    missing_out = await asyncio.to_thread(missing_res.get, timeout=10)
    assert missing_res.state == "SUCCESS"
    assert missing_out["status"] == "no_op"
    assert await _get_mock_lead_calls(deleted_lead_id) == 0

    now = datetime.now(timezone.utc)
    leased_old_id, _ = await _insert_lead(
        owner_engine,
        tenant_id=tenant_id,
        message="Old lead with active lease",
        lease_expires_at=now + timedelta(seconds=60),
        created_at=now - timedelta(seconds=120),
    )
    stale_old_id, _ = await _insert_lead(
        owner_engine,
        tenant_id=tenant_id,
        message="Old lead without lease",
        lease_expires_at=None,
        created_at=now - timedelta(seconds=120),
    )

    async with system_session() as session:
        discovered = (
            await session.execute(
                text(
                    """
                    SELECT tenant_id, entity_id, kind
                    FROM public.fn_discover_stale_work(
                        :ingested_before, :pending_before, :now, :batch_limit
                    )
                    """
                ),
                {
                    "ingested_before": now - timedelta(seconds=30),
                    "pending_before": now - timedelta(seconds=30),
                    "now": now,
                    "batch_limit": 200,
                },
            )
        ).mappings().all()

    discovered_ids = {uuid.UUID(str(r["entity_id"])) for r in discovered if r["kind"] == "stale_ingested"}
    assert leased_old_id not in discovered_ids
    assert stale_old_id in discovered_ids
