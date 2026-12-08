import asyncio
import hashlib
import json
import uuid
from dataclasses import dataclass

import pytest
import redis.asyncio as aioredis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from sqlalchemy.pool import NullPool

from app.celery_app import celery_app
from app.config import settings
from app.db.session import dispose_runtime_engines, system_session
from app.tasks.base import _LeadRelayBaseTask
from app.tasks.dispatch import dispatch_outbox_event
from app.tasks.maintenance import reconcile_stale_work
from app.tasks.qualify import qualify_lead


@dataclass(frozen=True)
class SeededCeleryData:
    tenant_a_id: uuid.UUID
    lead_a_id: uuid.UUID
    outbox_a_id: uuid.UUID
    tenant_b_id: uuid.UUID
    lead_b_id: uuid.UUID
    owner_engine: AsyncEngine


def _owner_url() -> str:
    url = settings.TEST_DATABASE_OWNER_URL
    assert url, "TEST_DATABASE_OWNER_URL must be set for integration fixture setup"
    return url


@pytest.fixture
async def seeded_celery_data() -> SeededCeleryData:
    owner_engine = create_async_engine(_owner_url(), poolclass=NullPool)
    tenant_a_id = uuid.uuid4()
    tenant_b_id = uuid.uuid4()
    lead_a_id = uuid.uuid4()
    lead_b_id = uuid.uuid4()
    outbox_a_id = uuid.uuid4()

    async with owner_engine.begin() as conn:
        for tid, label in ((tenant_a_id, "celery-a"), (tenant_b_id, "celery-b")):
            slug = f"{label}-{tid.hex[:8]}"
            await conn.execute(
                text(
                    """
                    INSERT INTO tenants (
                        id, slug, name, webhook_secret, crm_webhook_url, api_key_hash, is_active
                    )
                    VALUES (
                        :id, :slug, :name, 'local_test_whsec',
                        'http://mock_upstreams:8001/mock-crm/leads', :api_hash, true
                    )
                    """
                ),
                {
                    "id": tid,
                    "slug": slug,
                    "name": f"Celery Test Tenant {label}",
                    "api_hash": hashlib.sha256(slug.encode("utf-8")).hexdigest(),
                },
            )

        for lid, tid, ext in (
            (lead_a_id, tenant_a_id, f"ext-cel-a-{lead_a_id.hex[:8]}"),
            (lead_b_id, tenant_b_id, f"ext-cel-b-{lead_b_id.hex[:8]}"),
        ):
            await conn.execute(
                text(
                    """
                    INSERT INTO leads (
                        id, tenant_id, external_lead_id, name, company, email,
                        message, status, correlation_id
                    )
                    VALUES (
                        :id, :tid, :ext, 'Celery Lead', 'CeleryCo', 'cel@example.com',
                        'Test lead', 'INGESTED', :corr
                    )
                    """
                ),
                {"id": lid, "tid": tid, "ext": ext, "corr": f"corr-{ext}"},
            )

        await conn.execute(
            text(
                """
                INSERT INTO outbox_events (
                    id, tenant_id, lead_id, event_type, payload, delivery_id, status
                )
                VALUES (
                    :oid, :tid, :lid, 'LEAD_QUALIFIED', '{}'::jsonb, :del_id, 'PENDING'
                )
                """
            ),
            {
                "oid": outbox_a_id,
                "tid": tenant_a_id,
                "lid": lead_a_id,
                "del_id": uuid.uuid4(),
            },
        )

    try:
        yield SeededCeleryData(
            tenant_a_id=tenant_a_id,
            lead_a_id=lead_a_id,
            outbox_a_id=outbox_a_id,
            tenant_b_id=tenant_b_id,
            lead_b_id=lead_b_id,
            owner_engine=owner_engine,
        )
    finally:
        await dispose_runtime_engines()
        for tid in (tenant_a_id, tenant_b_id):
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


@pytest.mark.integration
@pytest.mark.docker
def test_celery_configuration_contracts() -> None:
    conf = celery_app.conf

    assert conf.task_serializer == "json"
    assert conf.result_serializer == "json"
    assert conf.accept_content == ["json"]
    assert "pickle" not in conf.accept_content

    assert conf.task_acks_late is True
    assert conf.task_reject_on_worker_lost is True
    assert conf.task_ignore_result is True
    assert 0 < int(conf.result_expires) <= 300
    assert conf.worker_prefetch_multiplier == 1

    assert (
        conf.broker_transport_options.get("visibility_timeout")
        == settings.CELERY_VISIBILITY_TIMEOUT_SECONDS
    )
    assert conf.broker_connection_retry_on_startup is True

    assert conf.task_routes == {
        "app.tasks.qualify.qualify_lead": {"queue": "qualification"},
        "app.tasks.dispatch.dispatch_outbox_event": {"queue": "dispatch"},
        "app.tasks.maintenance.reconcile_stale_work": {"queue": "maintenance"},
    }

    assert qualify_lead.soft_time_limit == settings.QUALIFY_SOFT_TIME_LIMIT_SECONDS
    assert qualify_lead.time_limit == settings.QUALIFY_HARD_TIME_LIMIT_SECONDS
    assert dispatch_outbox_event.soft_time_limit == settings.DISPATCH_SOFT_TIME_LIMIT_SECONDS
    assert dispatch_outbox_event.time_limit == settings.DISPATCH_HARD_TIME_LIMIT_SECONDS
    assert reconcile_stale_work.soft_time_limit == settings.RECONCILE_SOFT_TIME_LIMIT_SECONDS
    assert reconcile_stale_work.time_limit == settings.RECONCILE_HARD_TIME_LIMIT_SECONDS

    beat_entry = conf.beat_schedule["reconcile-stale-work"]
    assert beat_entry["task"] == "app.tasks.maintenance.reconcile_stale_work"
    assert beat_entry["schedule"] == float(settings.RECONCILE_INTERVAL_SECONDS)
    assert beat_entry["options"] == {
        "queue": "maintenance",
        "expires": float(settings.RECONCILE_INTERVAL_SECONDS * 2),
    }


def _inspect_qualify_total() -> int:
    stats = celery_app.control.inspect(timeout=2.0).stats() or {}
    return sum(
        int((info.get("total") or {}).get("app.tasks.qualify.qualify_lead", 0))
        for info in stats.values()
        if isinstance(info, dict)
    )


@pytest.mark.integration
@pytest.mark.docker
async def test_live_worker_tenant_scoping_and_context_cleanup(
    seeded_celery_data: SeededCeleryData,
) -> None:
    data = seeded_celery_data
    async_res = qualify_lead.apply_async(
        kwargs={
            "tenant_id": str(data.tenant_a_id),
            "lead_id": str(data.lead_a_id),
            "correlation_id": "corr-celery-stage8-a",
        },
        headers={"x_correlation_id": "corr-celery-stage8-a"},
        ignore_result=False,
    )
    result = await asyncio.to_thread(async_res.get, timeout=10)

    assert async_res.state == "SUCCESS"
    assert result["status"] == "qualified"
    assert result["observed_tenant_id"] == str(data.tenant_a_id)
    assert result["lead_status"] == "DISPATCH_PENDING"
    assert result["correlation_id"] == "corr-celery-stage8-a"
    assert uuid.UUID(result["outbox_event_id"])

    # Verify default task_ignore_result=True does not store task results in Redis
    ignored_before = await asyncio.to_thread(_inspect_qualify_total)
    ignored_res = qualify_lead.apply_async(
        kwargs={
            "tenant_id": str(data.tenant_a_id),
            "lead_id": str(data.lead_a_id),
        },
    )
    for _ in range(40):
        if await asyncio.to_thread(_inspect_qualify_total) >= ignored_before + 1:
            break
        await asyncio.sleep(0.05)

    backend_redis = aioredis.from_url(settings.CELERY_RESULT_BACKEND)
    try:
        stored_meta = await backend_redis.get(f"celery-task-meta-{ignored_res.id}")
        assert stored_meta is None
    finally:
        await backend_redis.aclose()

    # Verify Postgres runtime session outside the task has empty tenant context
    async with system_session() as session:
        setting = (
            await session.execute(
                text("SELECT pg_catalog.current_setting('app.current_tenant_id', true)")
            )
        ).scalar_one_or_none()
        visible_leads = (await session.execute(text("SELECT id FROM leads"))).all()
        assert setting in (None, "")
        assert visible_leads == []


@pytest.mark.integration
@pytest.mark.docker
async def test_live_worker_correlation_id_header_and_fallback(
    seeded_celery_data: SeededCeleryData,
) -> None:
    data = seeded_celery_data
    known_corr = f"corr-hdr-{uuid.uuid4().hex[:10]}"

    # Pass ONLY x_correlation_id header (no correlation_id kwarg) to prove Celery does not drop it
    header_res = qualify_lead.apply_async(
        kwargs={
            "tenant_id": str(data.tenant_a_id),
            "lead_id": str(data.lead_a_id),
        },
        headers={"x_correlation_id": known_corr},
        ignore_result=False,
    )
    header_out = await asyncio.to_thread(header_res.get, timeout=10)
    assert header_res.state == "SUCCESS"
    assert header_out["correlation_id"] == known_corr

    # Missing correlation_id (neither kwarg nor header) generates a fresh UUID4
    missing_res = qualify_lead.apply_async(
        kwargs={
            "tenant_id": str(data.tenant_a_id),
            "lead_id": str(data.lead_a_id),
        },
        ignore_result=False,
    )
    missing_out = await asyncio.to_thread(missing_res.get, timeout=10)
    assert missing_res.state == "SUCCESS"
    assert uuid.UUID(missing_out["correlation_id"]).version == 4

    # Invalid correlation_id (header/kwarg rejected by safe regex) generates a fresh UUID4
    invalid_val = "bad corr\nwith spaces!"
    invalid_res = qualify_lead.apply_async(
        kwargs={
            "tenant_id": str(data.tenant_a_id),
            "lead_id": str(data.lead_a_id),
            "correlation_id": invalid_val,
        },
        headers={"x_correlation_id": invalid_val},
        ignore_result=False,
    )
    invalid_out = await asyncio.to_thread(invalid_res.get, timeout=10)
    assert invalid_res.state == "SUCCESS"
    assert invalid_out["correlation_id"] != invalid_val
    assert uuid.UUID(invalid_out["correlation_id"]).version == 4


@pytest.mark.integration
@pytest.mark.docker
async def test_live_worker_cross_tenant_rls_isolation(
    seeded_celery_data: SeededCeleryData,
) -> None:
    data = seeded_celery_data
    async_res = qualify_lead.apply_async(
        kwargs={
            "tenant_id": str(data.tenant_a_id),
            "lead_id": str(data.lead_b_id),
            "correlation_id": "corr-celery-cross-tenant",
        },
        headers={"x_correlation_id": "corr-celery-cross-tenant"},
        ignore_result=False,
    )
    result = await asyncio.to_thread(async_res.get, timeout=10)

    assert async_res.state == "SUCCESS"
    assert result["status"] == "no_op"
    assert result["observed_tenant_id"] == str(data.tenant_a_id)


@pytest.mark.integration
@pytest.mark.docker
async def test_live_worker_rejects_malformed_uuids_without_retry(
    seeded_celery_data: SeededCeleryData,
) -> None:
    data = seeded_celery_data
    assert not getattr(_LeadRelayBaseTask, "autoretry_for", ()), (
        "_LeadRelayBaseTask must not configure blanket autoretry_for"
    )
    assert not getattr(qualify_lead, "autoretry_for", ()), (
        "qualify_lead must not inherit blanket autoretry_for"
    )

    backend_redis = aioredis.from_url(settings.CELERY_RESULT_BACKEND)
    try:
        total_before = await asyncio.to_thread(_inspect_qualify_total)
        bad_tenant_res = qualify_lead.apply_async(
            kwargs={
                "tenant_id": "not-a-uuid",
                "lead_id": str(data.lead_a_id),
            },
            ignore_result=False,
        )
        with pytest.raises(ValueError) as exc_tenant:
            await asyncio.to_thread(bad_tenant_res.get, timeout=10)
        assert type(exc_tenant.value) is ValueError
        assert bad_tenant_res.state == "FAILURE"

        raw_meta_tenant = await backend_redis.get(f"celery-task-meta-{bad_tenant_res.id}")
        assert raw_meta_tenant is not None
        meta_tenant = json.loads(raw_meta_tenant.decode("utf-8"))
        assert meta_tenant["status"] == "FAILURE"
        assert meta_tenant["result"]["exc_type"] == "ValueError"
        assert meta_tenant.get("children", []) == []
        tb_tenant = meta_tenant.get("traceback") or ""
        assert "_validate_uuid_arguments" in tb_tenant
        assert "app/tasks/qualify.py" not in tb_tenant
        assert await asyncio.to_thread(_inspect_qualify_total) - total_before == 1

        total_before_lead = await asyncio.to_thread(_inspect_qualify_total)
        bad_lead_res = qualify_lead.apply_async(
            kwargs={
                "tenant_id": str(data.tenant_a_id),
                "lead_id": "bad-uuid",
            },
            ignore_result=False,
        )
        with pytest.raises(ValueError) as exc_lead:
            await asyncio.to_thread(bad_lead_res.get, timeout=10)
        assert type(exc_lead.value) is ValueError
        assert bad_lead_res.state == "FAILURE"

        raw_meta_lead = await backend_redis.get(f"celery-task-meta-{bad_lead_res.id}")
        assert raw_meta_lead is not None
        meta_lead = json.loads(raw_meta_lead.decode("utf-8"))
        assert meta_lead["status"] == "FAILURE"
        assert meta_lead["result"]["exc_type"] == "ValueError"
        assert meta_lead.get("children", []) == []
        tb_lead = meta_lead.get("traceback") or ""
        assert "_validate_uuid_arguments" in tb_lead
        assert "app/tasks/qualify.py" not in tb_lead
        assert await asyncio.to_thread(_inspect_qualify_total) - total_before_lead == 1
    finally:
        await backend_redis.aclose()


@pytest.mark.integration
@pytest.mark.docker
async def test_live_worker_deleted_or_missing_entities_no_op_cleanly(
    seeded_celery_data: SeededCeleryData,
) -> None:
    data = seeded_celery_data

    missing_lead_res = qualify_lead.apply_async(
        kwargs={
            "tenant_id": str(data.tenant_a_id),
            "lead_id": str(uuid.uuid4()),
        },
        ignore_result=False,
    )
    missing_lead_out = await asyncio.to_thread(missing_lead_res.get, timeout=10)
    assert missing_lead_res.state == "SUCCESS"
    assert missing_lead_out["status"] == "no_op"

    missing_outbox_res = dispatch_outbox_event.apply_async(
        kwargs={
            "tenant_id": str(data.tenant_a_id),
            "outbox_event_id": str(uuid.uuid4()),
            "lead_id": str(data.lead_a_id),
        },
        ignore_result=False,
    )
    missing_outbox_out = await asyncio.to_thread(missing_outbox_res.get, timeout=10)
    assert missing_outbox_res.state == "SUCCESS"
    assert missing_outbox_out["status"] == "no_op"

    existing_outbox_res = dispatch_outbox_event.apply_async(
        kwargs={
            "tenant_id": str(data.tenant_a_id),
            "outbox_event_id": str(data.outbox_a_id),
            "lead_id": str(data.lead_a_id),
            "correlation_id": "corr-dispatch-found",
        },
        headers={"x_correlation_id": "corr-dispatch-found"},
        ignore_result=False,
    )
    # Mock CRM fails 503 on calls 1-2 then succeeds 200 on call 3; wait for delivery completion
    deadline = asyncio.get_running_loop().time() + 10.0
    delivered_row = None
    while asyncio.get_running_loop().time() < deadline:
        async with data.owner_engine.connect() as conn:
            row = (
                await conn.execute(
                    text("SELECT status, attempt_count FROM outbox_events WHERE id = :oid"),
                    {"oid": data.outbox_a_id},
                )
            ).mappings().one_or_none()
        if row is not None and str(row["status"]) == "DELIVERED":
            delivered_row = dict(row)
            break
        await asyncio.sleep(0.05)

    assert delivered_row is not None
    assert delivered_row["status"] == "DELIVERED"
    assert existing_outbox_res.id is not None


@pytest.mark.integration
@pytest.mark.docker
async def test_live_worker_reconcile_stale_work_system_session_roundtrip(
    seeded_celery_data: SeededCeleryData,
) -> None:
    async_res = reconcile_stale_work.apply_async(ignore_result=False)
    result = await asyncio.to_thread(async_res.get, timeout=10)

    assert async_res.state == "SUCCESS"
    assert result["status"] == "ok"
    assert result["observed_tenant_id"] == ""
    assert isinstance(result["candidates"], int)
