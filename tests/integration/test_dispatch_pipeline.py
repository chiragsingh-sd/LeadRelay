import asyncio
import hashlib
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
from app.tasks.dispatch import dispatch_outbox_event


def _owner_url() -> str:
    url = settings.TEST_DATABASE_OWNER_URL
    assert url, "TEST_DATABASE_OWNER_URL must be set for integration fixtures"
    return url


def _mock_crm_stats_url() -> str:
    base = settings.MOCK_CRM_URL.rsplit("/", 1)[0]
    return f"{base}/stats"


async def _get_crm_stats() -> dict[str, int]:
    async with httpx.AsyncClient(timeout=5.0) as client:
        resp = await client.get(_mock_crm_stats_url())
        assert resp.status_code == 200
        return resp.json()


async def _prime_mock_crm(delivery_id: uuid.UUID, times: int) -> None:
    """Send priming attempts to /mock-crm/leads (which returns 503 on calls 1-2, 200 on 3)."""
    async with httpx.AsyncClient(timeout=5.0) as client:
        for _ in range(times):
            resp = await client.post(
                settings.MOCK_CRM_URL,
                json={"primed": True},
                headers={"X-Delivery-ID": str(delivery_id)},
            )
            assert resp.status_code in (503, 200)


_ENGINE_TENANTS: WeakKeyDictionary[AsyncEngine, list[uuid.UUID]] = WeakKeyDictionary()


@pytest.fixture
async def dispatch_owner_engine() -> AsyncIterator[AsyncEngine]:
    engine = create_async_engine(_owner_url(), poolclass=NullPool)
    created_tenants: list[uuid.UUID] = []
    _ENGINE_TENANTS[engine] = created_tenants
    try:
        yield engine
    finally:
        async with engine.begin() as conn:
            for tid in created_tenants:
                await conn.execute(text("DELETE FROM tenants WHERE id = :id"), {"id": tid})
        _ENGINE_TENANTS.pop(engine, None)
        await engine.dispose()


async def _seed_tenant_lead_outbox(
    engine: AsyncEngine,
    *,
    crm_webhook_url: str | None = "http://mock_upstreams:8001/mock-crm/leads",
    lead_status: str = "DISPATCH_PENDING",
    outbox_status: str = "PENDING",
    attempt_count: int = 0,
    attempt_floor: int = 0,
    lease_expires_at: datetime | None = None,
    claimed_by: str | None = None,
    with_prior_attempts: int = 0,
) -> tuple[uuid.UUID, str, uuid.UUID, uuid.UUID, uuid.UUID, str]:
    tenant_id = uuid.uuid4()
    lead_id = uuid.uuid4()
    outbox_id = uuid.uuid4()
    delivery_id = uuid.uuid4()
    slug = f"disp-{tenant_id.hex[:8]}"
    api_key = f"key-{slug}"
    api_hash = hashlib.sha256(api_key.encode("utf-8")).hexdigest()
    corr_id = f"corr-disp-{lead_id.hex[:8]}"

    payload = {
        "payload_version": 1,
        "event_type": "LEAD_QUALIFIED",
        "tenant_id": str(tenant_id),
        "lead_id": str(lead_id),
        "external_lead_id": f"ext-disp-{lead_id.hex[:8]}",
        "name": "Dispatch Lead",
        "company": "DispatchCo",
        "email": "disp@example.com",
        "message": "Enterprise inquiry",
        "correlation_id": corr_id,
        "qualification": {
            "score": 88,
            "tier": "HOT",
            "intent_category": "enterprise_purchase",
            "reasoning": "Qualified decision maker.",
            "attempts_used": 1,
            "model_name": "mock-qualify-v1",
        },
    }

    async with engine.begin() as conn:
        await conn.execute(
            text(
                """
                INSERT INTO tenants (
                    id, slug, name, webhook_secret, crm_webhook_url, api_key_hash, is_active
                )
                VALUES (
                    :id, :slug, :name, 'whsec_disp_test', :crm_url, :api_hash, true
                )
                """
            ),
            {
                "id": tenant_id,
                "slug": slug,
                "name": "Dispatch Test Tenant",
                "crm_url": crm_webhook_url,
                "api_hash": api_key and api_hash,
            },
        )
        _ENGINE_TENANTS.setdefault(engine, []).append(tenant_id)

        await conn.execute(
            text(
                """
                INSERT INTO leads (
                    id, tenant_id, external_lead_id, name, company, email,
                    message, status, correlation_id
                )
                VALUES (
                    :id, :tid, :ext, 'Dispatch Lead', 'DispatchCo', 'disp@example.com',
                    'Enterprise inquiry', :status, :corr
                )
                """
            ),
            {
                "id": lead_id,
                "tid": tenant_id,
                "ext": f"ext-disp-{lead_id.hex[:8]}",
                "status": lead_status,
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
                    :status, :attempt_count, :attempt_floor, :lease_exp, :claimed_by
                )
                """
            ),
            {
                "oid": outbox_id,
                "tid": tenant_id,
                "lid": lead_id,
                "payload": json.dumps(payload),
                "del_id": delivery_id,
                "status": outbox_status,
                "attempt_count": attempt_count,
                "attempt_floor": attempt_floor,
                "lease_exp": lease_expires_at,
                "claimed_by": claimed_by,
            },
        )

        now = datetime.now(timezone.utc)
        for idx in range(1, with_prior_attempts + 1):
            await conn.execute(
                text(
                    """
                    INSERT INTO delivery_attempts (
                        id, tenant_id, outbox_event_id, attempt_number,
                        started_at, finished_at, http_status, error_class,
                        error_detail, latency_ms, correlation_id
                    )
                    VALUES (
                        :id, :tid, :oid, :attempt_num,
                        :started, :finished, 503, 'TransientCRMError',
                        'prior attempt', 10, :corr
                    )
                    """
                ),
                {
                    "id": uuid.uuid4(),
                    "tid": tenant_id,
                    "oid": outbox_id,
                    "attempt_num": idx,
                    "started": now - timedelta(seconds=10),
                    "finished": now - timedelta(seconds=9),
                    "corr": corr_id,
                },
            )

    return tenant_id, api_key, lead_id, outbox_id, delivery_id, corr_id


async def _poll_outbox_state(
    engine: AsyncEngine,
    *,
    outbox_id: uuid.UUID,
    expected_statuses: set[str],
    timeout_seconds: float = 15.0,
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_seconds
    last_row: dict[str, Any] | None = None
    while time.monotonic() < deadline:
        async with engine.connect() as conn:
            row = (
                await conn.execute(
                    text("SELECT * FROM outbox_events WHERE id = :oid"),
                    {"oid": outbox_id},
                )
            ).mappings().one_or_none()
        if row is not None:
            last_row = dict(row)
            if str(last_row["status"]) in expected_statuses:
                return last_row
        await asyncio.sleep(0.05)
    raise AssertionError(
        f"Timed out waiting for outbox {outbox_id} in {expected_statuses}; last={last_row}"
    )


async def _fetch_lead_and_attempts(
    engine: AsyncEngine,
    *,
    lead_id: uuid.UUID,
    outbox_id: uuid.UUID,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    async with engine.connect() as conn:
        lead_row = dict(
            (
                await conn.execute(
                    text("SELECT * FROM leads WHERE id = :lid"),
                    {"lid": lead_id},
                )
            ).mappings().one()
        )
        attempts = [
            dict(r)
            for r in (
                await conn.execute(
                    text(
                        """
                        SELECT *
                        FROM delivery_attempts
                        WHERE outbox_event_id = :oid
                        ORDER BY attempt_number ASC
                        """
                    ),
                    {"oid": outbox_id},
                )
            ).mappings().all()
        ]
    return lead_row, attempts


@pytest.mark.integration
@pytest.mark.docker
async def test_dispatch_happy_path_single_200_delivery(
    dispatch_owner_engine: AsyncEngine,
) -> None:
    """Integration test: PENDING outbox delivers 200, writes 1 attempt row, moves lead DISPATCHED."""
    tenant_id, _, lead_id, outbox_id, delivery_id, corr_id = await _seed_tenant_lead_outbox(
        dispatch_owner_engine
    )
    # Mock CRM returns 503 on calls 1-2 for a delivery_id and 200 on call 3.
    await _prime_mock_crm(delivery_id, times=2)
    stats_before = await _get_crm_stats()

    dispatch_outbox_event.apply_async(
        kwargs={
            "tenant_id": str(tenant_id),
            "outbox_event_id": str(outbox_id),
            "lead_id": str(lead_id),
            "correlation_id": corr_id,
        },
        headers={"x_correlation_id": corr_id},
    )

    outbox = await _poll_outbox_state(
        dispatch_owner_engine, outbox_id=outbox_id, expected_statuses={"DELIVERED"}
    )
    lead, attempts = await _fetch_lead_and_attempts(
        dispatch_owner_engine, lead_id=lead_id, outbox_id=outbox_id
    )
    stats_after = await _get_crm_stats()

    assert outbox["attempt_count"] == 1
    assert outbox["last_http_status"] == 200
    assert outbox["last_error"] is None
    assert outbox["claimed_by"] is None
    assert outbox["lease_expires_at"] is None
    assert lead["status"] == "DISPATCHED"

    assert len(attempts) == 1
    assert attempts[0]["attempt_number"] == 1
    assert attempts[0]["http_status"] == 200
    assert attempts[0]["error_class"] is None
    assert attempts[0]["correlation_id"] == corr_id
    assert int(attempts[0]["latency_ms"]) >= 0
    assert stats_after["total_attempts"] - stats_before["total_attempts"] == 1


@pytest.mark.integration
@pytest.mark.docker
async def test_dispatch_concurrent_duplicate_tasks_execute_once(
    dispatch_owner_engine: AsyncEngine,
) -> None:
    """Integration test: two simultaneous dispatch tasks result in exactly 1 attempt & 1 CRM call."""
    tenant_id, _, lead_id, outbox_id, delivery_id, corr_id = await _seed_tenant_lead_outbox(
        dispatch_owner_engine
    )
    await _prime_mock_crm(delivery_id, times=2)
    stats_before = await _get_crm_stats()

    def _enqueue() -> None:
        dispatch_outbox_event.apply_async(
            kwargs={
                "tenant_id": str(tenant_id),
                "outbox_event_id": str(outbox_id),
                "lead_id": str(lead_id),
                "correlation_id": corr_id,
            },
            headers={"x_correlation_id": corr_id},
        )

    await asyncio.gather(asyncio.to_thread(_enqueue), asyncio.to_thread(_enqueue))
    outbox = await _poll_outbox_state(
        dispatch_owner_engine, outbox_id=outbox_id, expected_statuses={"DELIVERED"}
    )
    await asyncio.sleep(0.25)

    lead, attempts = await _fetch_lead_and_attempts(
        dispatch_owner_engine, lead_id=lead_id, outbox_id=outbox_id
    )
    stats_after = await _get_crm_stats()

    assert outbox["attempt_count"] == 1
    assert lead["status"] == "DISPATCHED"
    assert len(attempts) == 1
    assert stats_after["total_attempts"] - stats_before["total_attempts"] == 1
    assert stats_after["duplicate_conflicts"] == stats_before["duplicate_conflicts"]


@pytest.mark.integration
@pytest.mark.docker
async def test_dispatch_503_retries_then_delivers_monotonically(
    dispatch_owner_engine: AsyncEngine,
) -> None:
    """Integration test: live mock CRM 503->503->200 records attempts 1..3 and delivers."""
    tenant_id, _, lead_id, outbox_id, _, corr_id = await _seed_tenant_lead_outbox(
        dispatch_owner_engine
    )

    dispatch_outbox_event.apply_async(
        kwargs={
            "tenant_id": str(tenant_id),
            "outbox_event_id": str(outbox_id),
            "lead_id": str(lead_id),
            "correlation_id": corr_id,
        },
        headers={"x_correlation_id": corr_id},
    )

    outbox = await _poll_outbox_state(
        dispatch_owner_engine, outbox_id=outbox_id, expected_statuses={"DELIVERED"}
    )
    lead, attempts = await _fetch_lead_and_attempts(
        dispatch_owner_engine, lead_id=lead_id, outbox_id=outbox_id
    )

    assert outbox["attempt_count"] == 3
    assert outbox["last_http_status"] == 200
    assert lead["status"] == "DISPATCHED"
    assert [a["attempt_number"] for a in attempts] == [1, 2, 3]
    assert [a["http_status"] for a in attempts] == [503, 503, 200]
    assert attempts[0]["error_class"] == "TransientCRMError"
    assert attempts[1]["error_class"] == "TransientCRMError"
    assert attempts[2]["error_class"] is None


@pytest.mark.integration
@pytest.mark.docker
async def test_dispatch_permanent_4xx_and_missing_crm_url_fail_without_retry(
    dispatch_owner_engine: AsyncEngine,
) -> None:
    """Integration test: permanent 404 and NULL crm_webhook_url move to FAILED / DISPATCH_FAILED."""
    # Case A: Permanent 404 on mock_upstreams
    t404, _, lead_404, outbox_404, _, corr_404 = await _seed_tenant_lead_outbox(
        dispatch_owner_engine,
        crm_webhook_url="http://mock_upstreams:8001/mock-crm/nonexistent",
    )
    dispatch_outbox_event.apply_async(
        kwargs={
            "tenant_id": str(t404),
            "outbox_event_id": str(outbox_404),
            "lead_id": str(lead_404),
            "correlation_id": corr_404,
        },
        headers={"x_correlation_id": corr_404},
    )
    obx_404 = await _poll_outbox_state(
        dispatch_owner_engine, outbox_id=outbox_404, expected_statuses={"FAILED"}
    )
    lead_row_404, attempts_404 = await _fetch_lead_and_attempts(
        dispatch_owner_engine, lead_id=lead_404, outbox_id=outbox_404
    )
    assert obx_404["attempt_count"] == 1
    assert obx_404["last_http_status"] == 404
    assert lead_row_404["status"] == "DISPATCH_FAILED"
    assert len(attempts_404) == 1
    assert attempts_404[0]["error_class"] == "PermanentCRMError"

    # Case B: NULL crm_webhook_url fails closed with last_error='no_crm_url' and zero HTTP calls
    t_null, _, lead_null, outbox_null, _, corr_null = await _seed_tenant_lead_outbox(
        dispatch_owner_engine,
        crm_webhook_url=None,
    )
    dispatch_outbox_event.apply_async(
        kwargs={
            "tenant_id": str(t_null),
            "outbox_event_id": str(outbox_null),
            "lead_id": str(lead_null),
            "correlation_id": corr_null,
        },
        headers={"x_correlation_id": corr_null},
    )
    obx_null = await _poll_outbox_state(
        dispatch_owner_engine, outbox_id=outbox_null, expected_statuses={"FAILED"}
    )
    lead_row_null, attempts_null = await _fetch_lead_and_attempts(
        dispatch_owner_engine, lead_id=lead_null, outbox_id=outbox_null
    )
    assert obx_null["last_error"] == "no_crm_url"
    assert lead_row_null["status"] == "DISPATCH_FAILED"
    assert attempts_null == []


@pytest.mark.integration
@pytest.mark.docker
async def test_dispatch_exhausted_503_then_replay_continues_monotonically(
    dispatch_owner_engine: AsyncEngine,
) -> None:
    """Integration test: exhausting CRM_MAX_ATTEMPTS marks FAILED, then replay succeeds with same delivery_id."""
    # Start at attempt_count=3 (budget=5 -> remaining=2 -> calls #1 and #2 at mock CRM both return 503).
    tenant_id, api_key, lead_id, outbox_id, delivery_id, corr_id = (
        await _seed_tenant_lead_outbox(
            dispatch_owner_engine,
            attempt_count=3,
            attempt_floor=0,
            with_prior_attempts=3,
        )
    )

    dispatch_outbox_event.apply_async(
        kwargs={
            "tenant_id": str(tenant_id),
            "outbox_event_id": str(outbox_id),
            "lead_id": str(lead_id),
            "correlation_id": corr_id,
        },
        headers={"x_correlation_id": corr_id},
    )

    failed_outbox = await _poll_outbox_state(
        dispatch_owner_engine, outbox_id=outbox_id, expected_statuses={"FAILED"}
    )
    failed_lead, attempts_before_replay = await _fetch_lead_and_attempts(
        dispatch_owner_engine, lead_id=lead_id, outbox_id=outbox_id
    )
    assert failed_outbox["attempt_count"] == 5
    assert failed_outbox["last_http_status"] == 503
    assert failed_lead["status"] == "DISPATCH_FAILED"
    assert [a["attempt_number"] for a in attempts_before_replay] == [1, 2, 3, 4, 5]

    # Replay via live Stage 7 API endpoint; resets floor=5 and triggers call #3 on mock CRM -> 200!
    async with httpx.AsyncClient(base_url="http://127.0.0.1:8000", timeout=10.0) as client:
        replay_resp = await client.post(
            f"/v1/leads/{lead_id}/replay",
            headers={"X-API-Key": api_key},
        )
    assert replay_resp.status_code == 202
    assert replay_resp.json()["delivery_id"] == str(delivery_id)
    assert replay_resp.json()["replay_count"] == 1

    delivered_outbox = await _poll_outbox_state(
        dispatch_owner_engine, outbox_id=outbox_id, expected_statuses={"DELIVERED"}
    )
    delivered_lead, attempts_after_replay = await _fetch_lead_and_attempts(
        dispatch_owner_engine, lead_id=lead_id, outbox_id=outbox_id
    )

    assert uuid.UUID(str(delivered_outbox["delivery_id"])) == delivery_id
    assert delivered_outbox["attempt_count"] == 6
    assert delivered_outbox["attempt_floor"] == 5
    assert delivered_outbox["replay_count"] == 1
    assert delivered_outbox["last_http_status"] == 200
    assert delivered_lead["status"] == "DISPATCHED"
    assert [a["attempt_number"] for a in attempts_after_replay] == [1, 2, 3, 4, 5, 6]
    assert attempts_after_replay[-1]["http_status"] == 200


@pytest.mark.integration
@pytest.mark.docker
async def test_dispatch_crash_p4_reclaims_expired_inflight_and_handles_409_dup(
    dispatch_owner_engine: AsyncEngine,
) -> None:
    """Integration test: expired IN_FLIGHT row reclaims cleanly (P4), and 409 duplicate ack succeeds (P5)."""
    # Crash Point P4: worker died after claiming IN_FLIGHT (attempt_count=1) and lease expired
    expired_at = datetime.now(timezone.utc) - timedelta(seconds=60)
    tenant_id, _, lead_id, outbox_id, delivery_id, corr_id = await _seed_tenant_lead_outbox(
        dispatch_owner_engine,
        outbox_status="IN_FLIGHT",
        attempt_count=1,
        attempt_floor=0,
        lease_expires_at=expired_at,
        claimed_by="crashed-worker:deadbeef",
        with_prior_attempts=1,
    )
    await _prime_mock_crm(delivery_id, times=2)

    dispatch_outbox_event.apply_async(
        kwargs={
            "tenant_id": str(tenant_id),
            "outbox_event_id": str(outbox_id),
            "lead_id": str(lead_id),
            "correlation_id": corr_id,
        },
        headers={"x_correlation_id": corr_id},
    )

    reclaimed_outbox = await _poll_outbox_state(
        dispatch_owner_engine, outbox_id=outbox_id, expected_statuses={"DELIVERED"}
    )
    reclaimed_lead, reclaimed_attempts = await _fetch_lead_and_attempts(
        dispatch_owner_engine, lead_id=lead_id, outbox_id=outbox_id
    )
    assert reclaimed_outbox["attempt_count"] == 2
    assert reclaimed_outbox["last_http_status"] == 200
    assert reclaimed_outbox["claimed_by"] is None
    assert reclaimed_outbox["lease_expires_at"] is None
    assert reclaimed_lead["status"] == "DISPATCHED"
    assert [a["attempt_number"] for a in reclaimed_attempts] == [1, 2]
    assert reclaimed_attempts[1]["http_status"] == 200

    # Active non-expired IN_FLIGHT lease must NOT be reclaimed
    t_act, _, l_act, o_act, _, c_act = await _seed_tenant_lead_outbox(
        dispatch_owner_engine,
        outbox_status="IN_FLIGHT",
        attempt_count=1,
        lease_expires_at=datetime.now(timezone.utc) + timedelta(seconds=60),
        claimed_by="live-worker:active1234",
    )
    act_res = dispatch_outbox_event.apply_async(
        kwargs={
            "tenant_id": str(t_act),
            "outbox_event_id": str(o_act),
            "lead_id": str(l_act),
            "correlation_id": c_act,
        },
        ignore_result=False,
    )
    act_out = await asyncio.to_thread(act_res.get, timeout=10)
    assert act_out["status"] == "no_op"

    # Crash Point P5: CRM already synced delivery_id (3 prior calls -> call #4 returns 409 duplicate)
    t_p5, _, l_p5, o_p5, d_p5, c_p5 = await _seed_tenant_lead_outbox(dispatch_owner_engine)
    await _prime_mock_crm(d_p5, times=3)
    dispatch_outbox_event.apply_async(
        kwargs={
            "tenant_id": str(t_p5),
            "outbox_event_id": str(o_p5),
            "lead_id": str(l_p5),
            "correlation_id": c_p5,
        },
        headers={"x_correlation_id": c_p5},
    )
    p5_outbox = await _poll_outbox_state(
        dispatch_owner_engine, outbox_id=o_p5, expected_statuses={"DELIVERED"}
    )
    p5_lead, _ = await _fetch_lead_and_attempts(
        dispatch_owner_engine, lead_id=l_p5, outbox_id=o_p5
    )
    assert p5_outbox["last_http_status"] == 409
    assert p5_lead["status"] == "DISPATCHED"
