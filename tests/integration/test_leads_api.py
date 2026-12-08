import asyncio
import hashlib
import threading
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

import httpx
import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from sqlalchemy.pool import NullPool

from app.config import settings
from app.db.session import dispose_runtime_engines
from app.main import app
from app.services import lead_service


@dataclass(frozen=True)
class SeededLeadsApiData:
    tenant_a_id: uuid.UUID
    tenant_a_api_key: str
    tenant_b_id: uuid.UUID
    tenant_b_api_key: str
    a_lead_ingested_id: uuid.UUID
    a_lead_dispatched_id: uuid.UUID
    a_lead_failed_id: uuid.UUID
    a_failed_outbox_id: uuid.UUID
    a_failed_delivery_id: uuid.UUID
    a_failed_attempt_count: int
    a_ordered_lead_ids: list[uuid.UUID]
    b_lead_failed_id: uuid.UUID
    owner_engine: AsyncEngine


# ---------------------------------------------------------------------------
# Isolated owner-only fixture helpers (setup, teardown & DB verification only)
# ---------------------------------------------------------------------------


def _owner_url() -> str:
    url = settings.TEST_DATABASE_OWNER_URL
    assert url, "TEST_DATABASE_OWNER_URL must be set for integration fixture setup"
    return url


async def _owner_read_replay_state(
    owner_engine: AsyncEngine,
    *,
    lead_id: uuid.UUID,
    outbox_id: uuid.UUID,
) -> tuple[str, dict[str, object]]:
    async with owner_engine.connect() as conn:
        lead_status = (
            await conn.execute(
                text("SELECT status FROM leads WHERE id = :id"),
                {"id": lead_id},
            )
        ).scalar_one()
        outbox_row = (
            await conn.execute(
                text(
                    """
                    SELECT status, delivery_id, attempt_count, attempt_floor,
                           replay_count, claimed_by, lease_expires_at
                    FROM outbox_events
                    WHERE id = :id
                    """
                ),
                {"id": outbox_id},
            )
        ).mappings().one()
        return str(lead_status), dict(outbox_row)


@pytest.fixture
async def seeded_leads_api_data() -> SeededLeadsApiData:
    owner_engine = create_async_engine(_owner_url(), poolclass=NullPool)
    tenant_a_id = uuid.uuid4()
    tenant_a_key = f"local_test_leads_key_a_{tenant_a_id.hex}"
    tenant_b_id = uuid.uuid4()
    tenant_b_key = f"local_test_leads_key_b_{tenant_b_id.hex}"

    base_ts = datetime(2026, 12, 1, 12, 0, 0, tzinfo=timezone.utc)
    # Seed 5 leads for Tenant A covering:
    # - 1 INGESTED without qualification (newest)
    # - 2 DISPATCHED with identical timestamps (to verify keyset id tie-breaking!)
    # - 1 DISPATCH_FAILED (eligible for replay)
    # - 1 FAILED_PERMANENT without outbox
    a_ingested_id = uuid.uuid4()
    a_disp_1_id = uuid.uuid4()
    a_disp_2_id = uuid.uuid4()
    # Ensure deterministic tie order between two equal-timestamp rows
    disp_high_id, disp_low_id = (
        (a_disp_1_id, a_disp_2_id)
        if str(a_disp_1_id) > str(a_disp_2_id)
        else (a_disp_2_id, a_disp_1_id)
    )
    a_failed_id = uuid.uuid4()
    a_perm_failed_id = uuid.uuid4()

    a_failed_outbox_id = uuid.uuid4()
    a_failed_delivery_id = uuid.uuid4()
    a_failed_attempt_count = 5

    b_failed_id = uuid.uuid4()
    b_failed_outbox_id = uuid.uuid4()

    async with owner_engine.begin() as conn:
        for tid, slug, key in (
            (tenant_a_id, f"leads-api-a-{tenant_a_id.hex[:8]}", tenant_a_key),
            (tenant_b_id, f"leads-api-b-{tenant_b_id.hex[:8]}", tenant_b_key),
        ):
            await conn.execute(
                text(
                    """
                    INSERT INTO tenants (
                        id, slug, name, webhook_secret, crm_webhook_url, api_key_hash, is_active
                    )
                    VALUES (
                        :id, :slug, :name, 'local_test_wh_secret',
                        'http://mock_upstreams:8001/mock-crm/leads', :api_hash, true
                    )
                    """
                ),
                {
                    "id": tid,
                    "slug": slug,
                    "name": f"Leads API Tenant {slug}",
                    "api_hash": hashlib.sha256(key.encode("utf-8")).hexdigest(),
                },
            )

        lead_specs = [
            (
                a_ingested_id,
                tenant_a_id,
                "ext-a-ingested",
                "INGESTED",
                base_ts + timedelta(seconds=40),
            ),
            (
                disp_high_id,
                tenant_a_id,
                "ext-a-disp-1",
                "DISPATCHED",
                base_ts + timedelta(seconds=30),
            ),
            (
                disp_low_id,
                tenant_a_id,
                "ext-a-disp-2",
                "DISPATCHED",
                base_ts + timedelta(seconds=30),
            ),
            (
                a_failed_id,
                tenant_a_id,
                "ext-a-failed",
                "DISPATCH_FAILED",
                base_ts + timedelta(seconds=20),
            ),
            (
                a_perm_failed_id,
                tenant_a_id,
                "ext-a-perm",
                "FAILED_PERMANENT",
                base_ts + timedelta(seconds=10),
            ),
            (
                b_failed_id,
                tenant_b_id,
                "ext-b-failed",
                "DISPATCH_FAILED",
                base_ts + timedelta(seconds=50),
            ),
        ]
        for lid, tid, ext, st, ts in lead_specs:
            await conn.execute(
                text(
                    """
                    INSERT INTO leads (
                        id, tenant_id, external_lead_id, idempotency_key,
                        name, company, email, message, source_metadata, raw_payload,
                        status, correlation_id, created_at
                    )
                    VALUES (
                        :id, :tenant_id, :ext, :idem,
                        :name, 'TestCo', 'lead@example.com', 'Inbound message',
                        CAST(:source_metadata AS jsonb), CAST(:raw_payload AS jsonb),
                        :status, :corr, :created_at
                    )
                    """
                ),
                {
                    "id": lid,
                    "tenant_id": tid,
                    "ext": ext,
                    "idem": f"idem-{ext}",
                    "name": f"Lead {ext}",
                    "source_metadata": '{"utm": "test"}',
                    "raw_payload": '{"secret_raw": true}',
                    "status": st,
                    "corr": f"corr-{ext}",
                    "created_at": ts,
                },
            )

        # Qualifications: disp_high=HOT, disp_low=WARM, a_failed=HOT, b_failed=HOT
        for lid, tid, score, tier in (
            (disp_high_id, tenant_a_id, 92, "HOT"),
            (disp_low_id, tenant_a_id, 65, "WARM"),
            (a_failed_id, tenant_a_id, 88, "HOT"),
            (b_failed_id, tenant_b_id, 95, "HOT"),
        ):
            await conn.execute(
                text(
                    """
                    INSERT INTO qualification_results (
                        tenant_id, lead_id, score, tier, intent_category,
                        reasoning, attempts_used, model_name
                    )
                    VALUES (
                        :tid, :lid, :score, :tier, 'demo_request',
                        'Good fit', 1, 'mock-qualify-v1'
                    )
                    """
                ),
                {"tid": tid, "lid": lid, "score": score, "tier": tier},
            )

        # Outbox: disp_high=DELIVERED, a_failed=FAILED, b_failed=FAILED
        await conn.execute(
            text(
                """
                INSERT INTO outbox_events (
                    id, tenant_id, lead_id, event_type, payload, delivery_id,
                    status, attempt_count, attempt_floor, replay_count, last_http_status
                )
                VALUES (
                    :id, :tid, :lid, 'LEAD_QUALIFIED', '{}'::jsonb, :del_id,
                    'DELIVERED', 1, 0, 0, 200
                )
                """
            ),
            {"id": uuid.uuid4(), "tid": tenant_a_id, "lid": disp_high_id, "del_id": uuid.uuid4()},
        )
        await conn.execute(
            text(
                """
                INSERT INTO outbox_events (
                    id, tenant_id, lead_id, event_type, payload, delivery_id,
                    status, attempt_count, attempt_floor, replay_count,
                    claimed_by, lease_expires_at, last_http_status, last_error
                )
                VALUES (
                    :id, :tid, :lid, 'LEAD_QUALIFIED', '{}'::jsonb, :del_id,
                    'FAILED', :att, 0, 0,
                    'stale-worker:123', :lease, 503, 'ServiceUnavailable'
                )
                """
            ),
            {
                "id": a_failed_outbox_id,
                "tid": tenant_a_id,
                "lid": a_failed_id,
                "del_id": a_failed_delivery_id,
                "att": a_failed_attempt_count,
                "lease": base_ts,
            },
        )
        await conn.execute(
            text(
                """
                INSERT INTO outbox_events (
                    id, tenant_id, lead_id, event_type, payload, delivery_id,
                    status, attempt_count, attempt_floor, replay_count
                )
                VALUES (
                    :id, :tid, :lid, 'LEAD_QUALIFIED', '{}'::jsonb, :del_id,
                    'FAILED', 5, 0, 0
                )
                """
            ),
            {
                "id": b_failed_outbox_id,
                "tid": tenant_b_id,
                "lid": b_failed_id,
                "del_id": uuid.uuid4(),
            },
        )

    ordered_ids = [
        a_ingested_id,
        disp_high_id,
        disp_low_id,
        a_failed_id,
        a_perm_failed_id,
    ]
    try:
        yield SeededLeadsApiData(
            tenant_a_id=tenant_a_id,
            tenant_a_api_key=tenant_a_key,
            tenant_b_id=tenant_b_id,
            tenant_b_api_key=tenant_b_key,
            a_lead_ingested_id=a_ingested_id,
            a_lead_dispatched_id=disp_high_id,
            a_lead_failed_id=a_failed_id,
            a_failed_outbox_id=a_failed_outbox_id,
            a_failed_delivery_id=a_failed_delivery_id,
            a_failed_attempt_count=a_failed_attempt_count,
            a_ordered_lead_ids=ordered_ids,
            b_lead_failed_id=b_failed_id,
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


# ---------------------------------------------------------------------------
# Live ASGI + PostgreSQL Tenant Read & Replay Tests
# ---------------------------------------------------------------------------


@pytest.mark.integration
async def test_leads_routes_require_valid_api_key(
    seeded_leads_api_data: SeededLeadsApiData,
) -> None:
    data = seeded_leads_api_data
    routes = [
        ("GET", "/v1/leads"),
        ("GET", f"/v1/leads/{data.a_lead_ingested_id}"),
        ("POST", f"/v1/leads/{data.a_lead_failed_id}/replay"),
    ]
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        for method, path in routes:
            for headers in ({}, {"X-API-Key": "invalid-api-key"}):
                resp = await client.request(method, path, headers=headers)
                assert resp.status_code == 401


@pytest.mark.integration
async def test_list_leads_isolation_filtering_and_keyset_pagination(
    seeded_leads_api_data: SeededLeadsApiData,
) -> None:
    data = seeded_leads_api_data
    headers_a = {"X-API-Key": data.tenant_a_api_key}

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        # Unfiltered pagination across 3 pages (limit=2 over 5 items, including tied timestamps)
        collected_ids: list[uuid.UUID] = []
        cursor: str | None = None
        pages = 0
        while True:
            params: dict[str, object] = {"limit": 2}
            if cursor is not None:
                params["cursor"] = cursor
            resp = await client.get("/v1/leads", params=params, headers=headers_a)
            assert resp.status_code == 200
            body = resp.json()
            pages += 1
            for item in body["items"]:
                assert "raw_payload" not in item
                collected_ids.append(uuid.UUID(item["id"]))
            cursor = body["next_cursor"]
            if cursor is None:
                break

        assert pages == 3
        assert collected_ids == data.a_ordered_lead_ids
        assert data.b_lead_failed_id not in collected_ids

        # Filter by status=INGESTED (un-scored lead must still appear)
        resp_ing = await client.get(
            "/v1/leads", params={"status": "INGESTED"}, headers=headers_a
        )
        assert resp_ing.status_code == 200
        ing_items = resp_ing.json()["items"]
        assert [uuid.UUID(item["id"]) for item in ing_items] == [data.a_lead_ingested_id]
        assert ing_items[0]["qualification"] is None

        # Filter by tier=HOT (excludes Tenant B HOT lead)
        resp_hot = await client.get(
            "/v1/leads", params={"tier": "HOT"}, headers=headers_a
        )
        assert resp_hot.status_code == 200
        hot_ids = {uuid.UUID(item["id"]) for item in resp_hot.json()["items"]}
        assert hot_ids == {data.a_lead_dispatched_id, data.a_lead_failed_id}
        assert data.b_lead_failed_id not in hot_ids

        # Combined status + tier filter
        resp_combo = await client.get(
            "/v1/leads",
            params={"status": "DISPATCHED", "tier": "HOT"},
            headers=headers_a,
        )
        assert resp_combo.status_code == 200
        combo_ids = [uuid.UUID(item["id"]) for item in resp_combo.json()["items"]]
        assert combo_ids == [data.a_lead_dispatched_id]

        resp_combo_empty = await client.get(
            "/v1/leads",
            params={"status": "INGESTED", "tier": "HOT"},
            headers=headers_a,
        )
        assert resp_combo_empty.status_code == 200
        assert resp_combo_empty.json() == {"items": [], "next_cursor": None}

        # Invalid cursor over HTTP -> 422
        resp_bad_cursor = await client.get(
            "/v1/leads",
            params={"cursor": "not-a-valid-cursor"},
            headers=headers_a,
        )
        assert resp_bad_cursor.status_code == 422


@pytest.mark.integration
async def test_cross_tenant_detail_and_replay_return_identical_404_and_422_on_bad_uuid(
    seeded_leads_api_data: SeededLeadsApiData,
) -> None:
    data = seeded_leads_api_data
    headers_a = {"X-API-Key": data.tenant_a_api_key}
    random_id = uuid.uuid4()

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        # Malformed UUID -> 422
        bad_detail = await client.get("/v1/leads/not-a-uuid", headers=headers_a)
        assert bad_detail.status_code == 422
        bad_replay = await client.post("/v1/leads/not-a-uuid/replay", headers=headers_a)
        assert bad_replay.status_code == 422

        # Cross-tenant detail vs missing UUID -> identical 404 body
        cross_detail = await client.get(
            f"/v1/leads/{data.b_lead_failed_id}", headers=headers_a
        )
        miss_detail = await client.get(f"/v1/leads/{random_id}", headers=headers_a)
        assert cross_detail.status_code == 404
        assert miss_detail.status_code == 404
        assert cross_detail.json() == miss_detail.json() == {"detail": "Lead not found"}

        # Cross-tenant replay vs missing UUID -> identical 404 body
        cross_replay = await client.post(
            f"/v1/leads/{data.b_lead_failed_id}/replay", headers=headers_a
        )
        miss_replay = await client.post(
            f"/v1/leads/{random_id}/replay", headers=headers_a
        )
        assert cross_replay.status_code == 404
        assert miss_replay.status_code == 404
        assert cross_replay.json() == miss_replay.json() == {"detail": "Lead not found"}

        # Own detail returns expected fields without raw_payload or claimed_by
        own_detail = await client.get(
            f"/v1/leads/{data.a_lead_failed_id}", headers=headers_a
        )
        assert own_detail.status_code == 200
        detail_json = own_detail.json()
        assert "raw_payload" not in detail_json
        assert detail_json["outbox"] is not None
        assert "claimed_by" not in detail_json["outbox"]


@pytest.mark.integration
async def test_replay_rejects_non_failed_and_resets_failed_lead_safely(
    seeded_leads_api_data: SeededLeadsApiData,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    data = seeded_leads_api_data
    headers_a = {"X-API-Key": data.tenant_a_api_key}
    enqueued: list[tuple[uuid.UUID, uuid.UUID, uuid.UUID, str]] = []
    monkeypatch.setattr(
        lead_service,
        "_publish_dispatch_task",
        lambda tid, oid, lid, corr: enqueued.append((tid, oid, lid, corr)),
    )

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        # INGESTED and DISPATCHED leads are not eligible -> 409
        for non_failed_id in (data.a_lead_ingested_id, data.a_lead_dispatched_id):
            resp = await client.post(
                f"/v1/leads/{non_failed_id}/replay", headers=headers_a
            )
            assert resp.status_code == 409
        assert enqueued == []

        # DISPATCH_FAILED lead -> 202, guarded outbox reset, post-commit enqueue
        ok_resp = await client.post(
            f"/v1/leads/{data.a_lead_failed_id}/replay", headers=headers_a
        )
        assert ok_resp.status_code == 202
        ok_json = ok_resp.json()
        assert ok_json == {
            "lead_id": str(data.a_lead_failed_id),
            "outbox_event_id": str(data.a_failed_outbox_id),
            "delivery_id": str(data.a_failed_delivery_id),
            "status": "PENDING",
            "replay_count": 1,
        }

    assert len(enqueued) == 1
    assert enqueued[0] == (
        data.tenant_a_id,
        data.a_failed_outbox_id,
        data.a_lead_failed_id,
        "corr-ext-a-failed",
    )

    lead_status, outbox = await _owner_read_replay_state(
        data.owner_engine,
        lead_id=data.a_lead_failed_id,
        outbox_id=data.a_failed_outbox_id,
    )
    assert lead_status == "DISPATCH_PENDING"
    assert outbox["status"] == "PENDING"
    assert outbox["delivery_id"] == data.a_failed_delivery_id
    assert outbox["attempt_count"] == data.a_failed_attempt_count
    assert outbox["attempt_floor"] == data.a_failed_attempt_count
    assert outbox["replay_count"] == 1
    assert outbox["claimed_by"] is None
    assert outbox["lease_expires_at"] is None


@pytest.mark.integration
async def test_concurrent_double_replay_allows_exactly_one_winner(
    seeded_leads_api_data: SeededLeadsApiData,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    data = seeded_leads_api_data
    headers_a = {"X-API-Key": data.tenant_a_api_key}
    lock = threading.Lock()
    enqueued: list[tuple[uuid.UUID, uuid.UUID, uuid.UUID, str]] = []

    def _record_dispatch(
        tid: uuid.UUID, oid: uuid.UUID, lid: uuid.UUID, corr: str
    ) -> None:
        with lock:
            enqueued.append((tid, oid, lid, corr))

    monkeypatch.setattr(lead_service, "_publish_dispatch_task", _record_dispatch)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        responses = await asyncio.gather(
            *[
                client.post(
                    f"/v1/leads/{data.a_lead_failed_id}/replay", headers=headers_a
                )
                for _ in range(5)
            ]
        )

    statuses = [resp.status_code for resp in responses]
    assert statuses.count(202) == 1
    assert statuses.count(409) == 4
    winner_body = next(resp.json() for resp in responses if resp.status_code == 202)
    assert winner_body["replay_count"] == 1
    assert len(enqueued) == 1
