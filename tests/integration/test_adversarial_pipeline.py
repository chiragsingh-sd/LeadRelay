import asyncio
import hashlib
import hmac
import json
import time
import uuid
from collections import defaultdict
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Any
from weakref import WeakKeyDictionary

import httpx
import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from sqlalchemy.pool import NullPool

from app.config import settings
from app.tasks.dispatch import dispatch_outbox_event
from app.tasks.qualify import compute_delivery_id

_API_BASE_URL = "http://127.0.0.1:8000"


def _owner_url() -> str:
    url = settings.TEST_DATABASE_OWNER_URL
    assert url, "TEST_DATABASE_OWNER_URL must be set for integration tests"
    return url


def _mock_llm_stats_url() -> str:
    base = settings.MOCK_LLM_URL.rsplit("/", 1)[0]
    return f"{base}/stats"


def _mock_crm_deliveries_url() -> str:
    base = settings.MOCK_CRM_URL.rsplit("/", 1)[0]
    return f"{base}/deliveries"


@dataclass(frozen=True)
class AdversarialTenant:
    tenant_id: uuid.UUID
    slug: str
    webhook_secret: str
    api_key: str


_ENGINE_TENANTS: WeakKeyDictionary[AsyncEngine, list[uuid.UUID]] = WeakKeyDictionary()


@pytest.fixture
async def adv_owner_engine() -> AsyncIterator[AsyncEngine]:
    """Isolated owner DB engine that deletes all tenants seeded during the test."""
    engine = create_async_engine(_owner_url(), poolclass=NullPool)
    created_tenants: list[uuid.UUID] = []
    _ENGINE_TENANTS[engine] = created_tenants
    try:
        yield engine
    finally:
        for tid in reversed(_ENGINE_TENANTS.pop(engine, [])):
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


async def _create_tenant(engine: AsyncEngine, *, label: str) -> AdversarialTenant:
    tenant_id = uuid.uuid4()
    slug = f"adv-{label}-{tenant_id.hex[:8]}"
    webhook_secret = f"whsec_adv_{label}_{tenant_id.hex[:10]}"
    api_key = f"key_adv_{label}_{tenant_id.hex[:12]}"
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
                "name": f"Adversarial Tenant {label}",
                "whsec": webhook_secret,
                "crm_url": "http://mock_upstreams:8001/mock-crm/leads",
                "api_hash": api_hash,
            },
        )
    _ENGINE_TENANTS.setdefault(engine, []).append(tenant_id)
    return AdversarialTenant(
        tenant_id=tenant_id,
        slug=slug,
        webhook_secret=webhook_secret,
        api_key=api_key,
    )


def _sign_webhook(
    secret: str,
    raw_body: bytes,
    *,
    corr_id: str,
    idem_key: str,
) -> dict[str, str]:
    signature = hmac.new(secret.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()
    return {
        "Content-Type": "application/json",
        "X-LeadRelay-Signature": signature,
        "X-Idempotency-Key": idem_key,
        "X-Correlation-ID": corr_id,
    }


async def _poll_api_leads_terminal(
    client: httpx.AsyncClient,
    *,
    targets: list[tuple[uuid.UUID, str]],
    expected_statuses: set[str],
    timeout_seconds: float = 60.0,
) -> dict[uuid.UUID, dict[str, Any]]:
    """Poll GET /v1/leads/{lead_id} on the live API until all targets reach expected_statuses."""
    deadline = time.monotonic() + timeout_seconds
    results: dict[uuid.UUID, dict[str, Any]] = {}
    last_seen: dict[uuid.UUID, str] = {}

    while time.monotonic() < deadline:
        pending = [pair for pair in targets if pair[0] not in results]
        if not pending:
            return results

        responses = await asyncio.gather(
            *[
                client.get(f"/v1/leads/{lid}", headers={"X-API-Key": api_key})
                for lid, api_key in pending
            ]
        )
        for (lid, _), resp in zip(pending, responses, strict=True):
            assert resp.status_code == 200, (
                f"Unexpected GET /v1/leads/{lid} status={resp.status_code} body={resp.text}"
            )
            detail = resp.json()
            status_val = str(detail["status"])
            last_seen[lid] = status_val
            if status_val in expected_statuses:
                results[lid] = detail

        if len(results) == len(targets):
            return results
        await asyncio.sleep(0.25)

    missing = {str(lid): last_seen.get(lid) for lid, _ in targets if lid not in results}
    raise AssertionError(
        f"Timed out waiting for leads to reach {expected_statuses}: pending={missing}"
    )


async def _poll_db_lead_statuses(
    engine: AsyncEngine,
    *,
    lead_ids: list[uuid.UUID],
    expected_statuses: set[str],
    timeout_seconds: float = 45.0,
) -> dict[uuid.UUID, dict[str, Any]]:
    deadline = time.monotonic() + timeout_seconds
    last_seen: dict[uuid.UUID, str] = {}

    while time.monotonic() < deadline:
        async with engine.connect() as conn:
            rows = (
                await conn.execute(
                    text("SELECT * FROM leads WHERE id = ANY(:ids)"),
                    {"ids": lead_ids},
                )
            ).mappings().all()
        by_id = {uuid.UUID(str(r["id"])): dict(r) for r in rows}
        for lid in lead_ids:
            if lid in by_id:
                last_seen[lid] = str(by_id[lid]["status"])
        if len(by_id) == len(lead_ids) and all(
            str(by_id[lid]["status"]) in expected_statuses for lid in lead_ids
        ):
            return by_id
        await asyncio.sleep(0.2)

    missing = {str(lid): last_seen.get(lid) for lid in lead_ids if last_seen.get(lid) not in expected_statuses}
    raise AssertionError(
        f"Timed out waiting for DB leads in {expected_statuses}: pending={missing}"
    )


async def _get_llm_per_lead_counts(client: httpx.AsyncClient) -> dict[str, int]:
    resp = await client.get(_mock_llm_stats_url())
    assert resp.status_code == 200
    raw = resp.json().get("per_lead_counts", {})
    return {str(k): int(v) for k, v in raw.items()}


async def _get_crm_deliveries_for_id(
    client: httpx.AsyncClient,
    delivery_id: uuid.UUID,
) -> list[dict[str, Any]]:
    resp = await client.get(
        _mock_crm_deliveries_url(),
        params={"delivery_id": str(delivery_id)},
    )
    assert resp.status_code == 200
    return list(resp.json().get("deliveries", []))


@pytest.mark.integration
@pytest.mark.docker
async def test_adversarial_30_parallel_multi_tenant_full_pipeline_burst(
    adv_owner_engine: AsyncEngine,
) -> None:
    """14a: 30 concurrent multi-tenant webhooks with duplicates & HOT/WARM/COLD tiers reach DISPATCHED."""
    tenant_a = await _create_tenant(adv_owner_engine, label="burst_a")
    tenant_b = await _create_tenant(adv_owner_engine, label="burst_b")

    # 10 unique leads per tenant (20 unique total) + 5 duplicate retries per tenant = 30 requests
    tier_triggers = [
        ("TRIGGER_HOT", "HOT", 92),
        ("TRIGGER_WARM", "WARM", 65),
        ("TRIGGER_COLD", "COLD", 18),
    ]
    unique_specs: list[dict[str, Any]] = []
    for tenant in (tenant_a, tenant_b):
        for idx in range(10):
            trigger, expected_tier, expected_score = tier_triggers[idx % 3]
            ext_id = f"ext-adv14a-{tenant.slug}-{idx:02d}-{uuid.uuid4().hex[:6]}"
            idem_key = f"idem-adv14a-{tenant.slug}-{idx:02d}"
            corr_id = f"corr-adv14a-{tenant.slug}-{idx:02d}-{uuid.uuid4().hex[:6]}"
            raw_body = json.dumps(
                {
                    "external_lead_id": ext_id,
                    "name": f"Burst Lead {tenant.slug} #{idx}",
                    "company": "Relay Burst Corp",
                    "email": f"burst-{idx}@example.com",
                    "message": f"Evaluate enterprise workflow {trigger}",
                    "source_metadata": {"batch": "stage14a", "idx": idx},
                }
            ).encode("utf-8")
            unique_specs.append(
                {
                    "tenant": tenant,
                    "ext_id": ext_id,
                    "idem_key": idem_key,
                    "corr_id": corr_id,
                    "raw_body": raw_body,
                    "expected_tier": expected_tier,
                    "expected_score": expected_score,
                    "group_key": (tenant.tenant_id, ext_id),
                }
            )

    # Interleave 20 primary requests + 10 duplicate retries (first 5 leads of each tenant) = 30 parallel calls
    request_specs: list[dict[str, Any]] = []
    tenant_a_specs = [s for s in unique_specs if s["tenant"].tenant_id == tenant_a.tenant_id]
    tenant_b_specs = [s for s in unique_specs if s["tenant"].tenant_id == tenant_b.tenant_id]
    for idx in range(10):
        request_specs.append(tenant_a_specs[idx])
        request_specs.append(tenant_b_specs[idx])
    for idx in range(5):
        request_specs.append(tenant_a_specs[idx])
        request_specs.append(tenant_b_specs[idx])
    assert len(request_specs) == 30

    async with httpx.AsyncClient(base_url=_API_BASE_URL, timeout=30.0) as client:
        responses = await asyncio.gather(
            *[
                client.post(
                    f"/v1/webhooks/{spec['tenant'].slug}/leads",
                    content=spec["raw_body"],
                    headers=_sign_webhook(
                        spec["tenant"].webhook_secret,
                        spec["raw_body"],
                        corr_id=spec["corr_id"],
                        idem_key=spec["idem_key"],
                    ),
                )
                for spec in request_specs
            ]
        )

        statuses = [r.status_code for r in responses]
        assert all(code in (200, 202) for code in statuses), f"Unexpected statuses: {statuses}"
        assert statuses.count(202) == 20
        assert statuses.count(200) == 10

        grouped_responses: dict[tuple[uuid.UUID, str], list[httpx.Response]] = defaultdict(list)
        for spec, resp in zip(request_specs, responses, strict=True):
            grouped_responses[spec["group_key"]].append(resp)

        lead_to_spec: dict[uuid.UUID, dict[str, Any]] = {}
        poll_targets: list[tuple[uuid.UUID, str]] = []
        for spec in unique_specs:
            resps = grouped_responses[spec["group_key"]]
            codes = [r.status_code for r in resps]
            returned_ids = {r.json()["lead_id"] for r in resps}
            assert len(returned_ids) == 1
            assert codes.count(202) == 1
            lead_id = uuid.UUID(next(iter(returned_ids)))
            lead_to_spec[lead_id] = spec
            poll_targets.append((lead_id, spec["tenant"].api_key))

        api_details = await _poll_api_leads_terminal(
            client,
            targets=poll_targets,
            expected_statuses={"DISPATCHED"},
            timeout_seconds=60.0,
        )

        # Verify qualification & outbox summary via live API
        for lead_id, detail in api_details.items():
            spec = lead_to_spec[lead_id]
            expected_deliv = str(
                compute_delivery_id(spec["tenant"].tenant_id, lead_id, "LEAD_QUALIFIED", 1)
            )
            assert detail["status"] == "DISPATCHED"
            assert detail["qualification"]["tier"] == spec["expected_tier"]
            assert detail["qualification"]["score"] == spec["expected_score"]
            assert detail["qualification"]["attempts_used"] == 1
            assert detail["outbox"]["status"] == "DELIVERED"
            assert detail["outbox"]["delivery_id"] == expected_deliv
            assert detail["outbox"]["attempt_count"] == 3
            assert detail["outbox"]["last_http_status"] == 200

        # Verify exact mock LLM call count (=1 per lead) and CRM delivery counts (=3 per lead, zero 409)
        llm_counts = await _get_llm_per_lead_counts(client)
        for lead_id in lead_to_spec:
            assert llm_counts.get(str(lead_id)) == 1

        crm_deliveries_list = await asyncio.gather(
            *[
                _get_crm_deliveries_for_id(
                    client,
                    compute_delivery_id(
                        spec["tenant"].tenant_id, lead_id, "LEAD_QUALIFIED", 1
                    ),
                )
                for lead_id, spec in lead_to_spec.items()
            ]
        )
        total_crm_hits = 0
        for deliveries in crm_deliveries_list:
            total_crm_hits += len(deliveries)
            assert len(deliveries) == 3
            assert [int(d["status_code"]) for d in deliveries] == [503, 503, 200]
            assert sum(1 for d in deliveries if d["outcome"] == "synced") == 1
            assert sum(1 for d in deliveries if d["outcome"] == "duplicate_delivery_detected") == 0
        assert total_crm_hits == 60

    # Assert exact database row counts across both tenants
    tenant_ids = [tenant_a.tenant_id, tenant_b.tenant_id]
    async with adv_owner_engine.connect() as conn:
        lead_count = int(
            (
                await conn.execute(
                    text("SELECT count(*) FROM leads WHERE tenant_id = ANY(:tids) AND status = 'DISPATCHED'"),
                    {"tids": tenant_ids},
                )
            ).scalar_one()
        )
        qual_count = int(
            (
                await conn.execute(
                    text("SELECT count(*) FROM qualification_results WHERE tenant_id = ANY(:tids)"),
                    {"tids": tenant_ids},
                )
            ).scalar_one()
        )
        outbox_count = int(
            (
                await conn.execute(
                    text("SELECT count(*) FROM outbox_events WHERE tenant_id = ANY(:tids) AND status = 'DELIVERED'"),
                    {"tids": tenant_ids},
                )
            ).scalar_one()
        )
        attempt_rows = (
            await conn.execute(
                text(
                    """
                    SELECT outbox_event_id, attempt_number, http_status
                    FROM delivery_attempts
                    WHERE tenant_id = ANY(:tids)
                    ORDER BY outbox_event_id, attempt_number ASC
                    """
                ),
                {"tids": tenant_ids},
            )
        ).mappings().all()

    assert lead_count == 20
    assert qual_count == 20
    assert outbox_count == 20
    assert len(attempt_rows) == 60
    attempts_by_outbox: dict[str, list[tuple[int, int]]] = defaultdict(list)
    for row in attempt_rows:
        attempts_by_outbox[str(row["outbox_event_id"])].append(
            (int(row["attempt_number"]), int(row["http_status"]))
        )
    assert len(attempts_by_outbox) == 20
    for pairs in attempts_by_outbox.values():
        assert pairs == [(1, 503), (2, 503), (3, 200)]


@pytest.mark.integration
@pytest.mark.docker
async def test_adversarial_concurrent_mixed_storm(
    adv_owner_engine: AsyncEngine,
) -> None:
    """14b: Concurrent valid, malformed-once, 503-once, always-malformed, bad-HMAC (401), and bad-JSON (422)."""
    tenant_a = await _create_tenant(adv_owner_engine, label="storm_a")
    tenant_b = await _create_tenant(adv_owner_engine, label="storm_b")
    tenants = (tenant_a, tenant_b)

    requests_to_send: list[dict[str, Any]] = []

    def _add_valid_webhook(category: str, msg: str, idx: int) -> None:
        tenant = tenants[idx % 2]
        ext_id = f"ext-storm-{category}-{idx}-{uuid.uuid4().hex[:6]}"
        corr_id = f"corr-storm-{category}-{idx}-{uuid.uuid4().hex[:6]}"
        raw_body = json.dumps(
            {
                "external_lead_id": ext_id,
                "name": f"Storm {category} {idx}",
                "company": "Adversarial Storm Co",
                "email": f"storm-{category}-{idx}@example.com",
                "message": msg,
            }
        ).encode("utf-8")
        headers = _sign_webhook(
            tenant.webhook_secret,
            raw_body,
            corr_id=corr_id,
            idem_key=f"idem-{ext_id}",
        )
        requests_to_send.append(
            {
                "category": category,
                "tenant": tenant,
                "raw_body": raw_body,
                "headers": headers,
                "expected_http": 202,
            }
        )

    for i in range(4):
        _add_valid_webhook("valid", "Urgent demo request TRIGGER_HOT", i)
    for i in range(3):
        _add_valid_webhook("malformed_once", "Recoverable output TRIGGER_MALFORMED_ONCE", i)
    for i in range(3):
        _add_valid_webhook("llm_503_once", "Transient outage TRIGGER_503_ONCE", i)
    for i in range(3):
        # mock_upstreams matches TRIGGER_MALFORMED_JSON for continuous malformed output
        _add_valid_webhook(
            "always_malformed",
            "Always malformed TRIGGER_ALWAYS_MALFORMED TRIGGER_MALFORMED_JSON",
            i,
        )

    # Bad-HMAC requests -> 401
    for i in range(4):
        tenant = tenants[i % 2]
        raw_body = json.dumps(
            {
                "external_lead_id": f"ext-badhmac-{i}-{uuid.uuid4().hex[:6]}",
                "name": "Bad Sig",
                "company": "BadCo",
                "email": "badsig@example.com",
                "message": "Should reject 401",
            }
        ).encode("utf-8")
        requests_to_send.append(
            {
                "category": "bad_hmac",
                "tenant": tenant,
                "raw_body": raw_body,
                "headers": {
                    "Content-Type": "application/json",
                    "X-LeadRelay-Signature": "0" * 64,
                    "X-Correlation-ID": f"corr-badhmac-{i}",
                },
                "expected_http": 401,
            }
        )

    # Invalid-JSON signed requests -> 422
    for i in range(4):
        tenant = tenants[i % 2]
        raw_body = b"{not-valid-json-payload"
        headers = _sign_webhook(
            tenant.webhook_secret,
            raw_body,
            corr_id=f"corr-badjson-{i}",
            idem_key=f"idem-badjson-{i}-{uuid.uuid4().hex[:6]}",
        )
        requests_to_send.append(
            {
                "category": "invalid_json",
                "tenant": tenant,
                "raw_body": raw_body,
                "headers": headers,
                "expected_http": 422,
            }
        )

    async with httpx.AsyncClient(base_url=_API_BASE_URL, timeout=30.0) as client:
        responses = await asyncio.gather(
            *[
                client.post(
                    f"/v1/webhooks/{item['tenant'].slug}/leads",
                    content=item["raw_body"],
                    headers=item["headers"],
                )
                for item in requests_to_send
            ]
        )

        # Zero 5xx across the storm; exact expected HTTP status per category
        assert all(r.status_code < 500 for r in responses), (
            f"Observed >=500 response: {[(r.status_code, r.text) for r in responses if r.status_code >= 500]}"
        )
        dispatched_targets: list[tuple[uuid.UUID, str]] = []
        malformed_once_ids: list[uuid.UUID] = []
        llm_503_once_ids: list[uuid.UUID] = []
        always_malformed_targets: list[tuple[uuid.UUID, str]] = []

        for item, resp in zip(requests_to_send, responses, strict=True):
            assert resp.status_code == item["expected_http"], (
                f"Category={item['category']} got {resp.status_code} ({resp.text})"
            )
            if item["expected_http"] == 202:
                lead_id = uuid.UUID(resp.json()["lead_id"])
                if item["category"] == "always_malformed":
                    always_malformed_targets.append((lead_id, item["tenant"].api_key))
                else:
                    dispatched_targets.append((lead_id, item["tenant"].api_key))
                    if item["category"] == "malformed_once":
                        malformed_once_ids.append(lead_id)
                    elif item["category"] == "llm_503_once":
                        llm_503_once_ids.append(lead_id)

        dispatched_details = await _poll_api_leads_terminal(
            client,
            targets=dispatched_targets,
            expected_statuses={"DISPATCHED"},
            timeout_seconds=60.0,
        )
        failed_details = await _poll_api_leads_terminal(
            client,
            targets=always_malformed_targets,
            expected_statuses={"FAILED_PERMANENT"},
            timeout_seconds=60.0,
        )

        for lid in malformed_once_ids:
            assert dispatched_details[lid]["qualification"]["attempts_used"] == 2
            assert dispatched_details[lid]["outbox"]["status"] == "DELIVERED"

        for lid, detail in failed_details.items():
            assert detail["status"] == "FAILED_PERMANENT"
            assert detail["qualification"] is None
            assert detail["outbox"] is None

        llm_counts = await _get_llm_per_lead_counts(client)
        for lid in malformed_once_ids + llm_503_once_ids:
            assert llm_counts.get(str(lid)) == 2
        for lid, _ in always_malformed_targets:
            assert llm_counts.get(str(lid)) == settings.LLM_MAX_CORRECTION_ATTEMPTS

    always_malformed_ids = [lid for lid, _ in always_malformed_targets]
    tenant_ids = [tenant_a.tenant_id, tenant_b.tenant_id]
    async with adv_owner_engine.connect() as conn:
        total_leads = int(
            (
                await conn.execute(
                    text("SELECT count(*) FROM leads WHERE tenant_id = ANY(:tids)"),
                    {"tids": tenant_ids},
                )
            ).scalar_one()
        )
        dlq_rows = (
            await conn.execute(
                text(
                    "SELECT lead_id, error_class, attempts FROM qualification_dead_letters "
                    "WHERE lead_id = ANY(:lids)"
                ),
                {"lids": always_malformed_ids},
            )
        ).mappings().all()
        retry_503_rows = (
            await conn.execute(
                text("SELECT id, qualify_attempts FROM leads WHERE id = ANY(:lids)"),
                {"lids": llm_503_once_ids},
            )
        ).mappings().all()

    # Bad HMAC (4) + Invalid JSON (4) created zero leads; exactly 13 valid webhook leads stored
    assert total_leads == 13
    assert len(dlq_rows) == len(always_malformed_ids)
    for row in dlq_rows:
        assert row["error_class"] == "SchemaValidationExhausted"
        assert int(row["attempts"]) == settings.LLM_MAX_CORRECTION_ATTEMPTS
    for row in retry_503_rows:
        assert int(row["qualify_attempts"]) == 2


async def _seed_near_exhaustion_lead_outbox(
    engine: AsyncEngine,
    *,
    tenant: AdversarialTenant,
    idx: int,
) -> tuple[uuid.UUID, uuid.UUID, uuid.UUID, str]:
    """Seed a DISPATCH_PENDING lead at attempt_count=3 so 2 live mock-CRM 503s exhaust CRM_MAX_ATTEMPTS."""
    lead_id = uuid.uuid4()
    outbox_id = uuid.uuid4()
    delivery_id = compute_delivery_id(tenant.tenant_id, lead_id, "LEAD_QUALIFIED", 1)
    corr_id = f"corr-adv14c-{tenant.slug}-{idx}-{lead_id.hex[:6]}"
    payload = {
        "payload_version": 1,
        "event_type": "LEAD_QUALIFIED",
        "tenant_id": str(tenant.tenant_id),
        "lead_id": str(lead_id),
        "external_lead_id": f"ext-adv14c-{idx}-{lead_id.hex[:8]}",
        "name": f"Replay Stress {idx}",
        "company": "ReplayStress Corp",
        "email": f"replay-{idx}@example.com",
        "message": "Replay under concurrent load",
        "correlation_id": corr_id,
        "qualification": {
            "score": 88,
            "tier": "HOT",
            "intent_category": "enterprise_purchase",
            "reasoning": "Qualified before CRM exhaustion.",
            "attempts_used": 1,
            "model_name": "mock-qualify-v1",
        },
    }

    async with engine.begin() as conn:
        await conn.execute(
            text(
                """
                INSERT INTO leads (
                    id, tenant_id, external_lead_id, name, company, email, message,
                    status, correlation_id
                )
                VALUES (
                    :lid, :tid, :ext, :name, 'ReplayStress Corp', :email, 'Replay load',
                    'DISPATCH_PENDING', :corr
                )
                """
            ),
            {
                "lid": lead_id,
                "tid": tenant.tenant_id,
                "ext": payload["external_lead_id"],
                "name": payload["name"],
                "email": payload["email"],
                "corr": corr_id,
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
                    :qid, :tid, :lid, 88, 'HOT', 'enterprise_purchase',
                    'Qualified before CRM exhaustion.', 1, 'mock-qualify-v1'
                )
                """
            ),
            {"qid": uuid.uuid4(), "tid": tenant.tenant_id, "lid": lead_id},
        )
        await conn.execute(
            text(
                """
                INSERT INTO outbox_events (
                    id, tenant_id, lead_id, event_type, payload, delivery_id,
                    status, attempt_count, attempt_floor
                )
                VALUES (
                    :oid, :tid, :lid, 'LEAD_QUALIFIED', CAST(:payload AS jsonb), :del_id,
                    'PENDING', 3, 0
                )
                """
            ),
            {
                "oid": outbox_id,
                "tid": tenant.tenant_id,
                "lid": lead_id,
                "payload": json.dumps(payload),
                "del_id": delivery_id,
            },
        )
        for attempt_num in (1, 2, 3):
            await conn.execute(
                text(
                    """
                    INSERT INTO delivery_attempts (
                        id, tenant_id, outbox_event_id, attempt_number, started_at, finished_at,
                        http_status, error_class, error_detail, latency_ms, correlation_id
                    )
                    VALUES (
                        :aid, :tid, :oid, :att_num,
                        pg_catalog.now() - interval '20 seconds',
                        pg_catalog.now() - interval '19 seconds',
                        503, 'TransientCRMError', 'Seeded prior 503', 15, :corr
                    )
                    """
                ),
                {
                    "aid": uuid.uuid4(),
                    "tid": tenant.tenant_id,
                    "oid": outbox_id,
                    "att_num": attempt_num,
                    "corr": corr_id,
                },
            )
    return lead_id, outbox_id, delivery_id, corr_id


@pytest.mark.integration
@pytest.mark.docker
async def test_adversarial_concurrent_replay_and_cross_tenant_isolation_under_load(
    adv_owner_engine: AsyncEngine,
) -> None:
    """14c: Exhaust multiple leads across Tenant A & B to FAILED, then race cross-tenant 404s + duplicate replays."""
    tenant_a = await _create_tenant(adv_owner_engine, label="rep_a")
    tenant_b = await _create_tenant(adv_owner_engine, label="rep_b")

    seeded: list[dict[str, Any]] = []
    for owner, other in ((tenant_a, tenant_b), (tenant_b, tenant_a)):
        for idx in range(3):
            lead_id, outbox_id, delivery_id, corr_id = await _seed_near_exhaustion_lead_outbox(
                adv_owner_engine, tenant=owner, idx=idx
            )
            seeded.append(
                {
                    "owner": owner,
                    "other": other,
                    "lead_id": lead_id,
                    "outbox_id": outbox_id,
                    "delivery_id": delivery_id,
                    "corr_id": corr_id,
                }
            )
            # Trigger live worker exhaustion (attempts 4 & 5 hit mock CRM 503 -> FAILED / DISPATCH_FAILED)
            dispatch_outbox_event.apply_async(
                kwargs={
                    "tenant_id": str(owner.tenant_id),
                    "outbox_event_id": str(outbox_id),
                    "lead_id": str(lead_id),
                    "correlation_id": corr_id,
                },
                headers={"x_correlation_id": corr_id},
            )

    all_lead_ids = [s["lead_id"] for s in seeded]
    await _poll_db_lead_statuses(
        adv_owner_engine,
        lead_ids=all_lead_ids,
        expected_statuses={"DISPATCH_FAILED"},
        timeout_seconds=45.0,
    )

    async with httpx.AsyncClient(base_url=_API_BASE_URL, timeout=30.0) as client:
        # Build concurrent matrix (6 leads * 4 requests = 24 concurrent API calls):
        #   - cross-tenant GET (expect 404)
        #   - cross-tenant POST /replay (expect 404)
        #   - 2x same-tenant POST /replay (expect one 202 and one 409)
        ops: list[tuple[str, dict[str, Any], Any]] = []
        for entry in seeded:
            lid = entry["lead_id"]
            owner = entry["owner"]
            other = entry["other"]
            ops.append(
                (
                    "xget",
                    entry,
                    client.get(f"/v1/leads/{lid}", headers={"X-API-Key": other.api_key}),
                )
            )
            ops.append(
                (
                    "xreplay",
                    entry,
                    client.post(f"/v1/leads/{lid}/replay", headers={"X-API-Key": other.api_key}),
                )
            )
            ops.append(
                (
                    "replay_1",
                    entry,
                    client.post(f"/v1/leads/{lid}/replay", headers={"X-API-Key": owner.api_key}),
                )
            )
            ops.append(
                (
                    "replay_2",
                    entry,
                    client.post(f"/v1/leads/{lid}/replay", headers={"X-API-Key": owner.api_key}),
                )
            )

        responses = await asyncio.gather(*(op[2] for op in ops))
        assert all(r.status_code < 500 for r in responses), (
            f"Unexpected >=500 response: {[(r.status_code, r.text) for r in responses if r.status_code >= 500]}"
        )

        same_tenant_codes: dict[uuid.UUID, list[int]] = defaultdict(list)
        for (kind, entry, _), resp in zip(ops, responses, strict=True):
            lid = entry["lead_id"]
            if kind in ("xget", "xreplay"):
                assert resp.status_code == 404, f"{kind} leak: {resp.status_code} {resp.text}"
            else:
                same_tenant_codes[lid].append(resp.status_code)
                if resp.status_code == 202:
                    body = resp.json()
                    assert body["replay_count"] == 1
                    assert body["delivery_id"] == str(entry["delivery_id"])

        for lid, codes in same_tenant_codes.items():
            assert sorted(codes) == [202, 409], f"Replay race failed for {lid}: {codes}"

        # Poll all 6 replayed leads until DISPATCHED
        api_details = await _poll_api_leads_terminal(
            client,
            targets=[(entry["lead_id"], entry["owner"].api_key) for entry in seeded],
            expected_statuses={"DISPATCHED"},
            timeout_seconds=45.0,
        )
        for entry in seeded:
            detail = api_details[entry["lead_id"]]
            assert detail["outbox"]["status"] == "DELIVERED"
            assert detail["outbox"]["delivery_id"] == str(entry["delivery_id"])
            assert detail["outbox"]["attempt_count"] == 6
            assert detail["outbox"]["last_http_status"] == 200

            deliveries = await _get_crm_deliveries_for_id(client, entry["delivery_id"])
            # Mock CRM saw calls 4 & 5 (503, 503) during exhaustion + call 6 (=3rd CRM hit -> 200) on replay
            assert [int(d["status_code"]) for d in deliveries] == [503, 503, 200]
            assert sum(1 for d in deliveries if d["outcome"] == "duplicate_delivery_detected") == 0

    async with adv_owner_engine.connect() as conn:
        for entry in seeded:
            obx = (
                await conn.execute(
                    text("SELECT * FROM outbox_events WHERE id = :oid"),
                    {"oid": entry["outbox_id"]},
                )
            ).mappings().one()
            assert obx["status"] == "DELIVERED"
            assert uuid.UUID(str(obx["delivery_id"])) == entry["delivery_id"]
            assert int(obx["attempt_count"]) == 6
            assert int(obx["attempt_floor"]) == 5
            assert int(obx["replay_count"]) == 1

            attempts = (
                await conn.execute(
                    text(
                        """
                        SELECT attempt_number, http_status
                        FROM delivery_attempts
                        WHERE outbox_event_id = :oid
                        ORDER BY attempt_number ASC
                        """
                    ),
                    {"oid": entry["outbox_id"]},
                )
            ).mappings().all()
            assert [(int(r["attempt_number"]), int(r["http_status"])) for r in attempts] == [
                (1, 503),
                (2, 503),
                (3, 503),
                (4, 503),
                (5, 503),
                (6, 200),
            ]
