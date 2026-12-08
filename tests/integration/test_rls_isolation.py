import hashlib
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

import asyncpg
import pytest
from fastapi import HTTPException
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from sqlalchemy.pool import NullPool

from app.api.deps import get_tenant_from_api_key
from app.config import settings
from app.db.session import (
    create_runtime_engine,
    create_session_factory,
    dispose_runtime_engines,
    system_session,
    tenant_session,
    validate_tenant_uuid,
)

TENANT_TABLES = (
    "tenants",
    "leads",
    "qualification_results",
    "outbox_events",
    "delivery_attempts",
    "qualification_dead_letters",
    "lead_notes",
)

DEFINER_FUNCTIONS = (
    "fn_resolve_tenant_for_webhook",
    "fn_resolve_tenant_by_api_key_hash",
    "fn_discover_stale_work",
)


@dataclass(frozen=True)
class TenantFixtureData:
    tenant_id: uuid.UUID
    slug: str
    webhook_secret: str
    api_key: str
    api_key_hash: str
    lead_id: uuid.UUID
    qualification_result_id: uuid.UUID
    outbox_event_id: uuid.UUID
    delivery_attempt_id: uuid.UUID
    dead_letter_id: uuid.UUID
    lead_note_id: uuid.UUID


@dataclass(frozen=True)
class RlsSeededData:
    tenant_a: TenantFixtureData
    tenant_b: TenantFixtureData
    inactive_tenant_id: uuid.UUID
    inactive_api_key: str
    owner_engine: AsyncEngine


# ---------------------------------------------------------------------------
# Isolated owner-only fixture helpers (never used for runtime assertions)
# ---------------------------------------------------------------------------


def _owner_url() -> str:
    url = settings.TEST_DATABASE_OWNER_URL
    assert url, "TEST_DATABASE_OWNER_URL must be set for integration fixture setup"
    return url


async def _owner_seed_tenant_graph(
    owner_engine: AsyncEngine,
    *,
    label: str,
    is_active: bool = True,
    stale_created_at: datetime | None = None,
) -> TenantFixtureData:
    tenant_id = uuid.uuid4()
    slug = f"rls-{label}-{tenant_id.hex[:8]}"
    webhook_secret = f"local_test_whsec_{label}_{tenant_id.hex[:6]}"
    api_key = f"local_test_apikey_{label}_{tenant_id.hex}"
    api_key_hash = hashlib.sha256(api_key.encode("utf-8")).hexdigest()

    lead_id = uuid.uuid4()
    qualification_result_id = uuid.uuid4()
    outbox_event_id = uuid.uuid4()
    delivery_id = uuid.uuid4()
    delivery_attempt_id = uuid.uuid4()
    dead_letter_id = uuid.uuid4()
    lead_note_id = uuid.uuid4()

    now = datetime.now(timezone.utc)
    lead_created = stale_created_at or now

    async with owner_engine.begin() as conn:
        await conn.execute(
            text(
                """
                INSERT INTO tenants (
                    id, slug, name, webhook_secret, crm_webhook_url, api_key_hash, is_active
                )
                VALUES (
                    :id, :slug, :name, :webhook_secret,
                    'http://mock_upstreams:8001/mock-crm/leads', :api_key_hash, :is_active
                )
                """
            ),
            {
                "id": tenant_id,
                "slug": slug,
                "name": f"RLS Test Tenant {label}",
                "webhook_secret": webhook_secret,
                "api_key_hash": api_key_hash,
                "is_active": is_active,
            },
        )
        await conn.execute(
            text(
                """
                INSERT INTO leads (
                    id, tenant_id, external_lead_id, idempotency_key,
                    name, company, email, message, status, correlation_id, created_at
                )
                VALUES (
                    :id, :tenant_id, :external_lead_id, :idempotency_key,
                    :name, 'Test Corp', 'lead@example.com', 'Interested',
                    'INGESTED', :correlation_id, :created_at
                )
                """
            ),
            {
                "id": lead_id,
                "tenant_id": tenant_id,
                "external_lead_id": f"ext-{label}-{lead_id.hex[:8]}",
                "idempotency_key": f"idem-{label}-{lead_id.hex[:8]}",
                "name": f"Lead {label}",
                "correlation_id": f"corr-{label}",
                "created_at": lead_created,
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
                    :id, :tenant_id, :lead_id, 85, 'HOT', 'enterprise_demo',
                    'Strong buying signal', 1, 'mock-qualify-v1'
                )
                """
            ),
            {
                "id": qualification_result_id,
                "tenant_id": tenant_id,
                "lead_id": lead_id,
            },
        )
        await conn.execute(
            text(
                """
                INSERT INTO outbox_events (
                    id, tenant_id, lead_id, event_type, payload, delivery_id, status
                )
                VALUES (
                    :id, :tenant_id, :lead_id, 'LEAD_QUALIFIED',
                    '{"score": 85}'::jsonb, :delivery_id, 'PENDING'
                )
                """
            ),
            {
                "id": outbox_event_id,
                "tenant_id": tenant_id,
                "lead_id": lead_id,
                "delivery_id": delivery_id,
            },
        )
        await conn.execute(
            text(
                """
                INSERT INTO delivery_attempts (
                    id, tenant_id, outbox_event_id, attempt_number,
                    started_at, finished_at, http_status, latency_ms, correlation_id
                )
                VALUES (
                    :id, :tenant_id, :outbox_event_id, 1,
                    :started_at, :finished_at, 503, 25, :correlation_id
                )
                """
            ),
            {
                "id": delivery_attempt_id,
                "tenant_id": tenant_id,
                "outbox_event_id": outbox_event_id,
                "started_at": now - timedelta(seconds=1),
                "finished_at": now,
                "correlation_id": f"corr-{label}",
            },
        )
        await conn.execute(
            text(
                """
                INSERT INTO qualification_dead_letters (
                    id, tenant_id, lead_id, error_class, attempts, correlation_id
                )
                VALUES (
                    :id, :tenant_id, :lead_id, 'MockTimeoutError', 5, :correlation_id
                )
                """
            ),
            {
                "id": dead_letter_id,
                "tenant_id": tenant_id,
                "lead_id": lead_id,
                "correlation_id": f"corr-{label}",
            },
        )
        await conn.execute(
            text(
                """
                INSERT INTO lead_notes (id, tenant_id, lead_id, content)
                VALUES (:id, :tenant_id, :lead_id, :content)
                """
            ),
            {
                "id": lead_note_id,
                "tenant_id": tenant_id,
                "lead_id": lead_id,
                "content": f"Confidential note for {label}",
            },
        )

    return TenantFixtureData(
        tenant_id=tenant_id,
        slug=slug,
        webhook_secret=webhook_secret,
        api_key=api_key,
        api_key_hash=api_key_hash,
        lead_id=lead_id,
        qualification_result_id=qualification_result_id,
        outbox_event_id=outbox_event_id,
        delivery_attempt_id=delivery_attempt_id,
        dead_letter_id=dead_letter_id,
        lead_note_id=lead_note_id,
    )


async def _owner_read_lead_and_outbox_status(
    owner_engine: AsyncEngine,
    *,
    lead_id: uuid.UUID,
    outbox_event_id: uuid.UUID,
) -> tuple[str, str]:
    async with owner_engine.connect() as conn:
        lead_status = (
            await conn.execute(
                text("SELECT status FROM leads WHERE id = :id"),
                {"id": lead_id},
            )
        ).scalar_one()
        outbox_status = (
            await conn.execute(
                text("SELECT status FROM outbox_events WHERE id = :id"),
                {"id": outbox_event_id},
            )
        ).scalar_one()
    return str(lead_status), str(outbox_status)


async def _owner_cleanup_tenants(
    owner_engine: AsyncEngine, *tenant_ids: uuid.UUID
) -> None:
    async with owner_engine.begin() as conn:
        for tid in tenant_ids:
            await conn.execute(text("DELETE FROM tenants WHERE id = :id"), {"id": tid})


@pytest.fixture
async def seeded_rls_data() -> RlsSeededData:
    owner_engine = create_async_engine(_owner_url(), poolclass=NullPool)
    stale_ts = datetime.now(timezone.utc) - timedelta(minutes=10)
    tenant_a = await _owner_seed_tenant_graph(
        owner_engine, label="alpha", is_active=True, stale_created_at=stale_ts
    )
    tenant_b = await _owner_seed_tenant_graph(
        owner_engine, label="beta", is_active=True
    )
    inactive_id = uuid.uuid4()
    inactive_key = f"local_test_apikey_inactive_{inactive_id.hex}"
    inactive_hash = hashlib.sha256(inactive_key.encode("utf-8")).hexdigest()
    async with owner_engine.begin() as conn:
        await conn.execute(
            text(
                """
                INSERT INTO tenants (
                    id, slug, name, webhook_secret, crm_webhook_url, api_key_hash, is_active
                )
                VALUES (
                    :id, :slug, 'Inactive Tenant', 'local_test_whsec_inactive',
                    'http://mock_upstreams:8001/mock-crm/leads', :api_key_hash, false
                )
                """
            ),
            {
                "id": inactive_id,
                "slug": f"rls-inactive-{inactive_id.hex[:8]}",
                "api_key_hash": inactive_hash,
            },
        )

    try:
        yield RlsSeededData(
            tenant_a=tenant_a,
            tenant_b=tenant_b,
            inactive_tenant_id=inactive_id,
            inactive_api_key=inactive_key,
            owner_engine=owner_engine,
        )
    finally:
        await dispose_runtime_engines()
        await _owner_cleanup_tenants(
            owner_engine, tenant_a.tenant_id, tenant_b.tenant_id, inactive_id
        )
        await owner_engine.dispose()


def _assert_rls_privilege_error(exc: DBAPIError) -> None:
    pg_err = getattr(exc.orig, "__cause__", None) or exc.orig
    assert isinstance(pg_err, asyncpg.exceptions.InsufficientPrivilegeError), (
        f"Expected InsufficientPrivilegeError, got {type(pg_err)!r}: {exc}"
    )
    assert getattr(pg_err, "sqlstate", None) == "42501", (
        f"Expected SQLSTATE 42501, got {getattr(pg_err, 'sqlstate', None)!r}"
    )
    assert "row-level security policy" in str(pg_err).lower()


# ---------------------------------------------------------------------------
# Runtime RLS, Pool-Reuse, Definer & Auth Tests (run strictly as leadrelay_app)
# ---------------------------------------------------------------------------


@pytest.mark.integration
async def test_no_context_select_returns_zero_rows(
    seeded_rls_data: RlsSeededData,
) -> None:
    async with system_session() as session:
        for table_name in TENANT_TABLES:
            rows = (await session.execute(text(f"SELECT id FROM {table_name}"))).all()
            assert rows == [], f"Expected 0 rows on {table_name} without tenant context"


@pytest.mark.integration
async def test_no_context_insert_rejected_by_rls_with_check(
    seeded_rls_data: RlsSeededData,
) -> None:
    tenant_a = seeded_rls_data.tenant_a

    async with system_session() as session:
        with pytest.raises(DBAPIError) as exc_info:
            await session.execute(
                text(
                    """
                    INSERT INTO leads (
                        id, tenant_id, external_lead_id, name, company, email, message, correlation_id
                    )
                    VALUES (
                        :id, :tenant_id, :ext, 'NoCtx', 'Acme', 'noctx@example.com', 'hi', 'corr-noctx'
                    )
                    """
                ),
                {
                    "id": uuid.uuid4(),
                    "tenant_id": tenant_a.tenant_id,
                    "ext": f"ext-noctx-{uuid.uuid4().hex[:6]}",
                },
            )
        _assert_rls_privilege_error(exc_info.value)

    async with system_session() as session:
        with pytest.raises(DBAPIError) as exc_info:
            await session.execute(
                text(
                    """
                    INSERT INTO lead_notes (id, tenant_id, lead_id, content)
                    VALUES (:id, :tenant_id, :lead_id, 'NoCtx note')
                    """
                ),
                {
                    "id": uuid.uuid4(),
                    "tenant_id": tenant_a.tenant_id,
                    "lead_id": tenant_a.lead_id,
                },
            )
        _assert_rls_privilege_error(exc_info.value)


@pytest.mark.integration
async def test_tenant_a_cannot_read_tenant_b_rows(
    seeded_rls_data: RlsSeededData,
) -> None:
    a = seeded_rls_data.tenant_a
    b = seeded_rls_data.tenant_b

    expected_a_ids = {
        "tenants": a.tenant_id,
        "leads": a.lead_id,
        "qualification_results": a.qualification_result_id,
        "outbox_events": a.outbox_event_id,
        "delivery_attempts": a.delivery_attempt_id,
        "qualification_dead_letters": a.dead_letter_id,
        "lead_notes": a.lead_note_id,
    }
    forbidden_b_ids = {
        "tenants": b.tenant_id,
        "leads": b.lead_id,
        "qualification_results": b.qualification_result_id,
        "outbox_events": b.outbox_event_id,
        "delivery_attempts": b.delivery_attempt_id,
        "qualification_dead_letters": b.dead_letter_id,
        "lead_notes": b.lead_note_id,
    }

    async with tenant_session(a.tenant_id) as session:
        for table_name in TENANT_TABLES:
            if table_name == "tenants":
                rows = (await session.execute(text("SELECT id FROM tenants"))).all()
                ids = [row[0] for row in rows]
            else:
                rows = (
                    await session.execute(
                        text(f"SELECT id, tenant_id FROM {table_name}")
                    )
                ).all()
                assert all(row[1] == a.tenant_id for row in rows)
                ids = [row[0] for row in rows]

            assert ids == [expected_a_ids[table_name]], (
                f"Unexpected visible rows for Tenant A on {table_name}: {ids}"
            )
            assert forbidden_b_ids[table_name] not in ids


@pytest.mark.integration
async def test_tenant_a_update_on_tenant_b_affects_zero_rows(
    seeded_rls_data: RlsSeededData,
) -> None:
    a = seeded_rls_data.tenant_a
    b = seeded_rls_data.tenant_b

    async with tenant_session(a.tenant_id) as session:
        res_lead = await session.execute(
            text("UPDATE leads SET status = 'DISPATCHED' WHERE id = :id"),
            {"id": b.lead_id},
        )
        assert res_lead.rowcount == 0

        res_outbox = await session.execute(
            text("UPDATE outbox_events SET status = 'DELIVERED' WHERE id = :id"),
            {"id": b.outbox_event_id},
        )
        assert res_outbox.rowcount == 0

    lead_status, outbox_status = await _owner_read_lead_and_outbox_status(
        seeded_rls_data.owner_engine,
        lead_id=b.lead_id,
        outbox_event_id=b.outbox_event_id,
    )
    assert lead_status == "INGESTED"
    assert outbox_status == "PENDING"


@pytest.mark.integration
async def test_tenant_a_insert_with_tenant_b_id_rejected_by_with_check(
    seeded_rls_data: RlsSeededData,
) -> None:
    a = seeded_rls_data.tenant_a
    b = seeded_rls_data.tenant_b

    async with tenant_session(a.tenant_id) as session:
        with pytest.raises(DBAPIError) as exc_info:
            await session.execute(
                text(
                    """
                    INSERT INTO leads (
                        id, tenant_id, external_lead_id, name, company, email, message, correlation_id
                    )
                    VALUES (
                        :id, :tenant_id, :ext, 'Cross', 'Evil', 'cross@example.com', 'hi', 'corr-cross'
                    )
                    """
                ),
                {
                    "id": uuid.uuid4(),
                    "tenant_id": b.tenant_id,
                    "ext": f"ext-cross-{uuid.uuid4().hex[:6]}",
                },
            )
        _assert_rls_privilege_error(exc_info.value)

    async with tenant_session(a.tenant_id) as session:
        with pytest.raises(DBAPIError) as exc_info:
            await session.execute(
                text(
                    """
                    INSERT INTO lead_notes (id, tenant_id, lead_id, content)
                    VALUES (:id, :tenant_id, :lead_id, 'Cross-tenant write')
                    """
                ),
                {
                    "id": uuid.uuid4(),
                    "tenant_id": b.tenant_id,
                    "lead_id": b.lead_id,
                },
            )
        _assert_rls_privilege_error(exc_info.value)


@pytest.mark.integration
async def test_pool_reuse_single_connection_leaks_nothing(
    seeded_rls_data: RlsSeededData,
) -> None:
    a = seeded_rls_data.tenant_a
    b = seeded_rls_data.tenant_b

    engine = create_runtime_engine(pool_size=1, max_overflow=0)
    factory = create_session_factory(engine)
    try:
        async with tenant_session(a.tenant_id, session_factory=factory) as session:
            pid_a = (await session.execute(text("SELECT pg_backend_pid()"))).scalar_one()
            visible_a = (
                await session.execute(text("SELECT id FROM leads"))
            ).scalars().all()
            assert visible_a == [a.lead_id]

        async with system_session(session_factory=factory) as session:
            pid_mid = (await session.execute(text("SELECT pg_backend_pid()"))).scalar_one()
            assert pid_mid == pid_a
            setting_mid = (
                await session.execute(
                    text("SELECT pg_catalog.current_setting('app.current_tenant_id', true)")
                )
            ).scalar_one_or_none()
            assert setting_mid == ""
            visible_mid = (
                await session.execute(text("SELECT id FROM leads"))
            ).scalars().all()
            assert visible_mid == []

        async with tenant_session(b.tenant_id, session_factory=factory) as session:
            pid_b = (await session.execute(text("SELECT pg_backend_pid()"))).scalar_one()
            assert pid_b == pid_a
            visible_b = (
                await session.execute(text("SELECT id FROM leads"))
            ).scalars().all()
            assert visible_b == [b.lead_id]
    finally:
        await engine.dispose()


@pytest.mark.integration
async def test_set_config_is_transaction_local_after_commit(
    seeded_rls_data: RlsSeededData,
) -> None:
    a = seeded_rls_data.tenant_a

    async with tenant_session(a.tenant_id) as session:
        setting_before = (
            await session.execute(
                text("SELECT pg_catalog.current_setting('app.current_tenant_id', true)")
            )
        ).scalar_one()
        assert setting_before == str(a.tenant_id)
        count_before = (
            await session.execute(text("SELECT count(*) FROM leads"))
        ).scalar_one()
        assert count_before == 1

        await session.commit()

        setting_after = (
            await session.execute(
                text("SELECT pg_catalog.current_setting('app.current_tenant_id', true)")
            )
        ).scalar_one_or_none()
        assert setting_after == ""
        count_after = (
            await session.execute(text("SELECT count(*) FROM leads"))
        ).scalar_one()
        assert count_after == 0


@pytest.mark.integration
async def test_autocommit_session_rejected_by_tenant_session(
    seeded_rls_data: RlsSeededData,
) -> None:
    a = seeded_rls_data.tenant_a
    autocommit_engine = create_runtime_engine(
        poolclass=NullPool,
        execution_options={"isolation_level": "AUTOCOMMIT"},
    )
    autocommit_factory = create_session_factory(autocommit_engine)
    try:
        with pytest.raises(RuntimeError, match="AUTOCOMMIT"):
            async with tenant_session(a.tenant_id, session_factory=autocommit_factory):
                pytest.fail("AUTOCOMMIT session should have been rejected")
    finally:
        await autocommit_engine.dispose()

    for invalid_id in (None, "", "   ", "not-a-uuid"):
        with pytest.raises(ValueError):
            validate_tenant_uuid(invalid_id)
        with pytest.raises(ValueError):
            async with tenant_session(invalid_id):
                pytest.fail(f"Invalid tenant_id {invalid_id!r} should be rejected")


@pytest.mark.integration
async def test_app_role_flags_and_table_ownership() -> None:
    async with system_session() as session:
        role_row = (
            await session.execute(
                text(
                    """
                    SELECT rolsuper, rolbypassrls, rolcreaterole, rolcreatedb
                    FROM pg_catalog.pg_roles
                    WHERE rolname = 'leadrelay_app'
                    """
                )
            )
        ).mappings().one()
        assert role_row["rolsuper"] is False
        assert role_row["rolbypassrls"] is False
        assert role_row["rolcreaterole"] is False
        assert role_row["rolcreatedb"] is False

        tables = (
            await session.execute(
                text(
                    """
                    SELECT tablename, tableowner
                    FROM pg_catalog.pg_tables
                    WHERE schemaname = 'public'
                    """
                )
            )
        ).mappings().all()
        table_map = {row["tablename"]: row["tableowner"] for row in tables}
        for table_name in TENANT_TABLES:
            assert table_name in table_map
        for table_name, owner in table_map.items():
            assert owner != "leadrelay_app", (
                f"Table {table_name} must not be owned by leadrelay_app"
            )


@pytest.mark.integration
async def test_all_tenant_tables_have_rls_and_policies_and_definer_contracts(
    seeded_rls_data: RlsSeededData,
) -> None:
    a = seeded_rls_data.tenant_a
    now = datetime.now(timezone.utc)

    async with system_session() as session:
        rls_rows = (
            await session.execute(
                text(
                    """
                    SELECT c.relname, c.relrowsecurity, c.relforcerowsecurity
                    FROM pg_catalog.pg_class AS c
                    JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
                    WHERE n.nspname = 'public'
                      AND c.relname = ANY(:tables)
                    """
                ),
                {"tables": list(TENANT_TABLES)},
            )
        ).mappings().all()
        rls_by_table = {row["relname"]: row for row in rls_rows}
        assert set(rls_by_table.keys()) == set(TENANT_TABLES)
        for table_name in TENANT_TABLES:
            assert rls_by_table[table_name]["relrowsecurity"] is True
            assert rls_by_table[table_name]["relforcerowsecurity"] is False

        policy_rows = (
            await session.execute(
                text(
                    """
                    SELECT tablename, policyname, qual, with_check
                    FROM pg_catalog.pg_policies
                    WHERE schemaname = 'public'
                      AND tablename = ANY(:tables)
                    """
                ),
                {"tables": list(TENANT_TABLES)},
            )
        ).mappings().all()
        policies_by_table: dict[str, list[dict[str, object]]] = {
            name: [] for name in TENANT_TABLES
        }
        for row in policy_rows:
            policies_by_table[row["tablename"]].append(dict(row))
        for table_name in TENANT_TABLES:
            table_policies = policies_by_table[table_name]
            assert len(table_policies) >= 1, f"Missing RLS policy on {table_name}"
            assert any(
                pol["qual"] is not None and pol["with_check"] is not None
                for pol in table_policies
            ), f"Policy on {table_name} must define both USING and WITH CHECK"

        priv_rows = (
            await session.execute(
                text(
                    """
                    SELECT
                        p.proname,
                        pg_catalog.has_function_privilege('public', p.oid, 'EXECUTE') AS public_exec,
                        pg_catalog.has_function_privilege('leadrelay_app', p.oid, 'EXECUTE') AS app_exec
                    FROM pg_catalog.pg_proc AS p
                    JOIN pg_catalog.pg_namespace AS n ON n.oid = p.pronamespace
                    WHERE n.nspname = 'public'
                      AND p.proname = ANY(:fns)
                    """
                ),
                {"fns": list(DEFINER_FUNCTIONS)},
            )
        ).mappings().all()
        priv_by_fn = {row["proname"]: row for row in priv_rows}
        assert set(priv_by_fn.keys()) == set(DEFINER_FUNCTIONS)
        for fn_name in DEFINER_FUNCTIONS:
            assert priv_by_fn[fn_name]["public_exec"] is False
            assert priv_by_fn[fn_name]["app_exec"] is True

        wh_row = (
            await session.execute(
                text("SELECT * FROM public.fn_resolve_tenant_for_webhook(:slug)"),
                {"slug": a.slug},
            )
        ).mappings().one()
        assert set(wh_row.keys()) == {"tenant_id", "webhook_secret", "is_active"}
        assert wh_row["tenant_id"] == a.tenant_id
        assert wh_row["webhook_secret"] == a.webhook_secret
        assert wh_row["is_active"] is True

        key_row = (
            await session.execute(
                text("SELECT * FROM public.fn_resolve_tenant_by_api_key_hash(:hash)"),
                {"hash": a.api_key_hash},
            )
        ).mappings().one()
        assert set(key_row.keys()) == {"tenant_id", "is_active"}
        assert key_row["tenant_id"] == a.tenant_id
        assert key_row["is_active"] is True

        stale_rows = (
            await session.execute(
                text(
                    """
                    SELECT *
                    FROM public.fn_discover_stale_work(
                        :ingested_before, :pending_before, :now, :batch_limit
                    )
                    """
                ),
                {
                    "ingested_before": now - timedelta(seconds=30),
                    "pending_before": now + timedelta(seconds=30),
                    "now": now,
                    "batch_limit": 100,
                },
            )
        ).mappings().all()
        assert len(stale_rows) >= 1
        for stale_row in stale_rows:
            assert set(stale_row.keys()) == {"tenant_id", "entity_id", "kind"}
        assert any(
            row["tenant_id"] == a.tenant_id
            and row["entity_id"] == a.lead_id
            and row["kind"] == "stale_ingested"
            for row in stale_rows
        )


@pytest.mark.integration
async def test_api_key_dependency_auth_and_inactive_rejection(
    seeded_rls_data: RlsSeededData,
) -> None:
    a = seeded_rls_data.tenant_a

    resolved = await get_tenant_from_api_key(a.api_key)
    assert resolved == a.tenant_id

    observed_details: list[object] = []
    for bad_key in (
        None,
        "",
        "   ",
        "unknown-api-key-does-not-exist",
        seeded_rls_data.inactive_api_key,
    ):
        with pytest.raises(HTTPException) as exc_info:
            await get_tenant_from_api_key(bad_key)
        assert exc_info.value.status_code == 401
        observed_details.append(exc_info.value.detail)

    assert len(set(observed_details)) == 1
