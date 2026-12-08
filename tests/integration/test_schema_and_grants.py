import hashlib
import os
import subprocess
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pytest
from alembic.config import Config as AlembicConfig
from alembic.script import ScriptDirectory
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError, ProgrammingError
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from sqlalchemy.pool import NullPool

from app.config import settings


def _owner_url() -> str:
    url = settings.TEST_DATABASE_OWNER_URL
    assert url, "TEST_DATABASE_OWNER_URL must be set for integration fixture setup"
    return url


def _assert_pg_constraint(
    exc_info: pytest.ExceptionInfo[IntegrityError],
    *,
    expected_sqlstate: str,
    expected_constraint: str,
) -> None:
    pg_err = getattr(exc_info.value.orig, "__cause__", None) or exc_info.value.orig
    assert getattr(pg_err, "sqlstate", None) == expected_sqlstate, (
        f"Expected SQLSTATE {expected_sqlstate}, got {getattr(pg_err, 'sqlstate', None)} "
        f"({exc_info.value})"
    )
    assert getattr(pg_err, "constraint_name", None) == expected_constraint, (
        f"Expected constraint {expected_constraint!r}, got "
        f"{getattr(pg_err, 'constraint_name', None)!r}"
    )


async def _seed_two_tenants(engine: AsyncEngine) -> tuple[uuid.UUID, uuid.UUID]:
    t1 = uuid.uuid4()
    t2 = uuid.uuid4()
    async with engine.begin() as conn:
        for idx, tid in enumerate((t1, t2), start=1):
            await conn.execute(
                text(
                    """
                    INSERT INTO tenants (id, slug, name, webhook_secret, crm_webhook_url, api_key_hash)
                    VALUES (:id, :slug, :name, :secret, :crm_url, :api_hash)
                    """
                ),
                {
                    "id": tid,
                    "slug": f"s4-tenant-{idx}-{tid.hex[:8]}",
                    "name": f"Stage4 Tenant {idx}",
                    "secret": f"local_test_secret_{idx}",
                    "crm_url": "http://mock_upstreams:8001/mock-crm/leads",
                    "api_hash": hashlib.sha256(f"key-{tid}".encode()).hexdigest(),
                },
            )
    return t1, t2


async def _cleanup_tenants(engine: AsyncEngine, *tenant_ids: uuid.UUID) -> None:
    async with engine.begin() as conn:
        for tid in tenant_ids:
            await conn.execute(text("DELETE FROM tenants WHERE id = :id"), {"id": tid})


@pytest.mark.integration
async def test_database_constraints_reject_bad_data() -> None:
    """Docker integration test: verify every DB constraint rejects bad data with exact SQLSTATE & name."""
    owner_engine = create_async_engine(_owner_url(), poolclass=NullPool)
    t1, t2 = await _seed_two_tenants(owner_engine)
    lead_a = uuid.uuid4()
    outbox_a = uuid.uuid4()

    try:
        async with owner_engine.begin() as conn:
            await conn.execute(
                text(
                    """
                    INSERT INTO leads (
                        id, tenant_id, external_lead_id, idempotency_key,
                        name, company, email, message, correlation_id
                    )
                    VALUES (
                        :id, :tenant_id, :ext, :idem,
                        'Alice', 'Acme', 'alice@example.com', 'hello', 'corr-1'
                    )
                    """
                ),
                {"id": lead_a, "tenant_id": t1, "ext": "ext-1", "idem": "idem-1"},
            )
            await conn.execute(
                text(
                    """
                    INSERT INTO outbox_events (
                        id, tenant_id, lead_id, event_type, payload, delivery_id
                    )
                    VALUES (:id, :tenant_id, :lead_id, 'LEAD_QUALIFIED', '{}'::jsonb, :del_id)
                    """
                ),
                {
                    "id": outbox_a,
                    "tenant_id": t1,
                    "lead_id": lead_a,
                    "del_id": uuid.uuid4(),
                },
            )

            # 1. Duplicate (tenant_id, external_lead_id) rejected
            with pytest.raises(IntegrityError) as exc_info:
                async with conn.begin_nested():
                    await conn.execute(
                        text(
                            """
                            INSERT INTO leads (tenant_id, external_lead_id, name, email, correlation_id)
                            VALUES (:tid, 'ext-1', 'Dup', 'dup@example.com', 'corr-2')
                            """
                        ),
                        {"tid": t1},
                    )
            _assert_pg_constraint(
                exc_info,
                expected_sqlstate="23505",
                expected_constraint="uq_leads_tenant_external_id",
            )

            # 2. Duplicate (tenant_id, idempotency_key) rejected
            with pytest.raises(IntegrityError) as exc_info:
                async with conn.begin_nested():
                    await conn.execute(
                        text(
                            """
                            INSERT INTO leads (tenant_id, external_lead_id, idempotency_key, name, email, correlation_id)
                            VALUES (:tid, 'ext-2', 'idem-1', 'DupIdem', 'dup2@example.com', 'corr-3')
                            """
                        ),
                        {"tid": t1},
                    )
            _assert_pg_constraint(
                exc_info,
                expected_sqlstate="23505",
                expected_constraint="uq_leads_tenant_idempotency_key",
            )

            # Partial unique allows multiple NULL idempotency_key rows for same tenant
            await conn.execute(
                text(
                    """
                    INSERT INTO leads (tenant_id, external_lead_id, idempotency_key, name, email, correlation_id)
                    VALUES
                        (:tid, 'ext-null-1', NULL, 'N1', 'n1@example.com', 'corr-n1'),
                        (:tid, 'ext-null-2', NULL, 'N2', 'n2@example.com', 'corr-n2')
                    """
                ),
                {"tid": t1},
            )

            # 3. Bad lead status rejected
            with pytest.raises(IntegrityError) as exc_info:
                async with conn.begin_nested():
                    await conn.execute(
                        text(
                            """
                            INSERT INTO leads (tenant_id, external_lead_id, name, email, status, correlation_id)
                            VALUES (:tid, 'ext-bad-status', 'Bad', 'bad@example.com', 'BOGUS', 'corr-4')
                            """
                        ),
                        {"tid": t1},
                    )
            _assert_pg_constraint(
                exc_info,
                expected_sqlstate="23514",
                expected_constraint="ck_leads_status",
            )

            # 4. Score 101 and -1 rejected
            for bad_score in (101, -1):
                with pytest.raises(IntegrityError) as exc_info:
                    async with conn.begin_nested():
                        await conn.execute(
                            text(
                                """
                                INSERT INTO qualification_results
                                    (tenant_id, lead_id, score, tier, intent_category, reasoning, model_name)
                                VALUES (:tid, :lid, :score, 'HOT', 'demo', 'valid', 'mock')
                                """
                            ),
                            {"tid": t1, "lid": lead_a, "score": bad_score},
                        )
                _assert_pg_constraint(
                    exc_info,
                    expected_sqlstate="23514",
                    expected_constraint="ck_qualification_results_score",
                )

            # 5. Tier 'LUKEWARM' rejected
            with pytest.raises(IntegrityError) as exc_info:
                async with conn.begin_nested():
                    await conn.execute(
                        text(
                            """
                            INSERT INTO qualification_results
                                (tenant_id, lead_id, score, tier, intent_category, reasoning, model_name)
                            VALUES (:tid, :lid, 50, 'LUKEWARM', 'demo', 'valid', 'mock')
                            """
                        ),
                        {"tid": t1, "lid": lead_a},
                    )
            _assert_pg_constraint(
                exc_info,
                expected_sqlstate="23514",
                expected_constraint="ck_qualification_results_tier",
            )

            # 6. 251-char reasoning rejected directly by CHECK constraint (TEXT column)
            with pytest.raises(IntegrityError) as exc_info:
                async with conn.begin_nested():
                    await conn.execute(
                        text(
                            """
                            INSERT INTO qualification_results
                                (tenant_id, lead_id, score, tier, intent_category, reasoning, model_name)
                            VALUES (:tid, :lid, 80, 'HOT', 'demo', :reasoning, 'mock')
                            """
                        ),
                        {"tid": t1, "lid": lead_a, "reasoning": "x" * 251},
                    )
            _assert_pg_constraint(
                exc_info,
                expected_sqlstate="23514",
                expected_constraint="ck_qualification_results_reasoning_len",
            )

            # 7. Bad outbox status rejected
            with pytest.raises(IntegrityError) as exc_info:
                async with conn.begin_nested():
                    await conn.execute(
                        text(
                            """
                            INSERT INTO outbox_events
                                (tenant_id, lead_id, event_type, payload, delivery_id, status)
                            VALUES (:tid, :lid, 'OTHER', '{}'::jsonb, :did, 'UNKNOWN_STATE')
                            """
                        ),
                        {"tid": t1, "lid": lead_a, "did": uuid.uuid4()},
                    )
            _assert_pg_constraint(
                exc_info,
                expected_sqlstate="23514",
                expected_constraint="ck_outbox_events_status",
            )

            # 8. Cross-tenant composite FK rejected across child tables
            with pytest.raises(IntegrityError) as exc_info:
                async with conn.begin_nested():
                    await conn.execute(
                        text(
                            """
                            INSERT INTO qualification_results
                                (tenant_id, lead_id, score, tier, intent_category, reasoning, model_name)
                            VALUES (:tid, :lid, 80, 'HOT', 'demo', 'cross tenant', 'mock')
                            """
                        ),
                        {"tid": t2, "lid": lead_a},
                    )
            _assert_pg_constraint(
                exc_info,
                expected_sqlstate="23503",
                expected_constraint="fk_qualification_results_lead_tenant",
            )

            with pytest.raises(IntegrityError) as exc_info:
                async with conn.begin_nested():
                    await conn.execute(
                        text(
                            """
                            INSERT INTO outbox_events
                                (tenant_id, lead_id, event_type, payload, delivery_id)
                            VALUES (:tid, :lid, 'CROSS', '{}'::jsonb, :did)
                            """
                        ),
                        {"tid": t2, "lid": lead_a, "did": uuid.uuid4()},
                    )
            _assert_pg_constraint(
                exc_info,
                expected_sqlstate="23503",
                expected_constraint="fk_outbox_events_lead_tenant",
            )

            now = datetime.now(timezone.utc)
            with pytest.raises(IntegrityError) as exc_info:
                async with conn.begin_nested():
                    await conn.execute(
                        text(
                            """
                            INSERT INTO delivery_attempts
                                (tenant_id, outbox_event_id, attempt_number, started_at, finished_at, latency_ms, correlation_id)
                            VALUES (:tid, :oid, 1, :s, :f, 10, 'corr-x')
                            """
                        ),
                        {"tid": t2, "oid": outbox_a, "s": now, "f": now},
                    )
            _assert_pg_constraint(
                exc_info,
                expected_sqlstate="23503",
                expected_constraint="fk_delivery_attempts_outbox_tenant",
            )

            with pytest.raises(IntegrityError) as exc_info:
                async with conn.begin_nested():
                    await conn.execute(
                        text(
                            """
                            INSERT INTO lead_notes (tenant_id, lead_id, content)
                            VALUES (:tid, :lid, 'cross tenant note')
                            """
                        ),
                        {"tid": t2, "lid": lead_a},
                    )
            _assert_pg_constraint(
                exc_info,
                expected_sqlstate="23503",
                expected_constraint="fk_lead_notes_lead_tenant",
            )

            # 9. set_updated_at() trigger refreshes updated_at on UPDATE
            before = (
                await conn.execute(
                    text("SELECT updated_at FROM leads WHERE id = :id"), {"id": lead_a}
                )
            ).scalar_one()
            await conn.execute(
                text("UPDATE leads SET company = 'Acme Updated' WHERE id = :id"),
                {"id": lead_a},
            )
            after = (
                await conn.execute(
                    text("SELECT updated_at FROM leads WHERE id = :id"), {"id": lead_a}
                )
            ).scalar_one()
            assert after > before
    finally:
        await _cleanup_tenants(owner_engine, t1, t2)
        await owner_engine.dispose()


@pytest.mark.integration
async def test_leadrelay_app_grants_match_architecture() -> None:
    """Docker integration test: verify leadrelay_app privileges match least-privilege contract."""
    app_engine = create_async_engine(settings.DATABASE_URL, poolclass=NullPool)
    expected_table_privs: dict[str, dict[str, bool]] = {
        "leads": {"SELECT": True, "INSERT": True, "UPDATE": True, "DELETE": False, "TRUNCATE": False},
        "qualification_results": {"SELECT": True, "INSERT": True, "UPDATE": False, "DELETE": False, "TRUNCATE": False},
        "outbox_events": {"SELECT": True, "INSERT": True, "UPDATE": True, "DELETE": False, "TRUNCATE": False},
        "delivery_attempts": {"SELECT": True, "INSERT": True, "UPDATE": False, "DELETE": False, "TRUNCATE": False},
        "qualification_dead_letters": {"SELECT": True, "INSERT": True, "UPDATE": False, "DELETE": False, "TRUNCATE": False},
        "lead_notes": {"SELECT": True, "INSERT": True, "UPDATE": False, "DELETE": False, "TRUNCATE": False},
        "alembic_version": {"SELECT": False, "INSERT": False, "UPDATE": False, "DELETE": False, "TRUNCATE": False},
    }

    try:
        async with app_engine.connect() as conn:
            for table_name, privs in expected_table_privs.items():
                for priv, expected in privs.items():
                    actual = (
                        await conn.execute(
                            text("SELECT has_table_privilege('leadrelay_app', :tbl, :priv)"),
                            {"tbl": table_name, "priv": priv},
                        )
                    ).scalar_one()
                    assert actual is expected, (
                        f"Privilege mismatch on {table_name}.{priv}: expected {expected}, got {actual}"
                    )

            for priv in ("INSERT", "UPDATE", "DELETE", "TRUNCATE"):
                actual = (
                    await conn.execute(
                        text("SELECT has_table_privilege('leadrelay_app', 'tenants', :priv)"),
                        {"priv": priv},
                    )
                ).scalar_one()
                assert actual is False, f"tenants.{priv} must be revoked for leadrelay_app"

            allowed_tenant_cols = (
                "id",
                "slug",
                "name",
                "crm_webhook_url",
                "is_active",
                "created_at",
                "updated_at",
            )
            for col in allowed_tenant_cols:
                has_col = (
                    await conn.execute(
                        text(
                            "SELECT has_column_privilege('leadrelay_app', 'tenants', :col, 'SELECT')"
                        ),
                        {"col": col},
                    )
                ).scalar_one()
                assert has_col is True, f"Expected SELECT on tenants.{col}"

            for secret_col in ("webhook_secret", "api_key_hash"):
                has_secret_col = (
                    await conn.execute(
                        text(
                            "SELECT has_column_privilege('leadrelay_app', 'tenants', :col, 'SELECT')"
                        ),
                        {"col": secret_col},
                    )
                ).scalar_one()
                assert has_secret_col is False, (
                    f"tenants.{secret_col} must NOT be selectable by leadrelay_app"
                )
    finally:
        await app_engine.dispose()


@pytest.mark.integration
async def test_future_owner_table_has_no_default_app_privileges() -> None:
    """Docker integration test: verify tables created by owner get zero default grants for leadrelay_app."""
    owner_engine = create_async_engine(_owner_url(), poolclass=NullPool)
    app_engine = create_async_engine(settings.DATABASE_URL, poolclass=NullPool)
    throwaway = f"throwaway_priv_check_{uuid.uuid4().hex[:8]}"

    try:
        async with owner_engine.begin() as conn:
            await conn.execute(
                text(f"CREATE TABLE {throwaway} (id INTEGER PRIMARY KEY, note TEXT)")
            )

        async with app_engine.connect() as conn:
            for priv in ("SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE"):
                has_priv = (
                    await conn.execute(
                        text("SELECT has_table_privilege('leadrelay_app', :tbl, :priv)"),
                        {"tbl": throwaway, "priv": priv},
                    )
                ).scalar_one()
                assert has_priv is False, (
                    f"Unexpected default {priv} privilege on future owner table {throwaway}"
                )

            with pytest.raises(ProgrammingError) as exc_info:
                await conn.execute(text(f"SELECT * FROM {throwaway}"))
            pg_err = getattr(exc_info.value.orig, "__cause__", None) or exc_info.value.orig
            assert getattr(pg_err, "sqlstate", None) == "42501"
    finally:
        async with owner_engine.begin() as conn:
            await conn.execute(text(f"DROP TABLE IF EXISTS {throwaway}"))
        await owner_engine.dispose()
        await app_engine.dispose()


@pytest.mark.integration
async def test_alembic_upgrade_downgrade_upgrade_roundtrip() -> None:
    """Docker integration test: run upgrade/downgrade/upgrade on a scratch DB without touching shared DB."""
    repo_root = Path(__file__).resolve().parents[2]
    owner_url_obj = make_url(_owner_url())
    scratch_db = f"leadrelay_alembic_scratch_{uuid.uuid4().hex[:8]}"
    admin_url = owner_url_obj.set(database="postgres")
    scratch_url = owner_url_obj.set(database=scratch_db)

    admin_engine = create_async_engine(
        admin_url.render_as_string(hide_password=False),
        isolation_level="AUTOCOMMIT",
        poolclass=NullPool,
    )
    scratch_engine: AsyncEngine | None = None

    try:
        async with admin_engine.connect() as conn:
            await conn.execute(
                text(f'CREATE DATABASE "{scratch_db}" OWNER "{owner_url_obj.username}"')
            )

        env = os.environ.copy()
        env["DATABASE_OWNER_URL"] = scratch_url.render_as_string(hide_password=False)

        for args in (
            ["alembic", "upgrade", "head"],
            ["alembic", "downgrade", "base"],
            ["alembic", "upgrade", "head"],
        ):
            proc = subprocess.run(
                args,
                cwd=repo_root,
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )
            assert proc.returncode == 0, f"{' '.join(args)} failed:\n{proc.stderr}"

        scratch_engine = create_async_engine(
            scratch_url.render_as_string(hide_password=False), poolclass=NullPool
        )
        async with scratch_engine.connect() as conn:
            tables = {
                row[0]
                for row in (
                    await conn.execute(
                        text(
                            "SELECT tablename FROM pg_tables WHERE schemaname = 'public'"
                        )
                    )
                ).all()
            }
            assert tables == {
                "alembic_version",
                "tenants",
                "leads",
                "qualification_results",
                "outbox_events",
                "delivery_attempts",
                "qualification_dead_letters",
                "lead_notes",
            }
            expected_head = ScriptDirectory.from_config(
                AlembicConfig(str(repo_root / "alembic.ini"))
            ).get_current_head()
            version = (
                await conn.execute(text("SELECT version_num FROM alembic_version"))
            ).scalar_one()
            assert version == expected_head
            assert (
                await conn.execute(
                    text("SELECT has_table_privilege('leadrelay_app', 'leads', 'SELECT')")
                )
            ).scalar_one() is True
            assert (
                await conn.execute(
                    text("SELECT has_table_privilege('leadrelay_app', 'alembic_version', 'SELECT')")
                )
            ).scalar_one() is False
    finally:
        if scratch_engine is not None:
            await scratch_engine.dispose()
        async with admin_engine.connect() as conn:
            await conn.execute(
                text(f'DROP DATABASE IF EXISTS "{scratch_db}" WITH (FORCE)')
            )
            exists = (
                await conn.execute(
                    text("SELECT 1 FROM pg_database WHERE datname = :name"),
                    {"name": scratch_db},
                )
            ).scalar_one_or_none()
            assert exists is None
        await admin_engine.dispose()
