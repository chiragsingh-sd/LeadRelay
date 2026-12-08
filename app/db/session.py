import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any
from uuid import UUID
from weakref import WeakKeyDictionary

from sqlalchemy import text
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.pool import AsyncAdaptedQueuePool

from app.config import settings

_loop_engines: WeakKeyDictionary[asyncio.AbstractEventLoop, AsyncEngine] = (
    WeakKeyDictionary()
)
_loop_session_factories: WeakKeyDictionary[
    asyncio.AbstractEventLoop, async_sessionmaker[AsyncSession]
] = WeakKeyDictionary()


def create_runtime_engine(
    *,
    poolclass: type[Any] = AsyncAdaptedQueuePool,
    **engine_kwargs: Any,
) -> AsyncEngine:
    """Create an async engine connecting strictly as the restricted runtime role."""
    return create_async_engine(
        settings.DATABASE_URL,
        poolclass=poolclass,
        pool_pre_ping=True if poolclass is AsyncAdaptedQueuePool else False,
        **engine_kwargs,
    )


def create_session_factory(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    """Create an AsyncSession factory that preserves loaded values after commit."""
    return async_sessionmaker(
        bind=engine,
        class_=AsyncSession,
        expire_on_commit=False,
        autoflush=False,
    )


def get_runtime_session_factory() -> async_sessionmaker[AsyncSession]:
    """Return a per-event-loop runtime session factory to avoid cross-loop pool bleed."""
    loop = asyncio.get_running_loop()
    factory = _loop_session_factories.get(loop)
    if factory is None:
        engine = create_runtime_engine()
        factory = create_session_factory(engine)
        _loop_engines[loop] = engine
        _loop_session_factories[loop] = factory
    return factory


async def dispose_runtime_engines() -> None:
    """Dispose the current event loop's runtime engine on shutdown."""
    loop = asyncio.get_running_loop()
    _loop_session_factories.pop(loop, None)
    engine = _loop_engines.pop(loop, None)
    if engine is not None:
        await engine.dispose()


def validate_tenant_uuid(tenant_id: UUID | str | None) -> UUID:
    """Validate that tenant_id is a non-empty UUID or UUID string."""
    if isinstance(tenant_id, UUID):
        return tenant_id
    if isinstance(tenant_id, str) and tenant_id.strip():
        try:
            return UUID(tenant_id.strip())
        except ValueError as exc:
            raise ValueError(f"Invalid tenant_id UUID: {tenant_id!r}") from exc
    raise ValueError("tenant_id must be a valid UUID")


async def _assert_non_autocommit_transaction(session: AsyncSession) -> None:
    """Reject AUTOCOMMIT connections because transaction-local set_config would expire immediately."""
    bind = session.get_bind()
    if bind.get_execution_options().get("isolation_level") == "AUTOCOMMIT":
        raise RuntimeError(
            "Transactional tenant/system sessions must not use AUTOCOMMIT isolation"
        )
    conn = await session.connection()
    if conn.sync_connection is not None:
        if (
            conn.sync_connection.get_execution_options().get("isolation_level")
            == "AUTOCOMMIT"
        ):
            raise RuntimeError(
                "Transactional tenant/system sessions must not use AUTOCOMMIT isolation"
            )
        dbapi_conn = getattr(
            getattr(conn.sync_connection, "connection", None),
            "dbapi_connection",
            None,
        )
        if getattr(dbapi_conn, "autocommit", False) is True:
            raise RuntimeError(
                "Transactional tenant/system sessions must not use AUTOCOMMIT isolation"
            )
    isolation_level = await conn.get_isolation_level()
    if isolation_level == "AUTOCOMMIT":
        raise RuntimeError(
            "Transactional tenant/system sessions must not use AUTOCOMMIT isolation"
        )
    if not session.in_transaction():
        raise RuntimeError("Session must have an active transaction")


@asynccontextmanager
async def _managed_runtime_transaction(
    session_factory: async_sessionmaker[AsyncSession] | None,
) -> AsyncIterator[AsyncSession]:
    """Open a non-autocommit session transaction that handles commits/aborts safely."""
    factory = session_factory or get_runtime_session_factory()

    async with factory() as session:
        await session.begin()
        try:
            await _assert_non_autocommit_transaction(session)
            yield session
            sync_tx = session.sync_session.get_transaction()
            if sync_tx is not None and sync_tx.is_active:
                await session.commit()
            elif session.in_transaction():
                await session.rollback()
        except BaseException:
            if session.in_transaction():
                await session.rollback()
            raise


@asynccontextmanager
async def tenant_session(
    tenant_id: UUID | str | None,
    *,
    session_factory: async_sessionmaker[AsyncSession] | None = None,
) -> AsyncIterator[AsyncSession]:
    """Open a transaction-scoped, RLS-enforced AsyncSession for a single tenant.

    Validates tenant_id, begins a non-autocommit transaction, and binds
    `app.current_tenant_id` locally to that transaction via parameterized
    `pg_catalog.set_config(..., true)` so context vanishes on commit/rollback.
    """
    tenant_uuid = validate_tenant_uuid(tenant_id)

    async with _managed_runtime_transaction(session_factory) as session:
        await session.execute(
            text(
                "SELECT pg_catalog.set_config('app.current_tenant_id', :tid, true)"
            ),
            {"tid": str(tenant_uuid)},
        )
        # Verify the transaction-local setting persisted past the set_config statement
        # (on an AUTOCOMMIT connection it would already have cleared to '').
        persisted = (
            await session.execute(
                text("SELECT pg_catalog.current_setting('app.current_tenant_id', true)")
            )
        ).scalar_one_or_none()
        if persisted != str(tenant_uuid):
            raise RuntimeError(
                "Transaction-local tenant context did not persist (possible AUTOCOMMIT)"
            )
        yield session


@asynccontextmanager
async def system_session(
    *,
    session_factory: async_sessionmaker[AsyncSession] | None = None,
) -> AsyncIterator[AsyncSession]:
    """Open a context-less runtime transaction solely for SECURITY DEFINER lookups.

    Does NOT set `app.current_tenant_id`, so RLS fails closed (0 rows / denied)
    if any direct tenant-owned table access is attempted inside this block.
    """
    async with _managed_runtime_transaction(session_factory) as session:
        yield session
