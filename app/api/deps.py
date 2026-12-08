import hashlib
from collections.abc import AsyncIterator
from uuid import UUID

from fastapi import Depends, Header, HTTPException, status
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.logging import bind_tenant_id
from app.db.session import system_session, tenant_session

_AUTH_ERROR_DETAIL = "Invalid or missing API key"


def _unauthorized() -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail=_AUTH_ERROR_DETAIL,
    )


async def get_tenant_from_api_key(
    x_api_key: str | None = Header(default=None, alias="X-API-Key"),
) -> UUID:
    """Authenticate tenant requests via X-API-Key SHA-256 lookup."""
    if x_api_key is None or not x_api_key.strip():
        raise _unauthorized()

    key_hash = hashlib.sha256(x_api_key.encode("utf-8")).hexdigest()

    # Tenants store only the SHA-256 hash (api_key_hash) and lookup happens via
    # an indexed SECURITY DEFINER query in PostgreSQL rather than returning hashes
    # to Python; no Python-side hmac.compare_digest occurs here.
    async with system_session() as session:
        row = (
            await session.execute(
                text(
                    "SELECT tenant_id, is_active "
                    "FROM public.fn_resolve_tenant_by_api_key_hash(:key_hash)"
                ),
                {"key_hash": key_hash},
            )
        ).mappings().one_or_none()

    if row is None or not bool(row["is_active"]):
        raise _unauthorized()

    tenant_id = UUID(str(row["tenant_id"]))
    bind_tenant_id(tenant_id)
    return tenant_id


async def get_tenant_session(
    tenant_id: UUID = Depends(get_tenant_from_api_key),
) -> AsyncIterator[AsyncSession]:
    """Yield a transaction-local, RLS-scoped AsyncSession for the authenticated tenant."""
    async with tenant_session(tenant_id) as session:
        yield session
