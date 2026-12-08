from uuid import UUID

from fastapi import APIRouter, Depends, Query, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import get_tenant_from_api_key, get_tenant_session
from app.core.logging import bind_lead_id
from app.schemas.leads import (
    LeadDetailOut,
    LeadListResponse,
    LeadStatus,
    LeadTier,
    ReplayOut,
)
from app.services.lead_service import (
    get_tenant_lead_detail,
    list_tenant_leads,
    replay_tenant_lead,
)

router = APIRouter(prefix="/v1/leads", tags=["leads"])


@router.get("", response_model=LeadListResponse)
async def list_leads(
    status_filter: LeadStatus | None = Query(default=None, alias="status"),
    tier_filter: LeadTier | None = Query(default=None, alias="tier"),
    limit: int = Query(default=20, ge=1, le=100),
    cursor: str | None = Query(default=None),
    session: AsyncSession = Depends(get_tenant_session),
) -> LeadListResponse:
    """List authenticated tenant leads with status/tier filters and keyset pagination."""
    return await list_tenant_leads(
        session,
        status_filter=status_filter,
        tier_filter=tier_filter,
        limit=limit,
        cursor=cursor,
    )


@router.get("/{lead_id}", response_model=LeadDetailOut)
async def get_lead_detail(
    lead_id: UUID,
    session: AsyncSession = Depends(get_tenant_session),
) -> LeadDetailOut:
    """Fetch a single tenant lead (404 when absent or owned by another tenant)."""
    bind_lead_id(lead_id)
    return await get_tenant_lead_detail(session, lead_id=lead_id)


@router.post(
    "/{lead_id}/replay",
    response_model=ReplayOut,
    status_code=status.HTTP_202_ACCEPTED,
)
async def replay_lead_delivery(
    lead_id: UUID,
    tenant_id: UUID = Depends(get_tenant_from_api_key),
) -> ReplayOut:
    """Guarded-reset a failed outbox delivery to PENDING and enqueue dispatch after commit."""
    bind_lead_id(lead_id)
    return await replay_tenant_lead(tenant_id, lead_id=lead_id)
