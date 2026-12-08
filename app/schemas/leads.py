from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, Field

LeadStatus = Literal[
    "INGESTED",
    "SCORED",
    "DISPATCH_PENDING",
    "DISPATCHED",
    "DISPATCH_FAILED",
    "FAILED_PERMANENT",
]

LeadTier = Literal["HOT", "WARM", "COLD"]


class QualificationSummaryOut(BaseModel):
    """Qualification summary embedded on lead list and detail responses."""

    score: int
    tier: LeadTier
    intent_category: str
    reasoning: str
    attempts_used: int
    model_name: str
    created_at: datetime


class OutboxSummaryOut(BaseModel):
    """Latest outbox delivery summary exposed on lead detail (omits claimed_by)."""

    id: UUID
    delivery_id: UUID
    status: str
    attempt_count: int
    replay_count: int
    last_http_status: int | None
    last_error: str | None
    next_attempt_at: datetime
    updated_at: datetime


class LeadListItemOut(BaseModel):
    """Tenant-scoped lead summary item for GET /v1/leads."""

    id: UUID
    external_lead_id: str
    idempotency_key: str | None
    name: str
    company: str
    email: str
    status: LeadStatus
    correlation_id: str
    qualification: QualificationSummaryOut | None
    created_at: datetime
    updated_at: datetime


class LeadListResponse(BaseModel):
    """Keyset-paginated list of leads for the authenticated tenant."""

    items: list[LeadListItemOut]
    next_cursor: str | None


class LeadDetailOut(LeadListItemOut):
    """Full tenant-scoped lead detail excluding internal raw_payload and secrets."""

    message: str
    source_metadata: dict[str, Any] = Field(default_factory=dict)
    outbox: OutboxSummaryOut | None


class ReplayOut(BaseModel):
    """Response returned when a failed lead delivery is queued for replay."""

    lead_id: UUID
    outbox_event_id: UUID
    delivery_id: UUID
    status: str
    replay_count: int
