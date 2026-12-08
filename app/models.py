"""SQLAlchemy ORM models for LeadRelay's multi-tenant RLS schema."""

from datetime import datetime
from typing import Any
import uuid

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


def _uuid_primary_key() -> Mapped[uuid.UUID]:
    return mapped_column(
        UUID(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4,
        server_default=text("gen_random_uuid()"),
    )


def _utc_timestamp_column() -> Mapped[datetime]:
    return mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )


class Base(DeclarativeBase):
    """Declarative base for all LeadRelay ORM models."""


class Tenant(Base):
    __tablename__ = "tenants"
    __table_args__ = (
        UniqueConstraint("slug", name="uq_tenants_slug"),
        UniqueConstraint("api_key_hash", name="uq_tenants_api_key_hash"),
    )

    id: Mapped[uuid.UUID] = _uuid_primary_key()
    slug: Mapped[str] = mapped_column(String(100), nullable=False)
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    webhook_secret: Mapped[str] = mapped_column(String(255), nullable=False)
    crm_webhook_url: Mapped[str | None] = mapped_column(String(500), nullable=True)
    api_key_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    is_active: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=text("true")
    )
    created_at: Mapped[datetime] = _utc_timestamp_column()
    updated_at: Mapped[datetime] = _utc_timestamp_column()


class Lead(Base):
    __tablename__ = "leads"
    __table_args__ = (
        UniqueConstraint("tenant_id", "external_lead_id", name="uq_leads_tenant_external_id"),
        UniqueConstraint("id", "tenant_id", name="uq_leads_id_tenant"),
        Index(
            "uq_leads_tenant_idempotency_key",
            "tenant_id",
            "idempotency_key",
            unique=True,
            postgresql_where=text("idempotency_key IS NOT NULL"),
        ),
        CheckConstraint(
            "status IN ('INGESTED', 'SCORED', 'DISPATCH_PENDING', 'DISPATCHED', 'DISPATCH_FAILED', 'FAILED_PERMANENT')",
            name="ck_leads_status",
        ),
        CheckConstraint("qualify_attempts >= 0", name="ck_leads_qualify_attempts"),
        Index(
            "ix_leads_tenant_status_created_id",
            "tenant_id",
            "status",
            text("created_at DESC"),
            text("id DESC"),
        ),
        Index(
            "ix_leads_tenant_created_id",
            "tenant_id",
            text("created_at DESC"),
            text("id DESC"),
        ),
        Index(
            "ix_leads_status_lease_created",
            "status",
            "qualify_lease_expires_at",
            "created_at",
        ),
    )

    id: Mapped[uuid.UUID] = _uuid_primary_key()
    tenant_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("tenants.id", ondelete="CASCADE", name="fk_leads_tenant_id"),
        nullable=False,
    )
    external_lead_id: Mapped[str] = mapped_column(String(255), nullable=False)
    idempotency_key: Mapped[str | None] = mapped_column(String(255), nullable=True)
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    company: Mapped[str] = mapped_column(
        String(255), nullable=False, default="", server_default=text("''")
    )
    email: Mapped[str] = mapped_column(String(255), nullable=False)
    message: Mapped[str] = mapped_column(
        Text, nullable=False, default="", server_default=text("''")
    )
    source_metadata: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb")
    )
    raw_payload: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb")
    )
    status: Mapped[str] = mapped_column(
        String(32), nullable=False, default="INGESTED", server_default=text("'INGESTED'")
    )
    qualify_lease_expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    qualify_attempts: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default=text("0")
    )
    correlation_id: Mapped[str] = mapped_column(String(128), nullable=False)
    created_at: Mapped[datetime] = _utc_timestamp_column()
    updated_at: Mapped[datetime] = _utc_timestamp_column()


class QualificationResult(Base):
    __tablename__ = "qualification_results"
    __table_args__ = (
        ForeignKeyConstraint(
            ["lead_id", "tenant_id"],
            ["leads.id", "leads.tenant_id"],
            ondelete="CASCADE",
            name="fk_qualification_results_lead_tenant",
        ),
        UniqueConstraint("lead_id", name="uq_qualification_results_lead_id"),
        CheckConstraint("score >= 0 AND score <= 100", name="ck_qualification_results_score"),
        CheckConstraint(
            "tier IN ('HOT', 'WARM', 'COLD')",
            name="ck_qualification_results_tier",
        ),
        CheckConstraint(
            "char_length(reasoning) <= 250",
            name="ck_qualification_results_reasoning_len",
        ),
        CheckConstraint(
            "char_length(btrim(intent_category)) > 0",
            name="ck_qualification_results_intent_nonempty",
        ),
        CheckConstraint("attempts_used >= 1", name="ck_qualification_results_attempts_used"),
        Index("ix_qualification_results_tenant_tier_lead", "tenant_id", "tier", "lead_id"),
    )

    id: Mapped[uuid.UUID] = _uuid_primary_key()
    tenant_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("tenants.id", ondelete="CASCADE", name="fk_qualification_results_tenant_id"),
        nullable=False,
    )
    lead_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    score: Mapped[int] = mapped_column(Integer, nullable=False)
    tier: Mapped[str] = mapped_column(String(16), nullable=False)
    intent_category: Mapped[str] = mapped_column(String(128), nullable=False)
    reasoning: Mapped[str] = mapped_column(Text, nullable=False)
    attempts_used: Mapped[int] = mapped_column(
        Integer, nullable=False, default=1, server_default=text("1")
    )
    model_name: Mapped[str] = mapped_column(String(128), nullable=False)
    created_at: Mapped[datetime] = _utc_timestamp_column()
    updated_at: Mapped[datetime] = _utc_timestamp_column()


class OutboxEvent(Base):
    __tablename__ = "outbox_events"
    __table_args__ = (
        ForeignKeyConstraint(
            ["lead_id", "tenant_id"],
            ["leads.id", "leads.tenant_id"],
            ondelete="CASCADE",
            name="fk_outbox_events_lead_tenant",
        ),
        UniqueConstraint("id", "tenant_id", name="uq_outbox_events_id_tenant"),
        UniqueConstraint("delivery_id", name="uq_outbox_events_delivery_id"),
        UniqueConstraint("lead_id", "event_type", name="uq_outbox_events_lead_event"),
        CheckConstraint(
            "status IN ('PENDING', 'IN_FLIGHT', 'DELIVERED', 'FAILED')",
            name="ck_outbox_events_status",
        ),
        CheckConstraint("attempt_count >= 0", name="ck_outbox_events_attempt_count"),
        CheckConstraint(
            "attempt_floor >= 0 AND attempt_floor <= attempt_count",
            name="ck_outbox_events_attempt_floor",
        ),
        CheckConstraint("replay_count >= 0", name="ck_outbox_events_replay_count"),
        Index("ix_outbox_status_next_attempt", "status", "next_attempt_at"),
        Index(
            "ix_outbox_in_flight_lease",
            "lease_expires_at",
            postgresql_where=text("status = 'IN_FLIGHT'"),
        ),
        Index("ix_outbox_tenant_lead_created", "tenant_id", "lead_id", text("created_at DESC")),
    )

    id: Mapped[uuid.UUID] = _uuid_primary_key()
    tenant_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("tenants.id", ondelete="CASCADE", name="fk_outbox_events_tenant_id"),
        nullable=False,
    )
    lead_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    event_type: Mapped[str] = mapped_column(
        String(64), nullable=False, default="LEAD_QUALIFIED", server_default=text("'LEAD_QUALIFIED'")
    )
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    delivery_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    status: Mapped[str] = mapped_column(
        String(32), nullable=False, default="PENDING", server_default=text("'PENDING'")
    )
    attempt_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default=text("0")
    )
    attempt_floor: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default=text("0")
    )
    next_attempt_at: Mapped[datetime] = _utc_timestamp_column()
    lease_expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    claimed_by: Mapped[str | None] = mapped_column(String(128), nullable=True)
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    last_http_status: Mapped[int | None] = mapped_column(Integer, nullable=True)
    replay_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default=text("0")
    )
    created_at: Mapped[datetime] = _utc_timestamp_column()
    updated_at: Mapped[datetime] = _utc_timestamp_column()


class DeliveryAttempt(Base):
    __tablename__ = "delivery_attempts"
    __table_args__ = (
        ForeignKeyConstraint(
            ["outbox_event_id", "tenant_id"],
            ["outbox_events.id", "outbox_events.tenant_id"],
            ondelete="CASCADE",
            name="fk_delivery_attempts_outbox_tenant",
        ),
        UniqueConstraint(
            "outbox_event_id", "attempt_number", name="uq_delivery_attempts_outbox_attempt"
        ),
        CheckConstraint("attempt_number >= 1", name="ck_delivery_attempts_attempt_number"),
        CheckConstraint("latency_ms >= 0", name="ck_delivery_attempts_latency_ms"),
        Index(
            "ix_delivery_attempts_tenant_outbox_attempt",
            "tenant_id",
            "outbox_event_id",
            text("attempt_number DESC"),
        ),
    )

    id: Mapped[uuid.UUID] = _uuid_primary_key()
    tenant_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("tenants.id", ondelete="CASCADE", name="fk_delivery_attempts_tenant_id"),
        nullable=False,
    )
    outbox_event_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    attempt_number: Mapped[int] = mapped_column(Integer, nullable=False)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    finished_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    http_status: Mapped[int | None] = mapped_column(Integer, nullable=True)
    error_class: Mapped[str | None] = mapped_column(String(128), nullable=True)
    error_detail: Mapped[str | None] = mapped_column(String(500), nullable=True)
    latency_ms: Mapped[int] = mapped_column(Integer, nullable=False)
    correlation_id: Mapped[str] = mapped_column(String(128), nullable=False)
    created_at: Mapped[datetime] = _utc_timestamp_column()


class QualificationDeadLetter(Base):
    __tablename__ = "qualification_dead_letters"
    __table_args__ = (
        ForeignKeyConstraint(
            ["lead_id", "tenant_id"],
            ["leads.id", "leads.tenant_id"],
            ondelete="CASCADE",
            name="fk_qualification_dead_letters_lead_tenant",
        ),
        CheckConstraint("attempts >= 1", name="ck_qualification_dead_letters_attempts"),
        Index("ix_qual_dlq_tenant_created", "tenant_id", text("created_at DESC")),
        Index("ix_qual_dlq_tenant_lead", "tenant_id", "lead_id"),
    )

    id: Mapped[uuid.UUID] = _uuid_primary_key()
    tenant_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey(
            "tenants.id", ondelete="CASCADE", name="fk_qualification_dead_letters_tenant_id"
        ),
        nullable=False,
    )
    lead_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    error_class: Mapped[str] = mapped_column(String(128), nullable=False)
    attempts: Mapped[int] = mapped_column(Integer, nullable=False)
    last_response_excerpt: Mapped[str | None] = mapped_column(String(500), nullable=True)
    task_id: Mapped[str | None] = mapped_column(String(128), nullable=True)
    correlation_id: Mapped[str] = mapped_column(String(128), nullable=False)
    created_at: Mapped[datetime] = _utc_timestamp_column()


class LeadNote(Base):
    __tablename__ = "lead_notes"
    __table_args__ = (
        ForeignKeyConstraint(
            ["lead_id", "tenant_id"],
            ["leads.id", "leads.tenant_id"],
            ondelete="CASCADE",
            name="fk_lead_notes_lead_tenant",
        ),
        Index("ix_lead_notes_tenant_lead", "tenant_id", "lead_id", "created_at"),
    )

    id: Mapped[uuid.UUID] = _uuid_primary_key()
    tenant_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("tenants.id", ondelete="CASCADE", name="fk_lead_notes_tenant_id"),
        nullable=False,
    )
    lead_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    content: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[datetime] = _utc_timestamp_column()
