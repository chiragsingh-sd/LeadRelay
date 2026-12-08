"""Create initial schema, constraints, indexes, and updated_at triggers.

Revision ID: 0001_initial_schema
Revises:
Create Date: 2026-12-08 00:01:00

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision: str = "0001_initial_schema"
down_revision: Union[str, Sequence[str], None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

_TRIGGER_TABLES = (
    "tenants",
    "leads",
    "qualification_results",
    "outbox_events",
)


def upgrade() -> None:
    op.create_table(
        "tenants",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True),
            server_default=sa.text("gen_random_uuid()"),
            nullable=False,
        ),
        sa.Column("slug", sa.String(length=100), nullable=False),
        sa.Column("name", sa.String(length=255), nullable=False),
        sa.Column("webhook_secret", sa.String(length=255), nullable=False),
        sa.Column("crm_webhook_url", sa.String(length=500), nullable=True),
        sa.Column("api_key_hash", sa.String(length=64), nullable=False),
        sa.Column(
            "is_active",
            sa.Boolean(),
            server_default=sa.text("true"),
            nullable=False,
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id", name="pk_tenants"),
        sa.UniqueConstraint("slug", name="uq_tenants_slug"),
        sa.UniqueConstraint("api_key_hash", name="uq_tenants_api_key_hash"),
    )

    op.create_table(
        "leads",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True),
            server_default=sa.text("gen_random_uuid()"),
            nullable=False,
        ),
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("external_lead_id", sa.String(length=255), nullable=False),
        sa.Column("idempotency_key", sa.String(length=255), nullable=True),
        sa.Column("name", sa.String(length=255), nullable=False),
        sa.Column(
            "company",
            sa.String(length=255),
            server_default=sa.text("''"),
            nullable=False,
        ),
        sa.Column("email", sa.String(length=255), nullable=False),
        sa.Column(
            "message",
            sa.Text(),
            server_default=sa.text("''"),
            nullable=False,
        ),
        sa.Column(
            "source_metadata",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
        ),
        sa.Column(
            "raw_payload",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
        ),
        sa.Column(
            "status",
            sa.String(length=32),
            server_default=sa.text("'INGESTED'"),
            nullable=False,
        ),
        sa.Column("qualify_lease_expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "qualify_attempts",
            sa.Integer(),
            server_default=sa.text("0"),
            nullable=False,
        ),
        sa.Column("correlation_id", sa.String(length=128), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "status IN ('INGESTED', 'SCORED', 'DISPATCH_PENDING', 'DISPATCHED', 'DISPATCH_FAILED', 'FAILED_PERMANENT')",
            name="ck_leads_status",
        ),
        sa.CheckConstraint("qualify_attempts >= 0", name="ck_leads_qualify_attempts"),
        sa.ForeignKeyConstraint(
            ["tenant_id"],
            ["tenants.id"],
            name="fk_leads_tenant_id",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_leads"),
        sa.UniqueConstraint("id", "tenant_id", name="uq_leads_id_tenant"),
        sa.UniqueConstraint(
            "tenant_id", "external_lead_id", name="uq_leads_tenant_external_id"
        ),
    )
    op.create_index(
        "uq_leads_tenant_idempotency_key",
        "leads",
        ["tenant_id", "idempotency_key"],
        unique=True,
        postgresql_where=sa.text("idempotency_key IS NOT NULL"),
    )
    op.create_index(
        "ix_leads_tenant_status_created_id",
        "leads",
        ["tenant_id", "status", sa.text("created_at DESC"), sa.text("id DESC")],
    )
    op.create_index(
        "ix_leads_tenant_created_id",
        "leads",
        ["tenant_id", sa.text("created_at DESC"), sa.text("id DESC")],
    )
    op.create_index(
        "ix_leads_status_lease_created",
        "leads",
        ["status", "qualify_lease_expires_at", "created_at"],
    )

    op.create_table(
        "qualification_results",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True),
            server_default=sa.text("gen_random_uuid()"),
            nullable=False,
        ),
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("lead_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("score", sa.Integer(), nullable=False),
        sa.Column("tier", sa.String(length=16), nullable=False),
        sa.Column("intent_category", sa.String(length=128), nullable=False),
        sa.Column("reasoning", sa.Text(), nullable=False),
        sa.Column(
            "attempts_used",
            sa.Integer(),
            server_default=sa.text("1"),
            nullable=False,
        ),
        sa.Column("model_name", sa.String(length=128), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "score >= 0 AND score <= 100", name="ck_qualification_results_score"
        ),
        sa.CheckConstraint(
            "tier IN ('HOT', 'WARM', 'COLD')", name="ck_qualification_results_tier"
        ),
        sa.CheckConstraint(
            "char_length(reasoning) <= 250",
            name="ck_qualification_results_reasoning_len",
        ),
        sa.CheckConstraint(
            "char_length(btrim(intent_category)) > 0",
            name="ck_qualification_results_intent_nonempty",
        ),
        sa.CheckConstraint(
            "attempts_used >= 1", name="ck_qualification_results_attempts_used"
        ),
        sa.ForeignKeyConstraint(
            ["lead_id", "tenant_id"],
            ["leads.id", "leads.tenant_id"],
            name="fk_qualification_results_lead_tenant",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_id"],
            ["tenants.id"],
            name="fk_qualification_results_tenant_id",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_qualification_results"),
        sa.UniqueConstraint("lead_id", name="uq_qualification_results_lead_id"),
    )
    op.create_index(
        "ix_qualification_results_tenant_tier_lead",
        "qualification_results",
        ["tenant_id", "tier", "lead_id"],
    )

    op.create_table(
        "outbox_events",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True),
            server_default=sa.text("gen_random_uuid()"),
            nullable=False,
        ),
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("lead_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column(
            "event_type",
            sa.String(length=64),
            server_default=sa.text("'LEAD_QUALIFIED'"),
            nullable=False,
        ),
        sa.Column(
            "payload", postgresql.JSONB(astext_type=sa.Text()), nullable=False
        ),
        sa.Column("delivery_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column(
            "status",
            sa.String(length=32),
            server_default=sa.text("'PENDING'"),
            nullable=False,
        ),
        sa.Column(
            "attempt_count",
            sa.Integer(),
            server_default=sa.text("0"),
            nullable=False,
        ),
        sa.Column(
            "attempt_floor",
            sa.Integer(),
            server_default=sa.text("0"),
            nullable=False,
        ),
        sa.Column(
            "next_attempt_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("claimed_by", sa.String(length=128), nullable=True),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.Column("last_http_status", sa.Integer(), nullable=True),
        sa.Column(
            "replay_count",
            sa.Integer(),
            server_default=sa.text("0"),
            nullable=False,
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "status IN ('PENDING', 'IN_FLIGHT', 'DELIVERED', 'FAILED')",
            name="ck_outbox_events_status",
        ),
        sa.CheckConstraint("attempt_count >= 0", name="ck_outbox_events_attempt_count"),
        sa.CheckConstraint(
            "attempt_floor >= 0 AND attempt_floor <= attempt_count",
            name="ck_outbox_events_attempt_floor",
        ),
        sa.CheckConstraint("replay_count >= 0", name="ck_outbox_events_replay_count"),
        sa.ForeignKeyConstraint(
            ["lead_id", "tenant_id"],
            ["leads.id", "leads.tenant_id"],
            name="fk_outbox_events_lead_tenant",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_id"],
            ["tenants.id"],
            name="fk_outbox_events_tenant_id",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_outbox_events"),
        sa.UniqueConstraint("delivery_id", name="uq_outbox_events_delivery_id"),
        sa.UniqueConstraint("id", "tenant_id", name="uq_outbox_events_id_tenant"),
        sa.UniqueConstraint("lead_id", "event_type", name="uq_outbox_events_lead_event"),
    )
    op.create_index(
        "ix_outbox_status_next_attempt",
        "outbox_events",
        ["status", "next_attempt_at"],
    )
    op.create_index(
        "ix_outbox_in_flight_lease",
        "outbox_events",
        ["lease_expires_at"],
        postgresql_where=sa.text("status = 'IN_FLIGHT'"),
    )
    op.create_index(
        "ix_outbox_tenant_lead_created",
        "outbox_events",
        ["tenant_id", "lead_id", sa.text("created_at DESC")],
    )

    op.create_table(
        "delivery_attempts",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True),
            server_default=sa.text("gen_random_uuid()"),
            nullable=False,
        ),
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("outbox_event_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("attempt_number", sa.Integer(), nullable=False),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("http_status", sa.Integer(), nullable=True),
        sa.Column("error_class", sa.String(length=128), nullable=True),
        sa.Column("error_detail", sa.String(length=500), nullable=True),
        sa.Column("latency_ms", sa.Integer(), nullable=False),
        sa.Column("correlation_id", sa.String(length=128), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "attempt_number >= 1", name="ck_delivery_attempts_attempt_number"
        ),
        sa.CheckConstraint("latency_ms >= 0", name="ck_delivery_attempts_latency_ms"),
        sa.ForeignKeyConstraint(
            ["outbox_event_id", "tenant_id"],
            ["outbox_events.id", "outbox_events.tenant_id"],
            name="fk_delivery_attempts_outbox_tenant",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_id"],
            ["tenants.id"],
            name="fk_delivery_attempts_tenant_id",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_delivery_attempts"),
        sa.UniqueConstraint(
            "outbox_event_id",
            "attempt_number",
            name="uq_delivery_attempts_outbox_attempt",
        ),
    )
    op.create_index(
        "ix_delivery_attempts_tenant_outbox_attempt",
        "delivery_attempts",
        ["tenant_id", "outbox_event_id", sa.text("attempt_number DESC")],
    )

    op.create_table(
        "qualification_dead_letters",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True),
            server_default=sa.text("gen_random_uuid()"),
            nullable=False,
        ),
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("lead_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("error_class", sa.String(length=128), nullable=False),
        sa.Column("attempts", sa.Integer(), nullable=False),
        sa.Column("last_response_excerpt", sa.String(length=500), nullable=True),
        sa.Column("task_id", sa.String(length=128), nullable=True),
        sa.Column("correlation_id", sa.String(length=128), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "attempts >= 1", name="ck_qualification_dead_letters_attempts"
        ),
        sa.ForeignKeyConstraint(
            ["lead_id", "tenant_id"],
            ["leads.id", "leads.tenant_id"],
            name="fk_qualification_dead_letters_lead_tenant",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_id"],
            ["tenants.id"],
            name="fk_qualification_dead_letters_tenant_id",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_qualification_dead_letters"),
    )
    op.create_index(
        "ix_qual_dlq_tenant_created",
        "qualification_dead_letters",
        ["tenant_id", sa.text("created_at DESC")],
    )
    op.create_index(
        "ix_qual_dlq_tenant_lead",
        "qualification_dead_letters",
        ["tenant_id", "lead_id"],
    )

    op.create_table(
        "lead_notes",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True),
            server_default=sa.text("gen_random_uuid()"),
            nullable=False,
        ),
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("lead_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("content", sa.Text(), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["lead_id", "tenant_id"],
            ["leads.id", "leads.tenant_id"],
            name="fk_lead_notes_lead_tenant",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_id"],
            ["tenants.id"],
            name="fk_lead_notes_tenant_id",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_lead_notes"),
    )
    op.create_index(
        "ix_lead_notes_tenant_lead",
        "lead_notes",
        ["tenant_id", "lead_id", "created_at"],
    )

    op.execute(
        """
        CREATE OR REPLACE FUNCTION set_updated_at()
        RETURNS TRIGGER AS $$
        BEGIN
            NEW.updated_at = clock_timestamp();
            RETURN NEW;
        END;
        $$ LANGUAGE plpgsql;
        """
    )
    for table_name in _TRIGGER_TABLES:
        op.execute(
            f"""
            CREATE TRIGGER trg_{table_name}_set_updated_at
            BEFORE UPDATE ON {table_name}
            FOR EACH ROW
            EXECUTE FUNCTION set_updated_at();
            """
        )


def downgrade() -> None:
    for table_name in reversed(_TRIGGER_TABLES):
        op.execute(f"DROP TRIGGER IF EXISTS trg_{table_name}_set_updated_at ON {table_name};")
    op.execute("DROP FUNCTION IF EXISTS set_updated_at();")

    op.drop_index("ix_lead_notes_tenant_lead", table_name="lead_notes")
    op.drop_table("lead_notes")

    op.drop_index("ix_qual_dlq_tenant_lead", table_name="qualification_dead_letters")
    op.drop_index("ix_qual_dlq_tenant_created", table_name="qualification_dead_letters")
    op.drop_table("qualification_dead_letters")

    op.drop_index(
        "ix_delivery_attempts_tenant_outbox_attempt", table_name="delivery_attempts"
    )
    op.drop_table("delivery_attempts")

    op.drop_index("ix_outbox_tenant_lead_created", table_name="outbox_events")
    op.drop_index("ix_outbox_in_flight_lease", table_name="outbox_events")
    op.drop_index("ix_outbox_status_next_attempt", table_name="outbox_events")
    op.drop_table("outbox_events")

    op.drop_index(
        "ix_qualification_results_tenant_tier_lead", table_name="qualification_results"
    )
    op.drop_table("qualification_results")

    op.drop_index("ix_leads_status_lease_created", table_name="leads")
    op.drop_index("ix_leads_tenant_created_id", table_name="leads")
    op.drop_index("ix_leads_tenant_status_created_id", table_name="leads")
    op.drop_index("uq_leads_tenant_idempotency_key", table_name="leads")
    op.drop_table("leads")

    op.drop_table("tenants")
