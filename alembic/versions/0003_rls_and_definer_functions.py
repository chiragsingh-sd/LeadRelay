"""Enable fail-closed PostgreSQL RLS policies and narrow SECURITY DEFINER functions.

Revision ID: 0003_rls_and_definer_functions
Revises: 0002_app_role_grants
Create Date: 2026-12-08 00:03:00

"""
from typing import Sequence, Union

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "0003_rls_and_definer_functions"
down_revision: Union[str, Sequence[str], None] = "0002_app_role_grants"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

_APP_ROLE = "leadrelay_app"

_TENANT_OWNED_TABLES = (
    "leads",
    "qualification_results",
    "outbox_events",
    "delivery_attempts",
    "qualification_dead_letters",
    "lead_notes",
)


def upgrade() -> None:
    # 1. Enable RLS (NO FORCE ROW LEVEL SECURITY: runtime connects as non-owner
    # leadrelay_app with NOBYPASSRLS, while owner-owned SECURITY DEFINER functions
    # and owner test fixtures remain unblocked).
    op.execute("ALTER TABLE public.tenants ENABLE ROW LEVEL SECURITY;")
    op.execute(
        """
        CREATE POLICY p_tenants_tenant_isolation ON public.tenants
            USING (id = NULLIF(pg_catalog.current_setting('app.current_tenant_id', true), '')::uuid)
            WITH CHECK (id = NULLIF(pg_catalog.current_setting('app.current_tenant_id', true), '')::uuid);
        """
    )

    for table_name in _TENANT_OWNED_TABLES:
        op.execute(f"ALTER TABLE public.{table_name} ENABLE ROW LEVEL SECURITY;")
        op.execute(
            f"""
            CREATE POLICY p_{table_name}_tenant_isolation ON public.{table_name}
                USING (tenant_id = NULLIF(pg_catalog.current_setting('app.current_tenant_id', true), '')::uuid)
                WITH CHECK (tenant_id = NULLIF(pg_catalog.current_setting('app.current_tenant_id', true), '')::uuid);
            """
        )

    # 2. Controlled cross-tenant exceptions (narrow SECURITY DEFINER functions)
    op.execute(
        """
        CREATE OR REPLACE FUNCTION public.fn_resolve_tenant_for_webhook(p_slug TEXT)
        RETURNS TABLE (
            tenant_id UUID,
            webhook_secret VARCHAR(255),
            is_active BOOLEAN
        )
        LANGUAGE sql
        STABLE
        SECURITY DEFINER
        SET search_path = pg_catalog, public
        AS $$
            SELECT t.id AS tenant_id, t.webhook_secret, t.is_active
            FROM public.tenants AS t
            WHERE t.slug = p_slug
            LIMIT 1;
        $$;
        """
    )
    op.execute(
        "REVOKE ALL ON FUNCTION public.fn_resolve_tenant_for_webhook(TEXT) FROM PUBLIC;"
    )
    op.execute(
        f"GRANT EXECUTE ON FUNCTION public.fn_resolve_tenant_for_webhook(TEXT) TO {_APP_ROLE};"
    )

    op.execute(
        """
        CREATE OR REPLACE FUNCTION public.fn_resolve_tenant_by_api_key_hash(p_api_key_hash TEXT)
        RETURNS TABLE (
            tenant_id UUID,
            is_active BOOLEAN
        )
        LANGUAGE sql
        STABLE
        SECURITY DEFINER
        SET search_path = pg_catalog, public
        AS $$
            SELECT t.id AS tenant_id, t.is_active
            FROM public.tenants AS t
            WHERE t.api_key_hash = p_api_key_hash
            LIMIT 1;
        $$;
        """
    )
    op.execute(
        "REVOKE ALL ON FUNCTION public.fn_resolve_tenant_by_api_key_hash(TEXT) FROM PUBLIC;"
    )
    op.execute(
        f"GRANT EXECUTE ON FUNCTION public.fn_resolve_tenant_by_api_key_hash(TEXT) TO {_APP_ROLE};"
    )

    op.execute(
        """
        CREATE OR REPLACE FUNCTION public.fn_discover_stale_work(
            p_ingested_before TIMESTAMPTZ,
            p_pending_before TIMESTAMPTZ,
            p_now TIMESTAMPTZ DEFAULT pg_catalog.now(),
            p_batch_limit INTEGER DEFAULT 100
        )
        RETURNS TABLE (
            tenant_id UUID,
            entity_id UUID,
            kind TEXT
        )
        LANGUAGE sql
        STABLE
        SECURITY DEFINER
        SET search_path = pg_catalog, public
        AS $$
            SELECT candidates.tenant_id, candidates.entity_id, candidates.kind
            FROM (
                SELECT
                    l.tenant_id,
                    l.id AS entity_id,
                    'stale_ingested'::TEXT AS kind,
                    l.created_at AS sort_ts
                FROM public.leads AS l
                WHERE l.status = 'INGESTED'
                  AND (l.qualify_lease_expires_at IS NULL OR l.qualify_lease_expires_at < p_now)
                  AND l.created_at <= p_ingested_before

                UNION ALL

                SELECT
                    o.tenant_id,
                    o.id AS entity_id,
                    'due_pending'::TEXT AS kind,
                    o.next_attempt_at AS sort_ts
                FROM public.outbox_events AS o
                WHERE o.status = 'PENDING'
                  AND o.next_attempt_at <= p_now
                  AND o.next_attempt_at <= p_pending_before

                UNION ALL

                SELECT
                    o.tenant_id,
                    o.id AS entity_id,
                    'expired_in_flight'::TEXT AS kind,
                    o.lease_expires_at AS sort_ts
                FROM public.outbox_events AS o
                WHERE o.status = 'IN_FLIGHT'
                  AND o.lease_expires_at < p_now

                UNION ALL

                SELECT
                    l.tenant_id,
                    l.id AS entity_id,
                    'orphaned_scored'::TEXT AS kind,
                    l.updated_at AS sort_ts
                FROM public.leads AS l
                WHERE l.status = 'SCORED'
                  AND l.updated_at <= p_ingested_before
                  AND NOT EXISTS (
                      SELECT 1
                      FROM public.outbox_events AS o
                      WHERE o.lead_id = l.id
                        AND o.tenant_id = l.tenant_id
                  )
            ) AS candidates
            ORDER BY candidates.sort_ts ASC
            LIMIT GREATEST(p_batch_limit, 0);
        $$;
        """
    )
    op.execute(
        "REVOKE ALL ON FUNCTION public.fn_discover_stale_work(TIMESTAMPTZ, TIMESTAMPTZ, TIMESTAMPTZ, INTEGER) FROM PUBLIC;"
    )
    op.execute(
        f"GRANT EXECUTE ON FUNCTION public.fn_discover_stale_work(TIMESTAMPTZ, TIMESTAMPTZ, TIMESTAMPTZ, INTEGER) TO {_APP_ROLE};"
    )


def downgrade() -> None:
    op.execute(
        f"REVOKE ALL ON FUNCTION public.fn_discover_stale_work(TIMESTAMPTZ, TIMESTAMPTZ, TIMESTAMPTZ, INTEGER) FROM {_APP_ROLE};"
    )
    op.execute(
        "DROP FUNCTION IF EXISTS public.fn_discover_stale_work(TIMESTAMPTZ, TIMESTAMPTZ, TIMESTAMPTZ, INTEGER);"
    )

    op.execute(
        f"REVOKE ALL ON FUNCTION public.fn_resolve_tenant_by_api_key_hash(TEXT) FROM {_APP_ROLE};"
    )
    op.execute(
        "DROP FUNCTION IF EXISTS public.fn_resolve_tenant_by_api_key_hash(TEXT);"
    )

    op.execute(
        f"REVOKE ALL ON FUNCTION public.fn_resolve_tenant_for_webhook(TEXT) FROM {_APP_ROLE};"
    )
    op.execute(
        "DROP FUNCTION IF EXISTS public.fn_resolve_tenant_for_webhook(TEXT);"
    )

    for table_name in reversed(_TENANT_OWNED_TABLES):
        op.execute(f"DROP POLICY IF EXISTS p_{table_name}_tenant_isolation ON public.{table_name};")
        op.execute(f"ALTER TABLE public.{table_name} DISABLE ROW LEVEL SECURITY;")

    op.execute("DROP POLICY IF EXISTS p_tenants_tenant_isolation ON public.tenants;")
    op.execute("ALTER TABLE public.tenants DISABLE ROW LEVEL SECURITY;")
