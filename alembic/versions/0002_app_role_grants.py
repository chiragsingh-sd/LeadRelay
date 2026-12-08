"""Enforce least-privilege grants for the runtime leadrelay_app role.

Revision ID: 0002_app_role_grants
Revises: 0001_initial_schema
Create Date: 2026-12-08 00:02:00

"""
from typing import Sequence, Union

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "0002_app_role_grants"
down_revision: Union[str, Sequence[str], None] = "0001_initial_schema"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

_APP_ROLE = "leadrelay_app"
_ALL_TABLES = (
    "tenants",
    "leads",
    "qualification_results",
    "outbox_events",
    "delivery_attempts",
    "qualification_dead_letters",
    "lead_notes",
    "alembic_version",
)


def upgrade() -> None:
    for table_name in _ALL_TABLES:
        op.execute(f"REVOKE ALL ON TABLE {table_name} FROM PUBLIC, {_APP_ROLE};")

    # tenants: column-level SELECT excluding webhook_secret and api_key_hash
    op.execute(
        f"GRANT SELECT (id, slug, name, crm_webhook_url, is_active, created_at, updated_at) "
        f"ON TABLE tenants TO {_APP_ROLE};"
    )
    op.execute(f"GRANT SELECT, INSERT, UPDATE ON TABLE leads TO {_APP_ROLE};")
    op.execute(
        f"GRANT SELECT, INSERT ON TABLE qualification_results TO {_APP_ROLE};"
    )
    op.execute(f"GRANT SELECT, INSERT, UPDATE ON TABLE outbox_events TO {_APP_ROLE};")
    op.execute(f"GRANT SELECT, INSERT ON TABLE delivery_attempts TO {_APP_ROLE};")
    op.execute(
        f"GRANT SELECT, INSERT ON TABLE qualification_dead_letters TO {_APP_ROLE};"
    )
    op.execute(f"GRANT SELECT, INSERT ON TABLE lead_notes TO {_APP_ROLE};")


def downgrade() -> None:
    for table_name in _ALL_TABLES:
        op.execute(f"REVOKE ALL ON TABLE {table_name} FROM {_APP_ROLE};")
