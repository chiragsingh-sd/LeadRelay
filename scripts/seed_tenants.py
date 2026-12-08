"""Explicit, idempotent seed script for local synthetic tenants.

This script is NEVER imported or executed during application startup.
It connects strictly with the database OWNER role (`DATABASE_OWNER_URL`) because
the runtime role (`leadrelay_app`) has no INSERT privilege on `tenants`.

How to run manually against the Docker Compose stack:
    docker compose run --rm --no-deps migrate python -m scripts.seed_tenants
"""

from __future__ import annotations

import asyncio
import hashlib
import os
import sys
from pathlib import Path

from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

# Allow running both as `python -m scripts.seed_tenants` and `python scripts/seed_tenants.py`
_REPO_ROOT = Path(__file__).resolve().parents[1]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from app.config import settings  # noqa: E402

SYNTHETIC_TENANTS: tuple[dict[str, str], ...] = (
    {
        "slug": "tenant-a",
        "name": "Synthetic Tenant A (Local Dev)",
        "webhook_secret": "local-dev-only-webhook-secret-tenant-a",
        "plaintext_api_key": "local-dev-only-api-key-tenant-a",
    },
    {
        "slug": "tenant-b",
        "name": "Synthetic Tenant B (Local Dev)",
        "webhook_secret": "local-dev-only-webhook-secret-tenant-b",
        "plaintext_api_key": "local-dev-only-api-key-tenant-b",
    },
)


def hash_api_key(plaintext_api_key: str) -> str:
    return hashlib.sha256(plaintext_api_key.encode("utf-8")).hexdigest()


async def seed_tenants(owner_url: str) -> list[dict[str, str]]:
    """Idempotently insert synthetic Tenant A and Tenant B using the owner role."""
    engine = create_async_engine(owner_url, poolclass=NullPool)
    results: list[dict[str, str]] = []
    try:
        async with engine.begin() as conn:
            for item in SYNTHETIC_TENANTS:
                api_key_hash = hash_api_key(item["plaintext_api_key"])
                inserted_id = (
                    await conn.execute(
                        text(
                            """
                            INSERT INTO tenants (
                                slug, name, webhook_secret, crm_webhook_url, api_key_hash, is_active
                            )
                            VALUES (
                                :slug, :name, :webhook_secret, :crm_webhook_url, :api_key_hash, true
                            )
                            ON CONFLICT (slug) DO NOTHING
                            RETURNING id
                            """
                        ),
                        {
                            "slug": item["slug"],
                            "name": item["name"],
                            "webhook_secret": item["webhook_secret"],
                            "crm_webhook_url": settings.MOCK_CRM_URL,
                            "api_key_hash": api_key_hash,
                        },
                    )
                ).scalar_one_or_none()

                if inserted_id is not None:
                    results.append(
                        {
                            "slug": item["slug"],
                            "id": str(inserted_id),
                            "status": "created",
                        }
                    )
                else:
                    existing_id = (
                        await conn.execute(
                            text("SELECT id FROM tenants WHERE slug = :slug"),
                            {"slug": item["slug"]},
                        )
                    ).scalar_one()
                    results.append(
                        {
                            "slug": item["slug"],
                            "id": str(existing_id),
                            "status": "already_exists",
                        }
                    )
    finally:
        await engine.dispose()
    return results


def main() -> None:
    owner_url = os.getenv("DATABASE_OWNER_URL") or settings.DATABASE_OWNER_URL
    if not owner_url:
        raise SystemExit(
            "ERROR: DATABASE_OWNER_URL must be set (run via the migrate service: "
            "docker compose run --rm --no-deps migrate python -m scripts.seed_tenants)"
        )

    seeded = asyncio.run(seed_tenants(owner_url))
    for row in seeded:
        print(f"seed slug={row['slug']} id={row['id']} status={row['status']}")


if __name__ == "__main__":
    main()
