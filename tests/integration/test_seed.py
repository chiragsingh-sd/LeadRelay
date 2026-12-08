import os
import subprocess
from pathlib import Path

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from app.config import settings
from scripts.seed_tenants import SYNTHETIC_TENANTS, hash_api_key


@pytest.mark.integration
async def test_seed_script_is_idempotent() -> None:
    """Docker integration test: running seed_tenants twice creates Tenant A & B with no duplicates."""
    owner_url = settings.TEST_DATABASE_OWNER_URL
    assert owner_url, "TEST_DATABASE_OWNER_URL must be set for seed verification"

    repo_root = Path(__file__).resolve().parents[2]
    env = os.environ.copy()
    env["DATABASE_OWNER_URL"] = owner_url

    engine = create_async_engine(owner_url, poolclass=NullPool)
    slugs = [item["slug"] for item in SYNTHETIC_TENANTS]

    try:
        async with engine.connect() as conn:
            pre_existing = {
                row[0]
                for row in (
                    await conn.execute(
                        text("SELECT slug FROM tenants WHERE slug = ANY(:slugs)"),
                        {"slugs": slugs},
                    )
                ).all()
            }

        first = subprocess.run(
            ["python", "-m", "scripts.seed_tenants"],
            cwd=repo_root,
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert first.returncode == 0, f"First seed failed:\n{first.stderr}"

        second = subprocess.run(
            ["python", "-m", "scripts.seed_tenants"],
            cwd=repo_root,
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert second.returncode == 0, f"Second seed failed:\n{second.stderr}"
        assert "status=already_exists" in second.stdout

        async with engine.connect() as conn:
            rows = (
                await conn.execute(
                    text(
                        """
                        SELECT slug, webhook_secret, crm_webhook_url, api_key_hash, is_active
                        FROM tenants
                        WHERE slug = ANY(:slugs)
                        ORDER BY slug
                        """
                    ),
                    {"slugs": slugs},
                )
            ).mappings().all()

            assert len(rows) == 2
            by_slug = {row["slug"]: row for row in rows}
            for item in SYNTHETIC_TENANTS:
                row = by_slug[item["slug"]]
                assert row["webhook_secret"] == item["webhook_secret"]
                assert row["crm_webhook_url"] == settings.MOCK_CRM_URL
                assert row["api_key_hash"] == hash_api_key(item["plaintext_api_key"])
                assert row["api_key_hash"] != item["plaintext_api_key"]
                assert len(row["api_key_hash"]) == 64
                assert row["is_active"] is True
    finally:
        created_by_test = [slug for slug in slugs if slug not in pre_existing]
        if created_by_test:
            async with engine.begin() as conn:
                await conn.execute(
                    text("DELETE FROM tenants WHERE slug = ANY(:slugs)"),
                    {"slugs": created_by_test},
                )
        await engine.dispose()
