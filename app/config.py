"""Application settings and timeout-ordering invariants for LeadRelay."""

import os
from typing import Literal

from pydantic import field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class AppSettings(BaseSettings):
    """Typed runtime configuration loaded from environment variables or optional .env."""

    model_config = SettingsConfigDict(
        env_file=None if os.getenv("DISABLE_DOTENV") == "1" else ".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # Database credentials (least-privilege runtime role vs owner role for Alembic/tests)
    DATABASE_URL: str = (
        "postgresql+asyncpg://leadrelay_app:leadrelay_app_local@postgres:5432/leadrelay"
    )
    DATABASE_OWNER_URL: str | None = None
    TEST_DATABASE_OWNER_URL: str | None = None

    # Redis & Celery broker
    REDIS_URL: str = "redis://redis:6379/0"
    CELERY_BROKER_URL: str = "redis://redis:6379/0"
    CELERY_RESULT_BACKEND: str = "redis://redis:6379/1"
    CELERY_BROKER_VISIBILITY_TIMEOUT: int = 3600

    # LLM qualification provider (defaults to local mock_upstreams offline)
    LLM_PROVIDER: Literal["mock", "openai_compatible"] = "mock"
    MOCK_LLM_URL: str = "http://mock_upstreams:8001/mock-llm/qualify"
    LLM_BASE_URL: str = "http://mock_upstreams:8001/mock-llm/qualify"
    OPENAI_API_KEY: str | None = None
    LLM_MODEL: str = "mock-qualify-v1"
    LLM_MAX_LEAD_TEXT_CHARS: int = 2000
    LLM_CLIENT_CONNECT_TIMEOUT_SECONDS: float = 2.0
    LLM_CLIENT_READ_TIMEOUT_SECONDS: float = 8.0
    LLM_CLIENT_TOTAL_TIMEOUT_SECONDS: float = 10.0
    LLM_MAX_RETRIES: int = 4
    LLM_MAX_CORRECTION_ATTEMPTS: int = 2
    RETRY_BACKOFF_BASE_SECONDS: float = 1.0
    RETRY_BACKOFF_CAP_SECONDS: float = 30.0

    # Outbound CRM webhook delivery & SSRF allowlist
    MOCK_CRM_URL: str = "http://mock_upstreams:8001/mock-crm/leads"
    CRM_CLIENT_CONNECT_TIMEOUT_SECONDS: float = 2.0
    CRM_CLIENT_READ_TIMEOUT_SECONDS: float = 5.0
    CRM_CLIENT_TOTAL_TIMEOUT_SECONDS: float = 8.0
    CRM_MAX_ATTEMPTS: int = 5
    CRM_ALLOWED_HOSTS: str = "mock_upstreams,localhost,127.0.0.1"

    # Worker time limits, leases, and Beat reconciliation
    QUALIFY_SOFT_TIME_LIMIT_SECONDS: int = 30
    QUALIFY_HARD_TIME_LIMIT_SECONDS: int = 40
    QUALIFY_LEASE_SECONDS: int = 50
    STALE_INGESTED_SECONDS: int = 30
    MAX_QUALIFY_ATTEMPTS: int = 5

    DISPATCH_SOFT_TIME_LIMIT_SECONDS: int = 15
    DISPATCH_HARD_TIME_LIMIT_SECONDS: int = 25
    CRM_LEASE_SECONDS: int = 30
    PENDING_SLA_SECONDS: int = 30

    RECONCILE_INTERVAL_SECONDS: int = 15
    RECONCILE_BATCH_SIZE: int = 100
    RECONCILE_SOFT_TIME_LIMIT_SECONDS: int = 10
    RECONCILE_HARD_TIME_LIMIT_SECONDS: int = 20

    @property
    def CELERY_VISIBILITY_TIMEOUT_SECONDS(self) -> int:
        return self.CELERY_BROKER_VISIBILITY_TIMEOUT

    # HTTP edge & health probes
    WEBHOOK_MAX_BODY_BYTES: int = 65536
    WEBHOOK_ENQUEUE_TIMEOUT_SECONDS: float = 2.0
    READINESS_DB_TIMEOUT_SECONDS: float = 1.5
    READINESS_REDIS_TIMEOUT_SECONDS: float = 1.5
    READINESS_CELERY_TIMEOUT_SECONDS: float = 2.0
    READINESS_OVERALL_TIMEOUT_SECONDS: float = 3.0
    LOG_LEVEL: str = "INFO"

    @field_validator("OPENAI_API_KEY", mode="before")
    @classmethod
    def _normalize_blank_api_key(cls, value: str | None) -> str | None:
        if isinstance(value, str) and not value.strip():
            return None
        return value

    @model_validator(mode="after")
    def _enforce_timeout_hierarchy(self) -> "AppSettings":
        if not (
            self.CRM_CLIENT_TOTAL_TIMEOUT_SECONDS
            < self.DISPATCH_SOFT_TIME_LIMIT_SECONDS
            < self.DISPATCH_HARD_TIME_LIMIT_SECONDS
            < self.CRM_LEASE_SECONDS
            < self.CELERY_BROKER_VISIBILITY_TIMEOUT
        ):
            raise ValueError(
                "Invalid dispatch timeout ordering: require "
                "CRM_CLIENT_TOTAL_TIMEOUT < DISPATCH_SOFT < DISPATCH_HARD < CRM_LEASE < VISIBILITY_TIMEOUT"
            )
        if not (
            2 * self.LLM_CLIENT_TOTAL_TIMEOUT_SECONDS
            < self.QUALIFY_SOFT_TIME_LIMIT_SECONDS
            < self.QUALIFY_HARD_TIME_LIMIT_SECONDS
            < self.QUALIFY_LEASE_SECONDS
            < self.CELERY_BROKER_VISIBILITY_TIMEOUT
        ):
            raise ValueError(
                "Invalid qualify timeout ordering: require "
                "2*LLM_CLIENT_TOTAL_TIMEOUT < QUALIFY_SOFT < QUALIFY_HARD < QUALIFY_LEASE < VISIBILITY_TIMEOUT"
            )
        return self


Settings = AppSettings
settings = AppSettings()
