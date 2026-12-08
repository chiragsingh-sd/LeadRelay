from typing import Any
from uuid import UUID

from pydantic import BaseModel, Field, field_validator


class WebhookLeadIn(BaseModel):
    """Inbound webhook payload schema validated after raw-body HMAC verification."""

    external_lead_id: str | None = None
    name: str
    company: str = ""
    email: str
    message: str = ""
    source_metadata: dict[str, Any] = Field(default_factory=dict)

    @field_validator("external_lead_id", mode="before")
    @classmethod
    def _clean_optional_external_id(cls, value: Any) -> str | None:
        if value is None:
            return None
        if not isinstance(value, str):
            raise ValueError("external_lead_id must be a string")
        cleaned = value.strip()
        if not cleaned:
            return None
        if len(cleaned) > 255:
            raise ValueError("external_lead_id must be at most 255 characters")
        return cleaned

    @field_validator("name", "email", mode="before")
    @classmethod
    def _clean_required_text(cls, value: Any) -> str:
        if not isinstance(value, str):
            raise ValueError("value must be a non-empty string")
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("value must not be empty")
        if len(cleaned) > 255:
            raise ValueError("value must be at most 255 characters")
        return cleaned

    @field_validator("company", mode="before")
    @classmethod
    def _clean_company(cls, value: Any) -> str:
        if value is None:
            return ""
        if not isinstance(value, str):
            raise ValueError("company must be a string")
        cleaned = value.strip()
        if len(cleaned) > 255:
            raise ValueError("company must be at most 255 characters")
        return cleaned

    @field_validator("message", mode="before")
    @classmethod
    def _clean_message(cls, value: Any) -> str:
        if value is None:
            return ""
        if not isinstance(value, str):
            raise ValueError("message must be a string")
        return value


class WebhookLeadOut(BaseModel):
    """Response body returned by POST /v1/webhooks/{tenant_slug}/leads."""

    lead_id: UUID
    status: str
    duplicate: bool
    correlation_id: str
