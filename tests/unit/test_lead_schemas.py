import base64
import json
import uuid
from datetime import datetime, timezone

import pytest
from fastapi import HTTPException
from pydantic import TypeAdapter, ValidationError

from app.schemas.leads import (
    LeadDetailOut,
    LeadListItemOut,
    LeadStatus,
    LeadTier,
    OutboxSummaryOut,
    QualificationSummaryOut,
)
from app.services.lead_service import decode_lead_cursor, encode_lead_cursor


@pytest.mark.unit
def test_cursor_roundtrip_preserves_microseconds_and_uuid() -> None:
    ts = datetime(2026, 12, 1, 15, 30, 45, 987654, tzinfo=timezone.utc)
    lead_id = uuid.uuid4()

    encoded = encode_lead_cursor(ts, lead_id)
    decoded_ts, decoded_id = decode_lead_cursor(encoded)

    assert decoded_ts == ts
    assert decoded_id == lead_id


@pytest.mark.unit
@pytest.mark.parametrize(
    "bad_cursor",
    [
        "",
        "   ",
        "not-valid-base64!!!",
        base64.urlsafe_b64encode(b"not-json").decode("ascii"),
        base64.urlsafe_b64encode(b'["list"]').decode("ascii"),
        base64.urlsafe_b64encode(b'{"created_at":"2026-12-01T00:00:00+00:00"}').decode(
            "ascii"
        ),
        base64.urlsafe_b64encode(
            json.dumps(
                {
                    "created_at": "2026-12-01T00:00:00",  # naive timestamp
                    "id": str(uuid.uuid4()),
                }
            ).encode("utf-8")
        ).decode("ascii"),
        base64.urlsafe_b64encode(
            json.dumps(
                {
                    "created_at": "2026-12-01T00:00:00+00:00",
                    "id": "not-a-uuid",
                }
            ).encode("utf-8")
        ).decode("ascii"),
    ],
)
def test_invalid_cursor_rejected_with_422(bad_cursor: str) -> None:
    with pytest.raises(HTTPException) as exc_info:
        decode_lead_cursor(bad_cursor)
    assert exc_info.value.status_code == 422


@pytest.mark.unit
def test_invalid_status_and_tier_literals_rejected() -> None:
    status_adapter = TypeAdapter(LeadStatus)
    tier_adapter = TypeAdapter(LeadTier)

    assert status_adapter.validate_python("INGESTED") == "INGESTED"
    assert tier_adapter.validate_python("HOT") == "HOT"

    with pytest.raises(ValidationError):
        status_adapter.validate_python("INVALID_STATE")

    with pytest.raises(ValidationError):
        tier_adapter.validate_python("SUPER_HOT")


@pytest.mark.unit
def test_schemas_exclude_raw_payload_and_internal_fields() -> None:
    assert "raw_payload" not in LeadListItemOut.model_fields
    assert "raw_payload" not in LeadDetailOut.model_fields
    assert "webhook_secret" not in LeadDetailOut.model_fields
    assert "api_key_hash" not in LeadDetailOut.model_fields
    assert "claimed_by" not in OutboxSummaryOut.model_fields

    now = datetime.now(timezone.utc)
    detail = LeadDetailOut.model_validate(
        {
            "id": uuid.uuid4(),
            "external_lead_id": "ext-1",
            "idempotency_key": "idem-1",
            "name": "Alice",
            "company": "Acme",
            "email": "alice@example.com",
            "status": "DISPATCHED",
            "correlation_id": "corr-1",
            "qualification": QualificationSummaryOut(
                score=90,
                tier="HOT",
                intent_category="demo",
                reasoning="High intent",
                attempts_used=1,
                model_name="mock-v1",
                created_at=now,
            ),
            "created_at": now,
            "updated_at": now,
            "message": "Hello",
            "source_metadata": {"source": "web"},
            "raw_payload": {"should_not_leak": True},
            "outbox": {
                "id": uuid.uuid4(),
                "delivery_id": uuid.uuid4(),
                "status": "DELIVERED",
                "attempt_count": 1,
                "replay_count": 0,
                "last_http_status": 200,
                "last_error": None,
                "next_attempt_at": now,
                "updated_at": now,
                "claimed_by": "worker-secret-token",
            },
        }
    )
    dumped = detail.model_dump()
    assert "raw_payload" not in dumped
    assert dumped["outbox"] is not None
    assert "claimed_by" not in dumped["outbox"]
