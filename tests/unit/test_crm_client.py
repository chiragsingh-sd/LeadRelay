import asyncio
import json
import uuid
from typing import Any

import httpx
import pytest

from app.core.security import redact_and_truncate
from app.services.crm_client import (
    CRMClient,
    PermanentCRMError,
    TransientCRMError,
    validate_crm_webhook_url,
)


@pytest.mark.unit
@pytest.mark.parametrize("status_code", [200, 201, 202, 204])
async def test_crm_client_2xx_success_and_required_headers(status_code: int) -> None:
    """Unit test: 2xx succeeds and sends X-Delivery-ID, Idempotency-Key, and X-Correlation-ID."""
    captured: dict[str, Any] = {}
    delivery_id = uuid.uuid4()

    def _handler(request: httpx.Request) -> httpx.Response:
        captured["headers"] = dict(request.headers)
        captured["body"] = json.loads(request.content.decode("utf-8"))
        return httpx.Response(status_code, json={"status": "synced"})

    client = CRMClient(
        allowed_hosts="mock_upstreams,crm.example.com",
        transport=httpx.MockTransport(_handler),
    )
    payload = {"lead_id": "123", "score": 90, "tier": "HOT"}
    outcome = await client.deliver(
        crm_webhook_url="https://crm.example.com/webhooks/leads",
        payload=payload,
        delivery_id=delivery_id,
        correlation_id="corr-unit-2xx",
    )
    assert outcome.http_status == status_code
    assert outcome.duplicate_acknowledged is False
    assert outcome.latency_ms >= 0
    assert captured["headers"]["x-delivery-id"] == str(delivery_id)
    assert captured["headers"]["idempotency-key"] == str(delivery_id)
    assert captured["headers"]["x-correlation-id"] == "corr-unit-2xx"
    assert captured["headers"]["content-type"] == "application/json"
    assert captured["body"] == payload


@pytest.mark.unit
async def test_crm_client_409_duplicate_delivery_treated_as_delivered() -> None:
    """Unit test: CRM 409 duplicate_delivery_detected counts as delivered; other 409 is permanent."""
    def _dup_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(409, json={"error": "duplicate_delivery_detected"})

    client = CRMClient(
        allowed_hosts="mock_upstreams",
        transport=httpx.MockTransport(_dup_handler),
    )
    outcome = await client.deliver(
        crm_webhook_url="http://mock_upstreams:8001/mock-crm/leads",
        payload={"lead_id": "1"},
        delivery_id=uuid.uuid4(),
        correlation_id="corr-dup-409",
    )
    assert outcome.http_status == 409
    assert outcome.duplicate_acknowledged is True

    def _other_409_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(409, json={"error": "schema_conflict"})

    other_client = CRMClient(
        allowed_hosts="mock_upstreams",
        transport=httpx.MockTransport(_other_409_handler),
    )
    with pytest.raises(PermanentCRMError) as exc_info:
        await other_client.deliver(
            crm_webhook_url="http://mock_upstreams:8001/mock-crm/leads",
            payload={"lead_id": "1"},
            delivery_id=uuid.uuid4(),
            correlation_id="corr-other-409",
        )
    assert exc_info.value.http_status == 409


@pytest.mark.unit
@pytest.mark.parametrize("status_code", [408, 429, 500, 502, 503, 504])
async def test_crm_client_transient_status_classification(status_code: int) -> None:
    """Unit test: 408/429/5xx classify as TransientCRMError and parse Retry-After."""
    def _handler(request: httpx.Request) -> httpx.Response:
        headers = {"Retry-After": "7"} if status_code == 429 else {}
        return httpx.Response(status_code, json={"error": "transient"}, headers=headers)

    client = CRMClient(
        allowed_hosts="mock_upstreams",
        transport=httpx.MockTransport(_handler),
    )
    with pytest.raises(TransientCRMError) as exc_info:
        await client.deliver(
            crm_webhook_url="http://mock_upstreams:8001/mock-crm/leads",
            payload={"lead_id": "1"},
            delivery_id=uuid.uuid4(),
            correlation_id="corr-transient",
        )
    assert exc_info.value.http_status == status_code
    if status_code == 429:
        assert exc_info.value.retry_after == 7.0
    else:
        assert exc_info.value.retry_after is None


@pytest.mark.unit
@pytest.mark.parametrize("status_code", [400, 401, 403, 404, 422, 302])
async def test_crm_client_permanent_4xx_and_redirects_fail_without_follow(
    status_code: int,
) -> None:
    """Unit test: permanent 4xx and unfollowed 3xx redirects raise PermanentCRMError."""
    def _handler(request: httpx.Request) -> httpx.Response:
        headers = {"Location": "http://169.254.169.254/latest"} if status_code == 302 else {}
        return httpx.Response(status_code, json={"error": "rejected"}, headers=headers)

    client = CRMClient(
        allowed_hosts="mock_upstreams",
        transport=httpx.MockTransport(_handler),
    )
    with pytest.raises(PermanentCRMError) as exc_info:
        await client.deliver(
            crm_webhook_url="http://mock_upstreams:8001/mock-crm/leads",
            payload={"lead_id": "1"},
            delivery_id=uuid.uuid4(),
            correlation_id="corr-perm",
        )
    assert exc_info.value.http_status == status_code


@pytest.mark.unit
@pytest.mark.parametrize(
    "exc_factory",
    [
        lambda req: httpx.ReadTimeout("read timeout", request=req),
        lambda req: httpx.ConnectTimeout("connect timeout", request=req),
        lambda req: httpx.ConnectError("connect failed", request=req),
        lambda req: httpx.NetworkError("network reset", request=req),
    ],
)
async def test_crm_client_timeouts_and_connect_errors_are_transient(
    exc_factory: Any,
) -> None:
    """Unit test: httpx timeouts and connect/network errors map to TransientCRMError."""
    def _handler(request: httpx.Request) -> httpx.Response:
        raise exc_factory(request)

    client = CRMClient(
        allowed_hosts="mock_upstreams",
        transport=httpx.MockTransport(_handler),
    )
    with pytest.raises(TransientCRMError):
        await client.deliver(
            crm_webhook_url="http://mock_upstreams:8001/mock-crm/leads",
            payload={"lead_id": "1"},
            delivery_id=uuid.uuid4(),
            correlation_id="corr-net",
        )


@pytest.mark.unit
async def test_crm_client_wall_clock_total_timeout_enforced() -> None:
    """Unit test: total_timeout_seconds wall-clock timeout raises TransientCRMError."""
    async def _slow_handler(request: httpx.Request) -> httpx.Response:
        await asyncio.sleep(0.5)
        return httpx.Response(200, json={"status": "synced"})

    client = CRMClient(
        allowed_hosts="mock_upstreams",
        connect_timeout_seconds=0.5,
        read_timeout_seconds=0.5,
        total_timeout_seconds=0.05,
        transport=httpx.MockTransport(_slow_handler),
    )
    with pytest.raises(TransientCRMError):
        await client.deliver(
            crm_webhook_url="http://mock_upstreams:8001/mock-crm/leads",
            payload={"lead_id": "1"},
            delivery_id=uuid.uuid4(),
            correlation_id="corr-slow",
        )


@pytest.mark.unit
@pytest.mark.parametrize(
    "bad_url",
    [
        "",
        "   ",
        "ftp://mock_upstreams:8001/leads",
        "file:///etc/passwd",
        "http://169.254.169.254/latest/meta-data",
        "http://evil.example.com/hook",
        "http://user:pass@mock_upstreams:8001/mock-crm/leads",
        "not-a-url",
    ],
)
def test_validate_crm_webhook_url_ssrf_allowlist(bad_url: str) -> None:
    """Unit test: reject non-http(s), credentials, and non-allowlisted CRM hosts."""
    with pytest.raises(PermanentCRMError):
        validate_crm_webhook_url(
            bad_url, allowed_hosts=frozenset({"mock_upstreams", "localhost"})
        )

    assert (
        validate_crm_webhook_url(
            "http://mock_upstreams:8001/mock-crm/leads",
            allowed_hosts=frozenset({"mock_upstreams"}),
        )
        == "http://mock_upstreams:8001/mock-crm/leads"
    )


@pytest.mark.unit
def test_crm_error_redaction_and_truncation() -> None:
    """Unit test: error redaction scrubs emails/tokens and caps length at 500 chars."""
    raw = "Failed for alice.secret@example.com with Bearer sk-secret-token-12345 " + ("x" * 700)
    redacted = redact_and_truncate(raw, max_len=500)
    assert redacted is not None
    assert len(redacted) == 500
    assert "alice.secret@example.com" not in redacted
    assert "sk-secret-token-12345" not in redacted
    assert "[REDACTED_EMAIL]" in redacted
