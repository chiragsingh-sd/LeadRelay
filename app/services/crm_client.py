import asyncio
import json
import logging
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any
from urllib.parse import urlparse
from uuid import UUID

import httpx

from app.config import settings
from app.core.security import redact_and_truncate
from app.services.retry import parse_retry_after

logger = logging.getLogger(__name__)

_ALLOWED_SCHEMES = frozenset({"http", "https"})
_TRANSIENT_STATUS_CODES = frozenset({408, 429, 500, 502, 503, 504})


@dataclass(frozen=True)
class CRMDeliveryResult:
    """Timing and status outcome of a successful (2xx or duplicate 409) CRM delivery."""

    http_status: int
    started_at: datetime
    finished_at: datetime
    latency_ms: int
    duplicate_acknowledged: bool = False


class CRMError(Exception):
    """Base CRM delivery error with safe diagnostic metadata and timing."""

    def __init__(
        self,
        message: str,
        *,
        http_status: int | None = None,
        started_at: datetime | None = None,
        finished_at: datetime | None = None,
        latency_ms: int = 0,
    ) -> None:
        safe_msg = redact_and_truncate(message, max_len=500) or "CRM error"
        super().__init__(safe_msg)
        self.http_status = http_status
        now = datetime.now(timezone.utc)
        self.started_at = started_at or now
        self.finished_at = finished_at or now
        self.latency_ms = max(0, int(latency_ms))


class TransientCRMError(CRMError):
    """Retryable CRM error (408, 429, 5xx, timeouts, network/connect failures)."""

    def __init__(
        self,
        message: str,
        *,
        http_status: int | None = None,
        retry_after: float | None = None,
        started_at: datetime | None = None,
        finished_at: datetime | None = None,
        latency_ms: int = 0,
    ) -> None:
        super().__init__(
            message,
            http_status=http_status,
            started_at=started_at,
            finished_at=finished_at,
            latency_ms=latency_ms,
        )
        self.retry_after = retry_after


class PermanentCRMError(CRMError):
    """Non-retryable CRM client, redirect, or URL policy error."""


def parse_allowed_hosts(raw_hosts: str | None = None) -> frozenset[str]:
    """Parse comma-separated CRM allowlist hostnames into lowercase host set."""
    source = settings.CRM_ALLOWED_HOSTS if raw_hosts is None else raw_hosts
    return frozenset(h.strip().lower() for h in source.split(",") if h.strip())


def validate_crm_webhook_url(
    url: str | None,
    *,
    allowed_hosts: frozenset[str] | None = None,
) -> str:
    """Validate CRM webhook URL against scheme, credentials, and host allowlist."""
    if not isinstance(url, str) or not url.strip():
        raise PermanentCRMError("CRM webhook URL is empty")

    cleaned = url.strip()
    parsed = urlparse(cleaned)
    scheme = (parsed.scheme or "").lower()
    if scheme not in _ALLOWED_SCHEMES:
        raise PermanentCRMError(f"CRM webhook URL scheme not allowed: {scheme or 'missing'}")

    if parsed.username or parsed.password:
        raise PermanentCRMError("CRM webhook URL must not contain embedded credentials")

    hostname = (parsed.hostname or "").lower()
    if not hostname:
        raise PermanentCRMError("CRM webhook URL missing hostname")

    allowlist = parse_allowed_hosts() if allowed_hosts is None else allowed_hosts
    if hostname not in allowlist:
        raise PermanentCRMError("CRM webhook host rejected by allowlist policy")

    return cleaned


def _is_duplicate_delivery_409(response: httpx.Response) -> bool:
    if response.status_code != 409:
        return False
    try:
        data = json.loads(response.text)
    except (json.JSONDecodeError, TypeError):
        return False
    return isinstance(data, dict) and data.get("error") == "duplicate_delivery_detected"


class CRMClient:
    """Bounded async HTTP client for outbound CRM outbox delivery."""

    def __init__(
        self,
        *,
        allowed_hosts: str | None = None,
        connect_timeout_seconds: float | None = None,
        read_timeout_seconds: float | None = None,
        total_timeout_seconds: float | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.allowed_hosts = parse_allowed_hosts(allowed_hosts)
        self.connect_timeout_seconds = (
            settings.CRM_CLIENT_CONNECT_TIMEOUT_SECONDS
            if connect_timeout_seconds is None
            else connect_timeout_seconds
        )
        self.read_timeout_seconds = (
            settings.CRM_CLIENT_READ_TIMEOUT_SECONDS
            if read_timeout_seconds is None
            else read_timeout_seconds
        )
        self.total_timeout_seconds = (
            settings.CRM_CLIENT_TOTAL_TIMEOUT_SECONDS
            if total_timeout_seconds is None
            else total_timeout_seconds
        )
        self._transport = transport

    def _build_timeout(self) -> httpx.Timeout:
        return httpx.Timeout(
            timeout=self.total_timeout_seconds,
            connect=self.connect_timeout_seconds,
            read=self.read_timeout_seconds,
        )

    async def deliver(
        self,
        *,
        crm_webhook_url: str,
        payload: dict[str, Any],
        delivery_id: UUID | str,
        correlation_id: str,
    ) -> CRMDeliveryResult:
        """Deliver an outbox payload to the tenant CRM webhook with idempotency headers."""
        validated_url = validate_crm_webhook_url(
            crm_webhook_url, allowed_hosts=self.allowed_hosts
        )
        delivery_id_str = str(delivery_id)
        headers = {
            "Content-Type": "application/json",
            "X-Delivery-ID": delivery_id_str,
            "Idempotency-Key": delivery_id_str,
            "X-Correlation-ID": correlation_id,
        }

        started_at = datetime.now(timezone.utc)
        mono_start = time.monotonic()

        async with httpx.AsyncClient(
            timeout=self._build_timeout(),
            follow_redirects=False,
            transport=self._transport,
        ) as client:
            try:
                response = await asyncio.wait_for(
                    client.post(validated_url, json=payload, headers=headers),
                    timeout=self.total_timeout_seconds,
                )
            except (httpx.TimeoutException, TimeoutError) as exc:
                finished_at = datetime.now(timezone.utc)
                latency_ms = int((time.monotonic() - mono_start) * 1000)
                raise TransientCRMError(
                    "CRM request timed out",
                    started_at=started_at,
                    finished_at=finished_at,
                    latency_ms=latency_ms,
                ) from exc
            except httpx.ConnectError as exc:
                finished_at = datetime.now(timezone.utc)
                latency_ms = int((time.monotonic() - mono_start) * 1000)
                raise TransientCRMError(
                    "CRM connection failed",
                    started_at=started_at,
                    finished_at=finished_at,
                    latency_ms=latency_ms,
                ) from exc
            except httpx.RequestError as exc:
                finished_at = datetime.now(timezone.utc)
                latency_ms = int((time.monotonic() - mono_start) * 1000)
                raise TransientCRMError(
                    "CRM transport request failed",
                    started_at=started_at,
                    finished_at=finished_at,
                    latency_ms=latency_ms,
                ) from exc

        finished_at = datetime.now(timezone.utc)
        latency_ms = max(0, int((time.monotonic() - mono_start) * 1000))
        status_code = response.status_code

        if 200 <= status_code < 300:
            return CRMDeliveryResult(
                http_status=status_code,
                started_at=started_at,
                finished_at=finished_at,
                latency_ms=latency_ms,
                duplicate_acknowledged=False,
            )

        if _is_duplicate_delivery_409(response):
            return CRMDeliveryResult(
                http_status=status_code,
                started_at=started_at,
                finished_at=finished_at,
                latency_ms=latency_ms,
                duplicate_acknowledged=True,
            )

        if status_code in _TRANSIENT_STATUS_CODES or status_code >= 500:
            retry_after = parse_retry_after(response.headers.get("Retry-After"))
            raise TransientCRMError(
                f"CRM returned transient HTTP status={status_code}",
                http_status=status_code,
                retry_after=retry_after,
                started_at=started_at,
                finished_at=finished_at,
                latency_ms=latency_ms,
            )

        raise PermanentCRMError(
            f"CRM rejected request with permanent HTTP status={status_code}",
            http_status=status_code,
            started_at=started_at,
            finished_at=finished_at,
            latency_ms=latency_ms,
        )
