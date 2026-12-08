import hashlib
import hmac
import re
import uuid

_DUMMY_WEBHOOK_SECRET = "leadrelay-dummy-webhook-secret"
_DUMMY_WEBHOOK_SIGNATURE = "0" * 64
_CORRELATION_ID_RE = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")
_EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
_API_KEY_RE = re.compile(r"(?:Bearer\s+|sk-)[A-Za-z0-9._-]{6,}", re.IGNORECASE)


def redact_and_truncate(value: str | None, *, max_len: int = 500) -> str | None:
    """Scrub emails and secrets from diagnostic text and truncate to max_len chars."""
    if value is None:
        return None
    scrubbed = _API_KEY_RE.sub("[REDACTED_KEY]", value)
    scrubbed = _EMAIL_RE.sub("[REDACTED_EMAIL]", scrubbed)
    return scrubbed[:max_len]


def compute_webhook_signature(secret: str, raw_body: bytes) -> str:
    """Compute lowercase HMAC-SHA256 hex digest over exact raw request bytes."""
    return hmac.new(secret.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()


def verify_webhook_signature(
    secret: str | None,
    raw_body: bytes,
    provided_signature: str | None,
) -> bool:
    """Verify HMAC-SHA256 signature in constant time using raw request bytes.

    Always runs compute + hmac.compare_digest (falling back to dummy values
    when secret or provided_signature is missing/blank) so unknown tenants and
    missing headers cannot leak timing differences.
    """
    has_secret = bool(secret and secret.strip())
    has_signature = bool(provided_signature and provided_signature.strip())

    effective_secret = secret if has_secret and secret is not None else _DUMMY_WEBHOOK_SECRET
    expected = compute_webhook_signature(effective_secret, raw_body)
    candidate = (
        provided_signature.strip()
        if has_signature and provided_signature is not None
        else _DUMMY_WEBHOOK_SIGNATURE
    )

    digests_match = hmac.compare_digest(
        expected.encode("utf-8"),
        candidate.encode("utf-8"),
    )
    return has_secret and has_signature and digests_match


def resolve_or_generate_correlation_id(header_value: str | None) -> str:
    """Accept a safe X-Correlation-ID header (1..128 chars) or generate a UUID4."""
    if header_value is not None:
        cleaned = header_value.strip()
        if _CORRELATION_ID_RE.fullmatch(cleaned):
            return cleaned
    return str(uuid.uuid4())
