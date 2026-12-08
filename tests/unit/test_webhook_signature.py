import hmac
import json
import uuid

import pytest

from app.core import security
from app.core.security import (
    compute_webhook_signature,
    resolve_or_generate_correlation_id,
    verify_webhook_signature,
)


@pytest.mark.unit
def test_valid_hmac_signature_exact_raw_bytes() -> None:
    secret = "local_test_whsec_alpha"
    raw_body = b'{"name":"Alice","email":"alice@example.com","external_lead_id":"lead-1"}'

    sig = compute_webhook_signature(secret, raw_body)

    assert len(sig) == 64
    assert sig == sig.lower()
    assert not sig.startswith("sha256=")
    assert verify_webhook_signature(secret, raw_body, sig) is True


@pytest.mark.unit
def test_wrong_missing_and_prefixed_signatures_rejected() -> None:
    secret = "local_test_whsec_alpha"
    raw_body = b'{"name":"Alice","email":"alice@example.com","external_lead_id":"lead-1"}'
    valid_sig = compute_webhook_signature(secret, raw_body)

    assert verify_webhook_signature(secret, raw_body, "0" * 64) is False
    assert verify_webhook_signature(secret, raw_body, valid_sig.upper()) is False
    assert verify_webhook_signature(secret, raw_body, f"sha256={valid_sig}") is False
    assert verify_webhook_signature(secret, raw_body, None) is False
    assert verify_webhook_signature(secret, raw_body, "") is False
    assert verify_webhook_signature(secret, raw_body, "   ") is False


@pytest.mark.unit
def test_tampered_body_and_reserialized_json_fail_verification() -> None:
    secret = "local_test_whsec_alpha"
    # Deliberately unsorted keys and extra spacing
    raw_body = b'{ "z_extra": 1, "name": "Alice", "email": "alice@example.com", "external_lead_id": "lead-1" }'
    sig = compute_webhook_signature(secret, raw_body)

    tampered_body = raw_body.replace(b"lead-1", b"lead-2")
    assert verify_webhook_signature(secret, tampered_body, sig) is False

    # Parsing and re-serializing changes key order and whitespace, invalidating the signature
    reserialized = json.dumps(
        json.loads(raw_body), separators=(",", ":"), sort_keys=True
    ).encode("utf-8")
    assert reserialized != raw_body
    assert verify_webhook_signature(secret, reserialized, sig) is False


@pytest.mark.unit
def test_missing_or_unknown_secret_still_runs_constant_time_compare(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[bytes | str, bytes | str]] = []
    real_compare_digest = hmac.compare_digest

    def _spy_compare_digest(a: bytes | str, b: bytes | str) -> bool:
        calls.append((a, b))
        return real_compare_digest(a, b)

    monkeypatch.setattr(security.hmac, "compare_digest", _spy_compare_digest)

    raw_body = b'{"external_lead_id":"lead-1"}'
    dummy_sig = compute_webhook_signature("leadrelay-dummy-webhook-secret", raw_body)

    assert verify_webhook_signature(None, raw_body, dummy_sig) is False
    assert verify_webhook_signature("", raw_body, "abc") is False
    assert verify_webhook_signature("   ", raw_body, None) is False
    assert verify_webhook_signature("real-secret", raw_body, None) is False
    assert len(calls) == 4


@pytest.mark.unit
def test_non_ascii_signature_returns_false_without_type_error() -> None:
    secret = "local_test_whsec_alpha"
    raw_body = b'{"external_lead_id":"lead-1"}'

    assert verify_webhook_signature(secret, raw_body, "deadbeef\xe9") is False
    assert verify_webhook_signature(secret, raw_body, "\xe9" * 64) is False
    assert verify_webhook_signature(secret, raw_body, "deadbeef\u2603") is False


@pytest.mark.unit
def test_correlation_id_acceptance_and_fallback_generation() -> None:
    assert resolve_or_generate_correlation_id("req-123_abc:v1.0") == "req-123_abc:v1.0"
    assert resolve_or_generate_correlation_id("  trace.42:ok  ") == "trace.42:ok"

    max_len_id = "a" * 128
    assert resolve_or_generate_correlation_id(max_len_id) == max_len_id

    for bad_header in (
        None,
        "",
        "   ",
        "a" * 129,
        "has space",
        "bad/slash",
        "bad\nnewline",
        "bad;semi",
        "bad$char",
    ):
        generated = resolve_or_generate_correlation_id(bad_header)
        parsed = uuid.UUID(generated)
        assert parsed.version == 4
