import uuid
from collections.abc import AsyncIterator

import httpx
import pytest

from app.config import settings
from app.services.llm_client import (
    LLMClient,
    MalformedOutputError,
    PermanentLLMError,
    TransientLLMError,
)


def _mock_llm_base_url() -> str:
    # MOCK_LLM_URL is e.g. http://mock_upstreams:8001/mock-llm/qualify
    return settings.MOCK_LLM_URL.rsplit("/", 1)[0]


@pytest.fixture
async def clean_mock_llm() -> AsyncIterator[str]:
    base_url = _mock_llm_base_url()
    async with httpx.AsyncClient(timeout=5.0) as client:
        resp = await client.post(f"{base_url}/reset")
        assert resp.status_code == 200
    yield base_url
    async with httpx.AsyncClient(timeout=5.0) as client:
        await client.post(f"{base_url}/reset")


@pytest.mark.integration
async def test_live_mock_default_path_is_deterministic_and_tracks_stats(
    clean_mock_llm: str,
) -> None:
    """Integration test: default mock path is deterministic across >=10 calls and stats/reset work."""
    client = LLMClient(provider="mock")
    lead_id = f"det-{uuid.uuid4().hex[:8]}"

    results = []
    for _ in range(10):
        res = await client.qualify_lead(
            lead_id=lead_id,
            name="Jane Doe",
            company="Deterministic Corp",
            email="jane@det.example.com",
            message="Interested in pricing details.",
            correlation_id="corr-det-1",
        )
        results.append(res)

    assert len(results) == 10
    first = results[0]
    assert first.score == 85
    assert first.tier == "HOT"
    assert first.intent_category == "high_intent_demo"
    assert all(item == first for item in results)

    async with httpx.AsyncClient(timeout=5.0) as raw:
        stats_resp = await raw.get(f"{clean_mock_llm}/stats")
        assert stats_resp.status_code == 200
        stats = stats_resp.json()
        assert stats["total_calls"] == 10
        assert stats["per_lead_counts"][lead_id] == 10

        reset_resp = await raw.post(f"{clean_mock_llm}/reset")
        assert reset_resp.status_code == 200
        assert reset_resp.json()["total_calls"] == 0

        after_resp = await raw.get(f"{clean_mock_llm}/stats")
        assert after_resp.status_code == 200
        assert after_resp.json() == {"total_calls": 0, "per_lead_counts": {}}


@pytest.mark.integration
@pytest.mark.parametrize(
    ("trigger", "expected_tier"),
    [
        ("TRIGGER_HOT", "HOT"),
        ("TRIGGER_WARM", "WARM"),
        ("TRIGGER_COLD", "COLD"),
    ],
)
async def test_live_mock_tier_triggers(
    clean_mock_llm: str,
    trigger: str,
    expected_tier: str,
) -> None:
    """Integration test: TRIGGER_HOT, TRIGGER_WARM, and TRIGGER_COLD return valid results."""
    client = LLMClient(provider="mock")
    result = await client.qualify_lead(
        lead_id=f"tier-{uuid.uuid4().hex[:8]}",
        name="Lead User",
        company="TierCo",
        email="lead@tier.example.com",
        message=f"Please route {trigger}",
    )
    assert result.tier == expected_tier
    assert 0 <= result.score <= 100


@pytest.mark.integration
@pytest.mark.parametrize(
    "trigger",
    [
        "TRIGGER_MALFORMED_JSON",
        "TRIGGER_SCHEMA_INVALID_SCORE",
        "TRIGGER_SCHEMA_INVALID_TIER",
        "TRIGGER_LONG_REASONING",
        "TRIGGER_EXTRA_FIELD",
    ],
)
async def test_live_mock_malformed_and_schema_invalid_triggers(
    clean_mock_llm: str,
    trigger: str,
) -> None:
    """Integration test: malformed JSON and invalid-schema triggers raise MalformedOutputError."""
    client = LLMClient(provider="mock")
    lead_id = f"bad-{uuid.uuid4().hex[:8]}"
    for _ in range(2):
        with pytest.raises(MalformedOutputError):
            await client.qualify_lead(
                lead_id=lead_id,
                name="Bad Schema",
                company="BadCo",
                email="bad@co.example.com",
                message=f"Payload containing {trigger}",
            )


@pytest.mark.integration
async def test_live_mock_malformed_once_and_503_once_recover_per_lead_and_reset(
    clean_mock_llm: str,
) -> None:
    """Integration test: *_ONCE triggers fail on call 1 per lead_id, succeed on call 2, and reset cleanly."""
    client = LLMClient(provider="mock")

    malformed_lead = f"m-once-{uuid.uuid4().hex[:8]}"
    other_malformed_lead = f"m-once-other-{uuid.uuid4().hex[:8]}"
    with pytest.raises(MalformedOutputError):
        await client.qualify_lead(
            lead_id=malformed_lead,
            name="Once",
            company="Co",
            email="once@co.com",
            message="TRIGGER_MALFORMED_ONCE",
        )
    recovered_m = await client.qualify_lead(
        lead_id=malformed_lead,
        name="Once",
        company="Co",
        email="once@co.com",
        message="TRIGGER_MALFORMED_ONCE",
    )
    assert recovered_m.tier == "HOT"

    with pytest.raises(MalformedOutputError):
        await client.qualify_lead(
            lead_id=other_malformed_lead,
            name="Once2",
            company="Co",
            email="once2@co.com",
            message="TRIGGER_MALFORMED_ONCE",
        )

    flaky_lead = f"503-once-{uuid.uuid4().hex[:8]}"
    with pytest.raises(TransientLLMError) as exc_503:
        await client.qualify_lead(
            lead_id=flaky_lead,
            name="Flaky",
            company="Co",
            email="flaky@co.com",
            message="TRIGGER_503_ONCE",
        )
    assert exc_503.value.status_code == 503

    recovered_503 = await client.qualify_lead(
        lead_id=flaky_lead,
        name="Flaky",
        company="Co",
        email="flaky@co.com",
        message="TRIGGER_503_ONCE",
    )
    assert recovered_503.tier == "HOT"

    async with httpx.AsyncClient(timeout=5.0) as raw:
        await raw.post(f"{clean_mock_llm}/reset")

    with pytest.raises(TransientLLMError) as exc_503_after_reset:
        await client.qualify_lead(
            lead_id=flaky_lead,
            name="Flaky",
            company="Co",
            email="flaky@co.com",
            message="TRIGGER_503_ONCE",
        )
    assert exc_503_after_reset.value.status_code == 503


@pytest.mark.integration
async def test_live_mock_http_error_and_slow_triggers(clean_mock_llm: str) -> None:
    """Integration test: TRIGGER_429, TRIGGER_503_ALWAYS, TRIGGER_400, and TRIGGER_SLOW."""
    client = LLMClient(provider="mock")

    with pytest.raises(TransientLLMError) as exc_429:
        await client.qualify_lead(
            lead_id=f"t429-{uuid.uuid4().hex[:8]}",
            name="Rate",
            company="Limit",
            email="rate@limit.com",
            message="TRIGGER_429",
        )
    assert exc_429.value.status_code == 429
    assert exc_429.value.retry_after is not None and exc_429.value.retry_after > 0

    always_lead = f"t503-{uuid.uuid4().hex[:8]}"
    for _ in range(2):
        with pytest.raises(TransientLLMError) as exc_503_always:
            await client.qualify_lead(
                lead_id=always_lead,
                name="Down",
                company="Always",
                email="down@always.com",
                message="TRIGGER_503_ALWAYS",
            )
        assert exc_503_always.value.status_code == 503

    with pytest.raises(PermanentLLMError) as exc_400:
        await client.qualify_lead(
            lead_id=f"t400-{uuid.uuid4().hex[:8]}",
            name="Bad",
            company="Req",
            email="bad@req.com",
            message="TRIGGER_400",
        )
    assert exc_400.value.status_code == 400

    fast_timeout_client = LLMClient(
        provider="mock",
        connect_timeout_seconds=0.5,
        read_timeout_seconds=0.3,
        total_timeout_seconds=0.5,
    )
    with pytest.raises(TransientLLMError):
        await fast_timeout_client.qualify_lead(
            lead_id=f"tslow-{uuid.uuid4().hex[:8]}",
            name="Slow",
            company="Latency",
            email="slow@latency.com",
            message="TRIGGER_SLOW",
        )
