from typing import Any

import pytest
from pydantic import ValidationError

from app.schemas.qualification import QualificationResult


def _valid_payload(**overrides: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "score": 85,
        "tier": "HOT",
        "intent_category": "enterprise_purchase",
        "reasoning": "Qualified decision maker requesting pricing.",
    }
    base.update(overrides)
    return base


@pytest.mark.unit
@pytest.mark.parametrize(
    "overrides",
    [
        {},
        {"score": 0, "tier": "COLD"},
        {"score": 100, "tier": "HOT"},
        {"score": 55, "tier": "WARM"},
        {"intent_category": "a"},
        {"intent_category": "x" * 128},
        {"reasoning": "r" * 250},
        {"reasoning": ""},
    ],
)
def test_qualification_result_accepts_valid_shapes(overrides: dict[str, Any]) -> None:
    """Unit test: verify valid strict QualificationResult shapes pass validation."""
    result = QualificationResult.model_validate(_valid_payload(**overrides))
    assert 0 <= result.score <= 100
    assert result.tier in ("HOT", "WARM", "COLD")
    assert 1 <= len(result.intent_category) <= 128
    assert len(result.reasoning) <= 250


@pytest.mark.unit
@pytest.mark.parametrize(
    "payload",
    [
        _valid_payload(score=-1),
        _valid_payload(score=101),
        _valid_payload(score=85.0),
        _valid_payload(score=85.5),
        _valid_payload(score="85"),
        _valid_payload(score=True),
        _valid_payload(score=False),
        _valid_payload(score=None),
        _valid_payload(tier="LUKEWARM"),
        _valid_payload(tier="hot"),
        _valid_payload(tier="MEDIUM"),
        _valid_payload(tier=1),
        _valid_payload(tier=None),
        _valid_payload(intent_category=""),
        _valid_payload(intent_category="   \t\n  "),
        _valid_payload(intent_category="x" * 129),
        _valid_payload(intent_category=123),
        _valid_payload(intent_category=None),
        _valid_payload(reasoning="r" * 251),
        _valid_payload(reasoning="r" * 300),
        _valid_payload(reasoning=123),
        _valid_payload(reasoning=None),
        _valid_payload(extra_field="forbidden"),
        {k: v for k, v in _valid_payload().items() if k != "score"},
        {k: v for k, v in _valid_payload().items() if k != "tier"},
        {k: v for k, v in _valid_payload().items() if k != "intent_category"},
        {k: v for k, v in _valid_payload().items() if k != "reasoning"},
        ["not", "an", "object"],
        "not an object",
        None,
        42,
    ],
)
def test_qualification_result_rejects_bad_shapes(payload: Any) -> None:
    """Unit test: verify strict schema rejects coercion, bounds violations, blanks, and extras."""
    with pytest.raises(ValidationError):
        QualificationResult.model_validate(payload)
