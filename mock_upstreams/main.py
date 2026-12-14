"""Standalone mock LLM and CRM upstream endpoints for local development and tests."""

import asyncio
from dataclasses import dataclass, field
from datetime import datetime, timezone
import os
from typing import Any
from uuid import uuid4

from fastapi import FastAPI, Header, HTTPException, Query, Response
from fastapi.responses import JSONResponse
from pydantic import BaseModel

_TRUNCATED_JSON = '{"score": 82, "tier": "HOT", "intent_category": "enterprise'

_DEFAULT_QUALIFICATION: dict[str, Any] = {
    "score": 85,
    "tier": "HOT",
    "intent_category": "high_intent_demo",
    "reasoning": "Decision maker requesting immediate pricing and onboarding.",
}

_STATIC_JSON_TRIGGERS: tuple[tuple[str, int, dict[str, Any]], ...] = (
    ("TRIGGER_400", 400, {"error": "bad_request"}),
    ("TRIGGER_503_ALWAYS", 503, {"error": "service_unavailable"}),
    (
        "TRIGGER_SCHEMA_INVALID_SCORE",
        200,
        {
            "score": 101,
            "tier": "HOT",
            "intent_category": "enterprise_purchase",
            "reasoning": "Score exceeds maximum allowed bound.",
        },
    ),
    (
        "TRIGGER_SCHEMA_INVALID_TIER",
        200,
        {
            "score": 50,
            "tier": "LUKEWARM",
            "intent_category": "product_evaluation",
            "reasoning": "Invalid tier value outside HOT/WARM/COLD.",
        },
    ),
    (
        "TRIGGER_LONG_REASONING",
        200,
        {
            "score": 78,
            "tier": "WARM",
            "intent_category": "product_evaluation",
            "reasoning": "R" * 300,
        },
    ),
    (
        "TRIGGER_EXTRA_FIELD",
        200,
        {
            "score": 85,
            "tier": "HOT",
            "intent_category": "high_intent_demo",
            "reasoning": "Valid fields plus an unexpected extra key.",
            "unexpected_field": "should_be_rejected",
        },
    ),
)

_TIER_PRESETS: tuple[tuple[str, dict[str, Any]], ...] = (
    (
        "TRIGGER_HOT",
        {
            "score": 92,
            "tier": "HOT",
            "intent_category": "enterprise_purchase",
            "reasoning": "Decision maker requesting immediate enterprise onboarding.",
        },
    ),
    (
        "TRIGGER_WARM",
        {
            "score": 65,
            "tier": "WARM",
            "intent_category": "product_evaluation",
            "reasoning": "Evaluating capabilities for an upcoming rollout.",
        },
    ),
    (
        "TRIGGER_COLD",
        {
            "score": 18,
            "tier": "COLD",
            "intent_category": "general_inquiry",
            "reasoning": "General informational inquiry without buying timeline.",
        },
    ),
)


@dataclass
class _UpstreamState:
    llm_total_calls: int = 0
    llm_calls_by_lead: dict[str, int] = field(default_factory=dict)
    crm_attempts_by_delivery: dict[str, int] = field(default_factory=dict)
    crm_delivery_log: list[dict[str, Any]] = field(default_factory=list)
    crm_total_attempts: int = 0
    crm_duplicate_conflicts: int = 0

    def record_llm_call(self, lead_key: str) -> tuple[int, int]:
        self.llm_total_calls += 1
        lead_attempt = self.llm_calls_by_lead.get(lead_key, 0) + 1
        self.llm_calls_by_lead[lead_key] = lead_attempt
        return self.llm_total_calls, lead_attempt

    def reset_llm(self) -> None:
        self.llm_total_calls = 0
        self.llm_calls_by_lead.clear()

    def record_crm_attempt(
        self,
        delivery_id: str,
        correlation_id: str | None,
        payload: dict[str, Any],
    ) -> tuple[int, dict[str, Any]]:
        self.crm_total_attempts += 1
        attempt = self.crm_attempts_by_delivery.get(delivery_id, 0) + 1
        self.crm_attempts_by_delivery[delivery_id] = attempt

        if attempt <= 2:
            status_code = 503
            body: dict[str, Any] = {
                "error": "service_unavailable",
                "attempt": attempt,
                "delivery_id": delivery_id,
            }
            outcome = "service_unavailable"
        elif attempt == 3:
            status_code = 200
            body = {
                "status": "synced",
                "crm_record_id": f"crm_{uuid4().hex[:12]}",
            }
            outcome = "synced"
        else:
            self.crm_duplicate_conflicts += 1
            status_code = 409
            body = {"error": "duplicate_delivery_detected"}
            outcome = "duplicate_delivery_detected"

        self.crm_delivery_log.append(
            {
                "timestamp": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
                "delivery_id": delivery_id,
                "correlation_id": correlation_id,
                "lead_id": payload.get("lead_id"),
                "tenant_id": payload.get("tenant_id"),
                "attempt": attempt,
                "status_code": status_code,
                "outcome": outcome,
            }
        )
        return status_code, body

    def reset_crm(self) -> None:
        self.crm_attempts_by_delivery.clear()
        self.crm_delivery_log.clear()
        self.crm_total_attempts = 0
        self.crm_duplicate_conflicts = 0


_state = _UpstreamState()
app = FastAPI(title="LeadRelay Mock Upstreams", version="1.0.0")


def _parse_positive_int_env(name: str, default: int = 0) -> int:
    raw = os.getenv(name, str(default)).strip()
    try:
        parsed = int(raw)
    except ValueError:
        return default
    return parsed if parsed > 0 else 0


def _parse_positive_float_env(name: str, default: float) -> float:
    raw = os.getenv(name, str(default)).strip()
    try:
        parsed = float(raw)
    except ValueError:
        return default
    return parsed if parsed > 0 else 0.0


class QualificationInput(BaseModel):
    lead_id: str | int
    name: str
    company: str
    email: str
    message: str


@app.post("/mock-llm/qualify")
async def qualify_lead_mock(payload: QualificationInput) -> Response:
    total_calls, lead_calls = _state.record_llm_call(str(payload.lead_id))
    message = payload.message

    if "TRIGGER_429" in message:
        retry_after = os.getenv("MOCK_LLM_RETRY_AFTER_SECONDS", "1").strip() or "1"
        return JSONResponse(
            status_code=429,
            headers={"Retry-After": retry_after},
            content={"error": "rate_limit_exceeded"},
        )

    if "TRIGGER_503_ONCE" in message and lead_calls == 1:
        return JSONResponse(status_code=503, content={"error": "service_unavailable"})

    if (
        "TRIGGER_MALFORMED_JSON" in message
        or "TRIGGER_ALWAYS_MALFORMED" in message
        or ("TRIGGER_MALFORMED_ONCE" in message and lead_calls == 1)
    ):
        return Response(
            content=_TRUNCATED_JSON,
            media_type="application/json",
            status_code=200,
        )

    for marker, status_code, body in _STATIC_JSON_TRIGGERS:
        if marker in message:
            return JSONResponse(status_code=status_code, content=dict(body))

    if "TRIGGER_SLOW" in message:
        delay = _parse_positive_float_env("MOCK_LLM_SLOW_SECONDS", 11.0)
        if delay > 0:
            await asyncio.sleep(delay)

    for marker, body in _TIER_PRESETS:
        if marker in message:
            return JSONResponse(status_code=200, content=dict(body))

    has_once_trigger = (
        "TRIGGER_503_ONCE" in message or "TRIGGER_MALFORMED_ONCE" in message
    )
    fail_every_n = _parse_positive_int_env("MOCK_LLM_FAIL_EVERY_N", 0)
    if not has_once_trigger and fail_every_n > 0 and total_calls % fail_every_n == 0:
        return Response(
            content=_TRUNCATED_JSON,
            media_type="application/json",
            status_code=200,
        )

    return JSONResponse(status_code=200, content=dict(_DEFAULT_QUALIFICATION))


@app.get("/mock-llm/stats")
async def get_mock_llm_stats() -> dict[str, Any]:
    return {
        "total_calls": _state.llm_total_calls,
        "per_lead_counts": dict(_state.llm_calls_by_lead),
    }


@app.post("/mock-llm/reset")
async def reset_mock_llm() -> dict[str, Any]:
    _state.reset_llm()
    return {
        "status": "reset",
        "total_calls": 0,
        "per_lead_counts": {},
    }


@app.post("/mock-crm/leads")
async def ingest_mock_crm_lead(
    payload: dict[str, Any],
    x_delivery_id: str | None = Header(default=None, alias="X-Delivery-ID"),
    x_correlation_id: str | None = Header(default=None, alias="X-Correlation-ID"),
) -> JSONResponse:
    if not x_delivery_id:
        raise HTTPException(status_code=400, detail="X-Delivery-ID header is required")

    status_code, body = _state.record_crm_attempt(
        delivery_id=x_delivery_id,
        correlation_id=x_correlation_id,
        payload=payload,
    )
    return JSONResponse(status_code=status_code, content=body)


@app.get("/mock-crm/stats")
async def get_mock_crm_stats() -> dict[str, int]:
    return {
        "total_attempts": _state.crm_total_attempts,
        "duplicate_conflicts": _state.crm_duplicate_conflicts,
    }


@app.get("/mock-crm/deliveries")
async def list_mock_crm_deliveries(
    correlation_id: str | None = Query(default=None),
    delivery_id: str | None = Query(default=None),
) -> dict[str, Any]:
    matched = [
        entry
        for entry in _state.crm_delivery_log
        if (correlation_id is None or entry.get("correlation_id") == correlation_id)
        and (delivery_id is None or entry.get("delivery_id") == delivery_id)
    ]
    return {
        "total": len(matched),
        "deliveries": matched,
    }


@app.post("/mock-crm/reset")
async def reset_mock_crm() -> dict[str, Any]:
    _state.reset_crm()
    return {
        "status": "reset",
        "total_attempts": 0,
        "duplicate_conflicts": 0,
        "deliveries": 0,
    }

