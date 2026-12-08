import asyncio
import base64
import binascii
import json
import logging
from collections.abc import Mapping
from datetime import datetime
from typing import Any
from uuid import UUID

from fastapi import HTTPException, status
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.celery_app import celery_app
from app.config import settings
from app.core.logging import LogEvents, bind_lead_id, bind_tenant_id, log_event
from app.db.session import tenant_session
from app.schemas.leads import (
    LeadDetailOut,
    LeadListItemOut,
    LeadListResponse,
    LeadStatus,
    LeadTier,
    OutboxSummaryOut,
    QualificationSummaryOut,
    ReplayOut,
)

logger = logging.getLogger(__name__)

_LEAD_NOT_FOUND_DETAIL = "Lead not found"
_NOT_REPLAYABLE_DETAIL = "Lead has no failed delivery eligible for replay"


def encode_lead_cursor(created_at: datetime, lead_id: UUID) -> str:
    """Encode a keyset pagination cursor from (created_at, id)."""
    payload = {"created_at": created_at.isoformat(), "id": str(lead_id)}
    raw = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    return base64.urlsafe_b64encode(raw).decode("ascii")


def decode_lead_cursor(cursor: str) -> tuple[datetime, UUID]:
    """Decode and validate an opaque base64 JSON keyset cursor, or raise HTTP 422."""
    if not cursor or not cursor.strip():
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="Invalid pagination cursor",
        )
    try:
        padded = cursor + "=" * (-len(cursor) % 4)
        decoded_bytes = base64.urlsafe_b64decode(padded.encode("ascii"))
        obj = json.loads(decoded_bytes.decode("utf-8"))
        if not isinstance(obj, dict):
            raise ValueError("Cursor payload must be a JSON object")
        raw_ts = obj["created_at"]
        raw_id = obj["id"]
        if not isinstance(raw_ts, str) or not isinstance(raw_id, str):
            raise ValueError("Cursor fields must be strings")
        parsed_ts = datetime.fromisoformat(raw_ts)
        if parsed_ts.tzinfo is None:
            raise ValueError("Cursor timestamp must be timezone-aware")
        parsed_id = UUID(raw_id)
        return parsed_ts, parsed_id
    except (
        binascii.Error,
        UnicodeError,
        json.JSONDecodeError,
        KeyError,
        TypeError,
        ValueError,
    ) as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="Invalid pagination cursor",
        ) from exc


def _parse_json_dict(value: Any) -> dict[str, Any]:
    if value is None:
        return {}
    if isinstance(value, str):
        parsed = json.loads(value)
        return dict(parsed) if isinstance(parsed, dict) else {}
    return dict(value)


def _build_qualification_summary(
    row: Mapping[str, Any],
) -> QualificationSummaryOut | None:
    if row["q_score"] is None:
        return None
    return QualificationSummaryOut(
        score=int(row["q_score"]),
        tier=row["q_tier"],
        intent_category=str(row["q_intent_category"]),
        reasoning=str(row["q_reasoning"]),
        attempts_used=int(row["q_attempts_used"]),
        model_name=str(row["q_model_name"]),
        created_at=row["q_created_at"],
    )


async def list_tenant_leads(
    session: AsyncSession,
    *,
    status_filter: LeadStatus | None,
    tier_filter: LeadTier | None,
    limit: int,
    cursor: str | None,
) -> LeadListResponse:
    """List tenant leads with optional status/tier filters and deterministic keyset paging."""
    where_clauses = ["1 = 1"]
    params: dict[str, Any] = {"fetch_limit": limit + 1}

    if status_filter is not None:
        where_clauses.append("l.status = :status_filter")
        params["status_filter"] = status_filter

    if tier_filter is not None:
        where_clauses.append("q.tier = :tier_filter")
        params["tier_filter"] = tier_filter

    if cursor is not None:
        cursor_created_at, cursor_id = decode_lead_cursor(cursor)
        where_clauses.append(
            "(l.created_at, l.id) < (:cursor_created_at, :cursor_id)"
        )
        params["cursor_created_at"] = cursor_created_at
        params["cursor_id"] = cursor_id

    query = text(
        f"""
        SELECT
            l.id,
            l.external_lead_id,
            l.idempotency_key,
            l.name,
            l.company,
            l.email,
            l.status,
            l.correlation_id,
            l.created_at,
            l.updated_at,
            q.score AS q_score,
            q.tier AS q_tier,
            q.intent_category AS q_intent_category,
            q.reasoning AS q_reasoning,
            q.attempts_used AS q_attempts_used,
            q.model_name AS q_model_name,
            q.created_at AS q_created_at
        FROM leads AS l
        LEFT OUTER JOIN qualification_results AS q
          ON q.lead_id = l.id AND q.tenant_id = l.tenant_id
        WHERE {" AND ".join(where_clauses)}
        ORDER BY l.created_at DESC, l.id DESC
        LIMIT :fetch_limit
        """
    )

    rows = (await session.execute(query, params)).mappings().all()
    has_more = len(rows) > limit
    page_rows = rows[:limit]

    items = [
        LeadListItemOut(
            id=UUID(str(row["id"])),
            external_lead_id=str(row["external_lead_id"]),
            idempotency_key=(
                str(row["idempotency_key"])
                if row["idempotency_key"] is not None
                else None
            ),
            name=str(row["name"]),
            company=str(row["company"]),
            email=str(row["email"]),
            status=row["status"],
            correlation_id=str(row["correlation_id"]),
            qualification=_build_qualification_summary(row),
            created_at=row["created_at"],
            updated_at=row["updated_at"],
        )
        for row in page_rows
    ]

    next_cursor: str | None = None
    if has_more and items:
        last_item = items[-1]
        next_cursor = encode_lead_cursor(last_item.created_at, last_item.id)

    return LeadListResponse(items=items, next_cursor=next_cursor)


async def get_tenant_lead_detail(
    session: AsyncSession,
    *,
    lead_id: UUID,
) -> LeadDetailOut:
    """Fetch a single tenant lead with qualification and latest outbox status under RLS."""
    lead_row = (
        await session.execute(
            text(
                """
                SELECT
                    l.id,
                    l.external_lead_id,
                    l.idempotency_key,
                    l.name,
                    l.company,
                    l.email,
                    l.message,
                    l.source_metadata,
                    l.status,
                    l.correlation_id,
                    l.created_at,
                    l.updated_at,
                    q.score AS q_score,
                    q.tier AS q_tier,
                    q.intent_category AS q_intent_category,
                    q.reasoning AS q_reasoning,
                    q.attempts_used AS q_attempts_used,
                    q.model_name AS q_model_name,
                    q.created_at AS q_created_at
                FROM leads AS l
                LEFT OUTER JOIN qualification_results AS q
                  ON q.lead_id = l.id AND q.tenant_id = l.tenant_id
                WHERE l.id = :lead_id
                LIMIT 1
                """
            ),
            {"lead_id": lead_id},
        )
    ).mappings().one_or_none()

    if lead_row is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=_LEAD_NOT_FOUND_DETAIL,
        )

    outbox_row = (
        await session.execute(
            text(
                """
                SELECT
                    id,
                    delivery_id,
                    status,
                    attempt_count,
                    replay_count,
                    last_http_status,
                    last_error,
                    next_attempt_at,
                    updated_at
                FROM outbox_events
                WHERE lead_id = :lead_id
                ORDER BY created_at DESC
                LIMIT 1
                """
            ),
            {"lead_id": lead_id},
        )
    ).mappings().one_or_none()

    outbox_summary = (
        OutboxSummaryOut(
            id=UUID(str(outbox_row["id"])),
            delivery_id=UUID(str(outbox_row["delivery_id"])),
            status=str(outbox_row["status"]),
            attempt_count=int(outbox_row["attempt_count"]),
            replay_count=int(outbox_row["replay_count"]),
            last_http_status=(
                int(outbox_row["last_http_status"])
                if outbox_row["last_http_status"] is not None
                else None
            ),
            last_error=(
                str(outbox_row["last_error"])
                if outbox_row["last_error"] is not None
                else None
            ),
            next_attempt_at=outbox_row["next_attempt_at"],
            updated_at=outbox_row["updated_at"],
        )
        if outbox_row is not None
        else None
    )

    return LeadDetailOut(
        id=UUID(str(lead_row["id"])),
        external_lead_id=str(lead_row["external_lead_id"]),
        idempotency_key=(
            str(lead_row["idempotency_key"])
            if lead_row["idempotency_key"] is not None
            else None
        ),
        name=str(lead_row["name"]),
        company=str(lead_row["company"]),
        email=str(lead_row["email"]),
        message=str(lead_row["message"]),
        source_metadata=_parse_json_dict(lead_row["source_metadata"]),
        status=lead_row["status"],
        correlation_id=str(lead_row["correlation_id"]),
        qualification=_build_qualification_summary(lead_row),
        outbox=outbox_summary,
        created_at=lead_row["created_at"],
        updated_at=lead_row["updated_at"],
    )


def _publish_dispatch_task(
    tenant_id: UUID,
    outbox_event_id: UUID,
    lead_id: UUID,
    correlation_id: str,
) -> None:
    celery_app.send_task(
        "app.tasks.dispatch.dispatch_outbox_event",
        kwargs={
            "tenant_id": str(tenant_id),
            "outbox_event_id": str(outbox_event_id),
            "lead_id": str(lead_id),
            "correlation_id": correlation_id,
        },
        queue="dispatch",
        serializer="json",
        headers={"x_correlation_id": correlation_id},
        ignore_result=bool(celery_app.conf.task_ignore_result),
    )


async def enqueue_dispatch_task(
    *,
    tenant_id: UUID,
    outbox_event_id: UUID,
    lead_id: UUID,
    correlation_id: str,
) -> None:
    """Publish CRM dispatch task after DB commit without blocking the HTTP loop."""
    try:
        await asyncio.wait_for(
            asyncio.to_thread(
                _publish_dispatch_task,
                tenant_id,
                outbox_event_id,
                lead_id,
                correlation_id,
            ),
            timeout=settings.WEBHOOK_ENQUEUE_TIMEOUT_SECONDS,
        )
    except Exception as exc:
        log_event(
            logger,
            logging.WARNING,
            LogEvents.ENQUEUE_FAILED,
            stage="replay_dispatch",
            outbox_event_id=str(outbox_event_id),
            error_class=type(exc).__name__,
            error_message=str(exc) or type(exc).__name__,
        )


async def replay_tenant_lead(
    tenant_id: UUID,
    *,
    lead_id: UUID,
) -> ReplayOut:
    """Guarded-reset a failed outbox delivery to PENDING, commit, then enqueue dispatch."""
    bind_tenant_id(tenant_id)
    bind_lead_id(lead_id)
    correlation_id: str
    outbox_event_id: UUID
    delivery_id: UUID
    updated_status: str
    replay_count: int

    async with tenant_session(tenant_id) as session:
        lead_row = (
            await session.execute(
                text(
                    "SELECT id, status, correlation_id FROM leads WHERE id = :lead_id"
                ),
                {"lead_id": lead_id},
            )
        ).mappings().one_or_none()

        if lead_row is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=_LEAD_NOT_FOUND_DETAIL,
            )

        outbox_row = (
            await session.execute(
                text(
                    """
                    SELECT id, status, delivery_id
                    FROM outbox_events
                    WHERE lead_id = :lead_id
                    ORDER BY created_at DESC
                    LIMIT 1
                    """
                ),
                {"lead_id": lead_id},
            )
        ).mappings().one_or_none()

        if outbox_row is None or str(outbox_row["status"]) != "FAILED":
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=_NOT_REPLAYABLE_DETAIL,
            )

        updated = (
            await session.execute(
                text(
                    """
                    UPDATE outbox_events
                    SET status = 'PENDING',
                        attempt_floor = attempt_count,
                        replay_count = replay_count + 1,
                        next_attempt_at = pg_catalog.now(),
                        claimed_by = NULL,
                        lease_expires_at = NULL
                    WHERE id = :outbox_id
                      AND status = 'FAILED'
                    RETURNING id, delivery_id, status, replay_count
                    """
                ),
                {"outbox_id": outbox_row["id"]},
            )
        ).mappings().one_or_none()

        if updated is None:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=_NOT_REPLAYABLE_DETAIL,
            )

        await session.execute(
            text(
                """
                UPDATE leads
                SET status = 'DISPATCH_PENDING'
                WHERE id = :lead_id
                  AND status = 'DISPATCH_FAILED'
                """
            ),
            {"lead_id": lead_id},
        )

        correlation_id = str(lead_row["correlation_id"])
        outbox_event_id = UUID(str(updated["id"]))
        delivery_id = UUID(str(updated["delivery_id"]))
        updated_status = str(updated["status"])
        replay_count = int(updated["replay_count"])

    # Enqueue ONLY after tenant_session has committed.
    log_event(
        logger,
        logging.INFO,
        LogEvents.REPLAY_REQUESTED,
        outbox_event_id=str(outbox_event_id),
        delivery_id=str(delivery_id),
        replay_count=replay_count,
    )
    await enqueue_dispatch_task(
        tenant_id=tenant_id,
        outbox_event_id=outbox_event_id,
        lead_id=lead_id,
        correlation_id=correlation_id,
    )

    return ReplayOut(
        lead_id=lead_id,
        outbox_event_id=outbox_event_id,
        delivery_id=delivery_id,
        status=updated_status,
        replay_count=replay_count,
    )
