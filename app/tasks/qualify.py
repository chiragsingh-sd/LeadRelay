import asyncio
import json
import logging
import re
from dataclasses import dataclass
from typing import Any
from uuid import UUID, uuid4, uuid5

from celery.exceptions import MaxRetriesExceededError, Retry, SoftTimeLimitExceeded
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.pool import NullPool

from app.celery_app import celery_app
from app.config import settings
from app.core.logging import LogEvents, log_event, set_log_context
from app.core.security import (
    _CORRELATION_ID_RE,
    redact_and_truncate,
    resolve_or_generate_correlation_id,
)
from app.db.session import (
    create_runtime_engine,
    create_session_factory,
    tenant_session,
)
from app.schemas.qualification import QualificationResult
from app.services.lead_service import _publish_dispatch_task
from app.services.llm_client import (
    LLMClient,
    MalformedOutputError,
    PermanentLLMError,
    TransientLLMError,
)
from app.services.retry import compute_backoff_seconds
from app.tasks.base import TenantTask, get_task_correlation_id

logger = logging.getLogger(__name__)

_LEADRELAY_DELIVERY_NAMESPACE = UUID("7f3f9f60-2b3b-4c6e-9d8a-1b4c5d6e7f80")

_CLAIM_INITIAL_SQL = text(
    """
    UPDATE leads
    SET qualify_lease_expires_at = pg_catalog.now() + make_interval(secs => :lease_seconds),
        qualify_attempts = qualify_attempts + 1
    WHERE id = :lead_id
      AND status = 'INGESTED'
      AND (qualify_lease_expires_at IS NULL OR qualify_lease_expires_at < pg_catalog.now())
      AND qualify_attempts < :max_qualify_attempts
    RETURNING
        id,
        external_lead_id,
        name,
        company,
        email,
        message,
        source_metadata,
        correlation_id,
        qualify_attempts
    """
)

_CLAIM_RETRY_SQL = text(
    """
    UPDATE leads
    SET qualify_lease_expires_at = pg_catalog.now() + make_interval(secs => :lease_seconds),
        qualify_attempts = qualify_attempts + 1
    WHERE id = :lead_id
      AND status = 'INGESTED'
      AND qualify_attempts < :max_qualify_attempts
    RETURNING
        id,
        external_lead_id,
        name,
        company,
        email,
        message,
        source_metadata,
        correlation_id,
        qualify_attempts
    """
)

_INSPECT_LEAD_SQL = text(
    """
    SELECT status, qualify_attempts, qualify_lease_expires_at, correlation_id
    FROM leads
    WHERE id = :lead_id
    LIMIT 1
    """
)

_LOCK_SCORED_LEAD_SQL = text(
    """
    SELECT
        id,
        external_lead_id,
        name,
        company,
        email,
        message,
        source_metadata,
        correlation_id
    FROM leads
    WHERE id = :lead_id
      AND status = 'SCORED'
    LIMIT 1
    FOR NO KEY UPDATE
    """
)

_RESET_ORPHANED_SCORED_TO_INGESTED_SQL = text(
    """
    UPDATE leads
    SET status = 'INGESTED',
        qualify_lease_expires_at = NULL
    WHERE id = :lead_id
      AND status = 'SCORED'
    RETURNING id
    """
)

_FIND_QUAL_RESULT_SQL = text(
    """
    SELECT score, tier, intent_category, reasoning, attempts_used, model_name
    FROM qualification_results
    WHERE lead_id = :lead_id
    LIMIT 1
    """
)

_EXTEND_RETRY_LEASE_SQL = text(
    """
    UPDATE leads
    SET qualify_lease_expires_at = pg_catalog.now() + make_interval(secs => :extend_seconds)
    WHERE id = :lead_id
      AND status = 'INGESTED'
    """
)

_MARK_SCORED_SQL = text(
    """
    UPDATE leads
    SET status = 'SCORED'
    WHERE id = :lead_id
      AND status = 'INGESTED'
    RETURNING id
    """
)

_MARK_DISPATCH_PENDING_SQL = text(
    """
    UPDATE leads
    SET status = 'DISPATCH_PENDING',
        qualify_lease_expires_at = NULL
    WHERE id = :lead_id
      AND status = 'SCORED'
    RETURNING id
    """
)

_INSERT_QUAL_RESULT_SQL = text(
    """
    INSERT INTO qualification_results (
        id,
        tenant_id,
        lead_id,
        score,
        tier,
        intent_category,
        reasoning,
        attempts_used,
        model_name
    )
    VALUES (
        :id,
        :tenant_id,
        :lead_id,
        :score,
        :tier,
        :intent_category,
        :reasoning,
        :attempts_used,
        :model_name
    )
    ON CONFLICT (lead_id) DO NOTHING
    """
)

_INSERT_OUTBOX_SQL = text(
    """
    INSERT INTO outbox_events (
        id,
        tenant_id,
        lead_id,
        event_type,
        payload,
        delivery_id,
        status,
        next_attempt_at
    )
    VALUES (
        :id,
        :tenant_id,
        :lead_id,
        :event_type,
        CAST(:payload AS jsonb),
        :delivery_id,
        'PENDING',
        pg_catalog.now()
    )
    ON CONFLICT DO NOTHING
    RETURNING id
    """
)

_FIND_OUTBOX_SQL = text(
    """
    SELECT id
    FROM outbox_events
    WHERE lead_id = :lead_id
      AND event_type = :event_type
    LIMIT 1
    """
)

_MARK_FAILED_PERMANENT_SQL = text(
    """
    UPDATE leads
    SET status = 'FAILED_PERMANENT',
        qualify_lease_expires_at = NULL
    WHERE id = :lead_id
      AND status = 'INGESTED'
    RETURNING id
    """
)

_INSERT_DEAD_LETTER_SQL = text(
    """
    INSERT INTO qualification_dead_letters (
        id,
        tenant_id,
        lead_id,
        error_class,
        attempts,
        last_response_excerpt,
        task_id,
        correlation_id
    )
    VALUES (
        :id,
        :tenant_id,
        :lead_id,
        :error_class,
        :attempts,
        :last_response_excerpt,
        :task_id,
        :correlation_id
    )
    """
)


@dataclass(frozen=True)
class _ClaimedLead:
    lead_id: UUID
    external_lead_id: str
    name: str
    company: str
    email: str
    message: str
    source_metadata: dict[str, Any]
    correlation_id: str
    qualify_attempts: int


def compute_delivery_id(
    tenant_id: UUID,
    lead_id: UUID,
    event_type: str = "LEAD_QUALIFIED",
    payload_version: int = 1,
) -> UUID:
    """Derive a deterministic UUIDv5 delivery_id from tenant, lead, event type, and version."""
    name = f"{tenant_id}:{lead_id}:{event_type}:{payload_version}"
    return uuid5(_LEADRELAY_DELIVERY_NAMESPACE, name)


def _parse_json_dict(value: Any) -> dict[str, Any]:
    if value is None:
        return {}
    if isinstance(value, str):
        try:
            loaded = json.loads(value)
            return dict(loaded) if isinstance(loaded, dict) else {}
        except json.JSONDecodeError:
            return {}
    if isinstance(value, dict):
        return dict(value)
    return {}


async def _mark_lead_failed_permanent(
    session: AsyncSession,
    *,
    tenant_uuid: UUID,
    lead_uuid: UUID,
    error_class: str,
    attempts: int,
    excerpt: str | None,
    task_id: str | None,
    correlation_id: str,
) -> bool:
    """Atomically transition INGESTED -> FAILED_PERMANENT and write a dead-letter row."""
    updated = (
        await session.execute(
            _MARK_FAILED_PERMANENT_SQL,
            {"lead_id": lead_uuid},
        )
    ).one_or_none()
    if updated is None:
        return False

    await session.execute(
        _INSERT_DEAD_LETTER_SQL,
        {
            "id": uuid4(),
            "tenant_id": tenant_uuid,
            "lead_id": lead_uuid,
            "error_class": error_class[:128],
            "attempts": max(1, int(attempts)),
            "last_response_excerpt": redact_and_truncate(excerpt, max_len=500),
            "task_id": task_id[:128] if task_id else None,
            "correlation_id": correlation_id[:128],
        },
    )
    return True


async def _claim_lead_for_qualification(
    session: AsyncSession,
    *,
    tenant_uuid: UUID,
    lead_uuid: UUID,
    is_retry: bool,
    task_id: str | None,
    fallback_correlation_id: str,
) -> tuple[_ClaimedLead | None, bool]:
    """Claim an INGESTED lead for qualification; handle exhausted qualify_attempts."""
    claim_sql = _CLAIM_RETRY_SQL if is_retry else _CLAIM_INITIAL_SQL
    row = (
        await session.execute(
            claim_sql,
            {
                "lead_id": lead_uuid,
                "lease_seconds": float(settings.QUALIFY_LEASE_SECONDS),
                "max_qualify_attempts": int(settings.MAX_QUALIFY_ATTEMPTS),
            },
        )
    ).mappings().one_or_none()

    if row is not None:
        lead_corr = resolve_or_generate_correlation_id(
            str(row["correlation_id"]) if row["correlation_id"] is not None else fallback_correlation_id
        )
        return (
            _ClaimedLead(
                lead_id=UUID(str(row["id"])),
                external_lead_id=str(row["external_lead_id"]),
                name=str(row["name"]),
                company=str(row["company"]),
                email=str(row["email"]),
                message=str(row["message"]),
                source_metadata=_parse_json_dict(row["source_metadata"]),
                correlation_id=lead_corr,
                qualify_attempts=int(row["qualify_attempts"]),
            ),
            False,
        )

    inspected = (
        await session.execute(_INSPECT_LEAD_SQL, {"lead_id": lead_uuid})
    ).mappings().one_or_none()
    if inspected is None or str(inspected["status"]) != "INGESTED":
        return None, False

    attempts = int(inspected["qualify_attempts"])
    if attempts >= int(settings.MAX_QUALIFY_ATTEMPTS):
        lead_corr = resolve_or_generate_correlation_id(
            str(inspected["correlation_id"])
            if inspected["correlation_id"] is not None
            else fallback_correlation_id
        )
        marked = await _mark_lead_failed_permanent(
            session,
            tenant_uuid=tenant_uuid,
            lead_uuid=lead_uuid,
            error_class="QualifyAttemptsExhausted",
            attempts=attempts,
            excerpt="Lead exceeded MAX_QUALIFY_ATTEMPTS",
            task_id=task_id,
            correlation_id=lead_corr,
        )
        if marked:
            log_event(
                logger,
                logging.ERROR,
                LogEvents.QUALIFICATION_FAILED_PERMANENT,
                correlation_id=lead_corr,
                task_id=task_id,
                error_class="QualifyAttemptsExhausted",
                error_message="Lead exceeded MAX_QUALIFY_ATTEMPTS",
                attempts=attempts,
            )
        return None, marked

    return None, False


async def _call_llm_with_correction(
    llm_client: LLMClient,
    claimed: _ClaimedLead,
) -> tuple[QualificationResult, int]:
    """Invoke LLMClient outside DB transactions with bounded self-correction."""
    max_corrections = max(1, int(settings.LLM_MAX_CORRECTION_ATTEMPTS))
    correction_feedback: str | None = None

    for attempt_idx in range(1, max_corrections + 1):
        try:
            result = await llm_client.qualify_lead(
                lead_id=claimed.lead_id,
                name=claimed.name,
                company=claimed.company,
                email=claimed.email,
                message=claimed.message,
                correlation_id=claimed.correlation_id,
                correction_feedback=correction_feedback,
            )
            return result, attempt_idx
        except MalformedOutputError as exc:
            correction_feedback = exc.validation_summary or str(exc)
            if attempt_idx < max_corrections:
                log_event(
                    logger,
                    logging.WARNING,
                    LogEvents.SCHEMA_CORRECTION_ATTEMPTED,
                    attempt_idx=attempt_idx,
                    max_attempts=max_corrections,
                    error_class="MalformedOutputError",
                    error_message=redact_and_truncate(correction_feedback, max_len=200),
                )
            if attempt_idx >= max_corrections:
                raise

    raise MalformedOutputError("Schema correction loop exited without result")


async def _insert_outbox_and_mark_dispatch_pending(
    session: AsyncSession,
    *,
    tenant_uuid: UUID,
    lead_id: UUID,
    external_lead_id: str,
    name: str,
    company: str,
    email: str,
    message: str,
    source_metadata: dict[str, Any],
    correlation_id: str,
    score: int,
    tier: str,
    intent_category: str,
    reasoning: str,
    attempts_used: int,
    model_name: str,
) -> tuple[UUID | None, bool]:
    """Create deterministic LEAD_QUALIFIED outbox row (if absent) and move SCORED -> DISPATCH_PENDING."""
    event_type = "LEAD_QUALIFIED"
    payload_version = 1
    safe_model = model_name[:128]
    delivery_id = compute_delivery_id(
        tenant_uuid,
        lead_id,
        event_type=event_type,
        payload_version=payload_version,
    )
    outbox_payload = {
        "payload_version": payload_version,
        "event_type": event_type,
        "tenant_id": str(tenant_uuid),
        "lead_id": str(lead_id),
        "external_lead_id": external_lead_id,
        "name": name,
        "company": company,
        "email": email,
        "message": message,
        "source_metadata": source_metadata,
        "correlation_id": correlation_id,
        "qualification": {
            "score": int(score),
            "tier": tier,
            "intent_category": intent_category,
            "reasoning": reasoning,
            "attempts_used": max(1, int(attempts_used)),
            "model_name": safe_model,
        },
    }

    inserted_outbox = (
        await session.execute(
            _INSERT_OUTBOX_SQL,
            {
                "id": uuid4(),
                "tenant_id": tenant_uuid,
                "lead_id": lead_id,
                "event_type": event_type,
                "payload": json.dumps(outbox_payload),
                "delivery_id": delivery_id,
            },
        )
    ).mappings().one_or_none()

    if inserted_outbox is not None:
        outbox_id = UUID(str(inserted_outbox["id"]))
        log_event(
            logger,
            logging.INFO,
            LogEvents.OUTBOX_CREATED,
            outbox_event_id=str(outbox_id),
            delivery_id=str(delivery_id),
            event_type=event_type,
        )
    else:
        existing_outbox = (
            await session.execute(
                _FIND_OUTBOX_SQL,
                {"lead_id": lead_id, "event_type": event_type},
            )
        ).mappings().one()
        outbox_id = UUID(str(existing_outbox["id"]))

    dispatched_row = (
        await session.execute(_MARK_DISPATCH_PENDING_SQL, {"lead_id": lead_id})
    ).one_or_none()
    if dispatched_row is None:
        return None, False

    return outbox_id, True


async def _recover_scored_lead_without_llm(
    session: AsyncSession,
    *,
    tenant_uuid: UUID,
    lead_uuid: UUID,
    fallback_correlation_id: str,
) -> tuple[UUID | None, str | None, bool]:
    """Recover Crash Point P3 SCORED lead into DISPATCH_PENDING using persisted result.

    Returns (outbox_id, correlation_id, reset_to_ingested).
    """
    lead_row = (
        await session.execute(_LOCK_SCORED_LEAD_SQL, {"lead_id": lead_uuid})
    ).mappings().one_or_none()
    if lead_row is None:
        return None, None, False

    trace_corr = resolve_or_generate_correlation_id(
        str(lead_row["correlation_id"])
        if lead_row["correlation_id"] is not None
        else fallback_correlation_id
    )
    existing_outbox = (
        await session.execute(
            _FIND_OUTBOX_SQL,
            {"lead_id": lead_uuid, "event_type": "LEAD_QUALIFIED"},
        )
    ).mappings().one_or_none()
    if existing_outbox is not None:
        dispatched_row = (
            await session.execute(_MARK_DISPATCH_PENDING_SQL, {"lead_id": lead_uuid})
        ).one_or_none()
        if dispatched_row is None:
            return None, None, False
        log_event(
            logger,
            logging.WARNING,
            LogEvents.ORPHAN_REPAIRED,
            repair_action="resumed_scored_outbox",
            outbox_event_id=str(existing_outbox["id"]),
            correlation_id=trace_corr,
        )
        return UUID(str(existing_outbox["id"])), trace_corr, False

    qual_row = (
        await session.execute(_FIND_QUAL_RESULT_SQL, {"lead_id": lead_uuid})
    ).mappings().one_or_none()
    if qual_row is None:
        reset_row = (
            await session.execute(
                _RESET_ORPHANED_SCORED_TO_INGESTED_SQL, {"lead_id": lead_uuid}
            )
        ).one_or_none()
        if reset_row is not None:
            log_event(
                logger,
                logging.CRITICAL,
                LogEvents.ORPHAN_REPAIRED,
                repair_action="reset_scored_without_result_to_ingested",
                correlation_id=trace_corr,
            )
        return None, None, reset_row is not None

    outbox_id, transitioned = await _insert_outbox_and_mark_dispatch_pending(
        session,
        tenant_uuid=tenant_uuid,
        lead_id=lead_uuid,
        external_lead_id=str(lead_row["external_lead_id"]),
        name=str(lead_row["name"]),
        company=str(lead_row["company"]),
        email=str(lead_row["email"]),
        message=str(lead_row["message"]),
        source_metadata=_parse_json_dict(lead_row["source_metadata"]),
        correlation_id=trace_corr,
        score=int(qual_row["score"]),
        tier=str(qual_row["tier"]),
        intent_category=str(qual_row["intent_category"]),
        reasoning=str(qual_row["reasoning"]),
        attempts_used=int(qual_row["attempts_used"]),
        model_name=str(qual_row["model_name"]),
    )
    if not transitioned or outbox_id is None:
        return None, None, False
    return outbox_id, trace_corr, False


async def _persist_qualification_success(
    session: AsyncSession,
    *,
    tenant_uuid: UUID,
    claimed: _ClaimedLead,
    result: QualificationResult,
    attempts_used: int,
    model_name: str,
) -> tuple[UUID | None, bool]:
    """Commit qualification result, outbox event, and INGESTED -> SCORED -> DISPATCH_PENDING."""
    scored_row = (
        await session.execute(_MARK_SCORED_SQL, {"lead_id": claimed.lead_id})
    ).one_or_none()
    if scored_row is None:
        return None, False

    safe_model = model_name[:128]
    await session.execute(
        _INSERT_QUAL_RESULT_SQL,
        {
            "id": uuid4(),
            "tenant_id": tenant_uuid,
            "lead_id": claimed.lead_id,
            "score": result.score,
            "tier": result.tier,
            "intent_category": result.intent_category,
            "reasoning": result.reasoning,
            "attempts_used": max(1, int(attempts_used)),
            "model_name": safe_model,
        },
    )

    return await _insert_outbox_and_mark_dispatch_pending(
        session,
        tenant_uuid=tenant_uuid,
        lead_id=claimed.lead_id,
        external_lead_id=claimed.external_lead_id,
        name=claimed.name,
        company=claimed.company,
        email=claimed.email,
        message=claimed.message,
        source_metadata=claimed.source_metadata,
        correlation_id=claimed.correlation_id,
        score=result.score,
        tier=result.tier,
        intent_category=result.intent_category,
        reasoning=result.reasoning,
        attempts_used=attempts_used,
        model_name=safe_model,
    )


def _enqueue_dispatch_after_commit(
    *,
    tenant_uuid: UUID,
    outbox_event_id: UUID,
    lead_uuid: UUID,
    correlation_id: str,
) -> None:
    try:
        _publish_dispatch_task(
            tenant_id=tenant_uuid,
            outbox_event_id=outbox_event_id,
            lead_id=lead_uuid,
            correlation_id=correlation_id,
        )
    except Exception as exc:
        log_event(
            logger,
            logging.WARNING,
            LogEvents.ENQUEUE_FAILED,
            stage="qualification_dispatch",
            outbox_event_id=str(outbox_event_id),
            error_class=type(exc).__name__,
            error_message=str(exc) or type(exc).__name__,
        )


def _extract_explicit_correlation_id(
    task: TenantTask,
    kwarg_correlation_id: str | None,
) -> str | None:
    """Return an explicit valid correlation_id passed via kwarg or x_correlation_id header."""
    for candidate in (
        kwarg_correlation_id,
        (
            task.request.headers.get("x_correlation_id")
            if getattr(task, "request", None) is not None
            and isinstance(getattr(task.request, "headers", None), dict)
            else None
        ),
    ):
        if isinstance(candidate, str):
            cleaned = candidate.strip()
            if _CORRELATION_ID_RE.fullmatch(cleaned):
                return cleaned
    return None


@celery_app.task(
    name="app.tasks.qualify.qualify_lead",
    base=TenantTask,
    bind=True,
    queue="qualification",
    required_uuid_fields=("tenant_id", "lead_id"),
    soft_time_limit=settings.QUALIFY_SOFT_TIME_LIMIT_SECONDS,
    time_limit=settings.QUALIFY_HARD_TIME_LIMIT_SECONDS,
)
def qualify_lead(
    self: TenantTask,
    tenant_id: str,
    lead_id: str,
    correlation_id: str | None = None,
) -> dict[str, Any]:
    """Qualify an INGESTED lead outside DB transactions and atomically write result + outbox."""
    tenant_uuid = UUID(str(tenant_id))
    lead_uuid = UUID(str(lead_id))
    task_id = str(getattr(self.request, "id", "") or "") or None
    retries = int(getattr(self.request, "retries", 0) or 0)
    task_corr = get_task_correlation_id() or resolve_or_generate_correlation_id(
        correlation_id
    )
    explicit_corr = _extract_explicit_correlation_id(self, correlation_id)

    async def _execute_cycle() -> tuple[str, Any]:
        engine = create_runtime_engine(poolclass=NullPool)
        factory = create_session_factory(engine)
        claimed: _ClaimedLead | None = None

        recovered_outbox_id: UUID | None = None
        recovered_corr: str | None = None

        try:
            async with tenant_session(tenant_uuid, session_factory=factory) as session:
                claimed, marked_exhausted = await _claim_lead_for_qualification(
                    session,
                    tenant_uuid=tenant_uuid,
                    lead_uuid=lead_uuid,
                    is_retry=retries > 0,
                    task_id=task_id,
                    fallback_correlation_id=task_corr,
                )
                if claimed is None and not marked_exhausted:
                    (
                        recovered_outbox_id,
                        recovered_corr,
                        reset_to_ingested,
                    ) = await _recover_scored_lead_without_llm(
                        session,
                        tenant_uuid=tenant_uuid,
                        lead_uuid=lead_uuid,
                        fallback_correlation_id=explicit_corr or task_corr,
                    )
                    if reset_to_ingested:
                        claimed, marked_exhausted = await _claim_lead_for_qualification(
                            session,
                            tenant_uuid=tenant_uuid,
                            lead_uuid=lead_uuid,
                            is_retry=retries > 0,
                            task_id=task_id,
                            fallback_correlation_id=task_corr,
                        )

            if recovered_outbox_id is not None and recovered_corr is not None:
                set_log_context(
                    correlation_id=recovered_corr,
                    tenant_id=tenant_uuid,
                    lead_id=lead_uuid,
                )
                log_event(
                    logger,
                    logging.CRITICAL,
                    LogEvents.ORPHAN_REPAIRED,
                    repair_action="created_missing_outbox_for_scored_lead",
                    outbox_event_id=str(recovered_outbox_id),
                    task_id=task_id,
                )
                return ("enqueued", (recovered_outbox_id, recovered_corr))

            if claimed is None:
                status_label = "failed_permanent" if marked_exhausted else "no_op"
                return (
                    "done",
                    {
                        "status": status_label,
                        "observed_tenant_id": str(tenant_uuid),
                        "correlation_id": task_corr,
                    },
                )

            trace_corr = explicit_corr or claimed.correlation_id
            set_log_context(
                correlation_id=trace_corr,
                tenant_id=tenant_uuid,
                lead_id=lead_uuid,
            )
            log_event(
                logger,
                logging.INFO,
                LogEvents.QUALIFICATION_STARTED,
                task_id=task_id,
                qualify_attempts=claimed.qualify_attempts,
            )
            claimed_for_trace = _ClaimedLead(
                lead_id=claimed.lead_id,
                external_lead_id=claimed.external_lead_id,
                name=claimed.name,
                company=claimed.company,
                email=claimed.email,
                message=claimed.message,
                source_metadata=claimed.source_metadata,
                correlation_id=trace_corr,
                qualify_attempts=claimed.qualify_attempts,
            )
            llm_client = LLMClient()

            try:
                result, llm_attempts_used = await _call_llm_with_correction(
                    llm_client, claimed_for_trace
                )
            except (TransientLLMError, SoftTimeLimitExceeded) as exc:
                countdown = compute_backoff_seconds(
                    retries,
                    retry_after=getattr(exc, "retry_after", None),
                )
                if retries < int(settings.LLM_MAX_RETRIES):
                    extend_seconds = float(countdown) + float(
                        settings.QUALIFY_LEASE_SECONDS
                    )
                    async with tenant_session(
                        tenant_uuid, session_factory=factory
                    ) as session:
                        await session.execute(
                            _EXTEND_RETRY_LEASE_SQL,
                            {"lead_id": lead_uuid, "extend_seconds": extend_seconds},
                        )
                    return ("retry", (exc, countdown, claimed_for_trace))

                return ("max_retries", (exc, countdown, claimed_for_trace))
            except MalformedOutputError as exc:
                total_attempts = max(
                    claimed.qualify_attempts,
                    (claimed.qualify_attempts - 1)
                    + max(1, int(settings.LLM_MAX_CORRECTION_ATTEMPTS)),
                )
                async with tenant_session(
                    tenant_uuid, session_factory=factory
                ) as session:
                    marked = await _mark_lead_failed_permanent(
                        session,
                        tenant_uuid=tenant_uuid,
                        lead_uuid=lead_uuid,
                        error_class="SchemaValidationExhausted",
                        attempts=total_attempts,
                        excerpt=exc.validation_summary or str(exc),
                        task_id=task_id,
                        correlation_id=trace_corr,
                    )
                if marked:
                    log_event(
                        logger,
                        logging.ERROR,
                        LogEvents.QUALIFICATION_FAILED_PERMANENT,
                        task_id=task_id,
                        error_class="SchemaValidationExhausted",
                        error_message=redact_and_truncate(
                            exc.validation_summary or str(exc), max_len=300
                        ),
                        attempts=total_attempts,
                    )
                return (
                    "done",
                    {
                        "status": "failed_permanent",
                        "error_class": "SchemaValidationExhausted",
                        "observed_tenant_id": str(tenant_uuid),
                        "correlation_id": task_corr,
                    },
                )
            except PermanentLLMError as exc:
                async with tenant_session(
                    tenant_uuid, session_factory=factory
                ) as session:
                    marked = await _mark_lead_failed_permanent(
                        session,
                        tenant_uuid=tenant_uuid,
                        lead_uuid=lead_uuid,
                        error_class="PermanentLLMError",
                        attempts=claimed.qualify_attempts,
                        excerpt=str(exc),
                        task_id=task_id,
                        correlation_id=trace_corr,
                    )
                if marked:
                    log_event(
                        logger,
                        logging.ERROR,
                        LogEvents.QUALIFICATION_FAILED_PERMANENT,
                        task_id=task_id,
                        error_class="PermanentLLMError",
                        error_message=redact_and_truncate(str(exc), max_len=300),
                        attempts=claimed.qualify_attempts,
                    )
                return (
                    "done",
                    {
                        "status": "failed_permanent",
                        "error_class": "PermanentLLMError",
                        "observed_tenant_id": str(tenant_uuid),
                        "correlation_id": task_corr,
                    },
                )
            except Exception as exc:
                err_name = type(exc).__name__
                async with tenant_session(
                    tenant_uuid, session_factory=factory
                ) as session:
                    marked = await _mark_lead_failed_permanent(
                        session,
                        tenant_uuid=tenant_uuid,
                        lead_uuid=lead_uuid,
                        error_class=err_name,
                        attempts=claimed.qualify_attempts,
                        excerpt=str(exc) or err_name,
                        task_id=task_id,
                        correlation_id=trace_corr,
                    )
                if marked:
                    log_event(
                        logger,
                        logging.ERROR,
                        LogEvents.QUALIFICATION_FAILED_PERMANENT,
                        task_id=task_id,
                        error_class=err_name,
                        error_message=redact_and_truncate(
                            str(exc) or err_name, max_len=300
                        ),
                        attempts=claimed.qualify_attempts,
                    )
                return (
                    "done",
                    {
                        "status": "failed_permanent",
                        "error_class": err_name,
                        "observed_tenant_id": str(tenant_uuid),
                        "correlation_id": task_corr,
                    },
                )

            total_attempts_used = max(
                llm_attempts_used,
                (claimed.qualify_attempts - 1) + llm_attempts_used,
            )
            async with tenant_session(
                tenant_uuid, session_factory=factory
            ) as session:
                outbox_id, transitioned = await _persist_qualification_success(
                    session,
                    tenant_uuid=tenant_uuid,
                    claimed=claimed_for_trace,
                    result=result,
                    attempts_used=total_attempts_used,
                    model_name=llm_client.model,
                )

            if not transitioned or outbox_id is None:
                return (
                    "done",
                    {
                        "status": "no_op",
                        "observed_tenant_id": str(tenant_uuid),
                        "correlation_id": task_corr,
                    },
                )

            log_event(
                logger,
                logging.INFO,
                LogEvents.QUALIFICATION_SUCCEEDED,
                task_id=task_id,
                score=result.score,
                tier=result.tier,
                attempts_used=total_attempts_used,
                outbox_event_id=str(outbox_id),
            )
            return ("enqueued", (outbox_id, trace_corr))
        finally:
            await engine.dispose()

    def _record_permanent_sync(
        *,
        error_class: str,
        attempts: int,
        excerpt: str | None,
        trace_corr_id: str,
    ) -> dict[str, Any]:
        async def _write(session: AsyncSession) -> None:
            marked = await _mark_lead_failed_permanent(
                session,
                tenant_uuid=tenant_uuid,
                lead_uuid=lead_uuid,
                error_class=error_class,
                attempts=attempts,
                excerpt=excerpt,
                task_id=task_id,
                correlation_id=trace_corr_id,
            )
            if marked:
                log_event(
                    logger,
                    logging.ERROR,
                    LogEvents.QUALIFICATION_FAILED_PERMANENT,
                    correlation_id=trace_corr_id,
                    task_id=task_id,
                    error_class=error_class,
                    error_message=redact_and_truncate(excerpt or error_class, max_len=300),
                    attempts=attempts,
                )

        self.run_in_tenant_session(tenant_uuid, _write)
        return {
            "status": "failed_permanent",
            "error_class": error_class,
            "observed_tenant_id": str(tenant_uuid),
            "correlation_id": task_corr,
        }

    try:
        outcome, payload = asyncio.run(_execute_cycle())
    except Retry:
        raise
    except SoftTimeLimitExceeded as exc:
        countdown = compute_backoff_seconds(retries)
        if retries < int(settings.LLM_MAX_RETRIES):
            log_event(
                logger,
                logging.WARNING,
                LogEvents.LLM_RETRY_SCHEDULED,
                task_id=task_id,
                retry_number=retries + 1,
                max_retries=int(settings.LLM_MAX_RETRIES),
                countdown_seconds=round(float(countdown), 3),
                error_class="SoftTimeLimitExceeded",
            )
        try:
            self.retry(
                exc=exc,
                countdown=countdown,
                max_retries=int(settings.LLM_MAX_RETRIES),
            )
        except Retry:
            raise
        except (MaxRetriesExceededError, SoftTimeLimitExceeded, Exception):
            return _record_permanent_sync(
                error_class="MaxRetriesExceededError",
                attempts=max(1, retries + 1),
                excerpt="SoftTimeLimitExceeded retries exhausted",
                trace_corr_id=explicit_corr or task_corr,
            )
    except Exception as exc:
        return _record_permanent_sync(
            error_class=type(exc).__name__,
            attempts=max(1, retries + 1),
            excerpt=str(exc) or type(exc).__name__,
            trace_corr_id=explicit_corr or task_corr,
        )

    if outcome == "done":
        return payload

    if outcome == "enqueued":
        outbox_id, trace_corr = payload
        _enqueue_dispatch_after_commit(
            tenant_uuid=tenant_uuid,
            outbox_event_id=outbox_id,
            lead_uuid=lead_uuid,
            correlation_id=trace_corr,
        )
        return {
            "status": "qualified",
            "observed_tenant_id": str(tenant_uuid),
            "lead_status": "DISPATCH_PENDING",
            "correlation_id": task_corr,
            "outbox_event_id": str(outbox_id),
        }

    exc, countdown, claimed = payload
    if retries < int(settings.LLM_MAX_RETRIES):
        log_event(
            logger,
            logging.WARNING,
            LogEvents.LLM_RETRY_SCHEDULED,
            correlation_id=claimed.correlation_id,
            task_id=task_id,
            retry_number=retries + 1,
            max_retries=int(settings.LLM_MAX_RETRIES),
            countdown_seconds=round(float(countdown), 3),
            error_class=type(exc).__name__,
            error_message=redact_and_truncate(str(exc), max_len=300),
        )
    try:
        self.retry(
            exc=exc,
            countdown=countdown,
            max_retries=int(settings.LLM_MAX_RETRIES),
        )
    except Retry:
        raise
    except (MaxRetriesExceededError, TransientLLMError, SoftTimeLimitExceeded, Exception):
        return _record_permanent_sync(
            error_class="MaxRetriesExceededError",
            attempts=max(1, claimed.qualify_attempts),
            excerpt=str(exc) or "Transient LLM retries exhausted",
            trace_corr_id=claimed.correlation_id,
        )
