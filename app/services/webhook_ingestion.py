import asyncio
import json
import logging
from typing import Any
from uuid import UUID, uuid4

from fastapi import HTTPException, status
from pydantic import ValidationError
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.celery_app import celery_app
from app.config import settings
from app.core.logging import (
    LogEvents,
    bind_correlation_id,
    bind_lead_id,
    bind_tenant_id,
    log_event,
)
from app.core.security import (
    resolve_or_generate_correlation_id,
    verify_webhook_signature,
)
from app.db.session import system_session, tenant_session
from app.schemas.webhook import WebhookLeadIn, WebhookLeadOut

logger = logging.getLogger(__name__)

_UNIFORM_AUTH_DETAIL = "Invalid webhook signature or tenant"
_RETRYABLE_PG_SQLSTATES = frozenset({"40001", "40P01"})
_MAX_TX_ATTEMPTS = 3

_INSERT_LEAD_SQL = text(
    """
    INSERT INTO leads (
        id,
        tenant_id,
        external_lead_id,
        idempotency_key,
        name,
        company,
        email,
        message,
        source_metadata,
        raw_payload,
        status,
        correlation_id
    )
    VALUES (
        :id,
        :tenant_id,
        :external_lead_id,
        :idempotency_key,
        :name,
        :company,
        :email,
        :message,
        CAST(:source_metadata AS jsonb),
        CAST(:raw_payload AS jsonb),
        'INGESTED',
        :correlation_id
    )
    ON CONFLICT DO NOTHING
    RETURNING id, status
    """
)

_FIND_BY_IDEMPOTENCY_KEY_SQL = text(
    """
    SELECT id, external_lead_id, status
    FROM leads
    WHERE idempotency_key = :idem
    LIMIT 1
    """
)

_FIND_BY_EXTERNAL_ID_SQL = text(
    """
    SELECT id, external_lead_id, status
    FROM leads
    WHERE external_lead_id = :ext
    LIMIT 1
    """
)


def _extract_pg_sqlstate(exc: DBAPIError) -> str | None:
    pg_err = getattr(exc.orig, "__cause__", None) or exc.orig
    sqlstate = getattr(pg_err, "sqlstate", None)
    return str(sqlstate) if sqlstate is not None else None


def _parse_and_validate_payload(raw_body: bytes) -> tuple[dict[str, Any], WebhookLeadIn]:
    try:
        decoded = raw_body.decode("utf-8")
        raw_obj = json.loads(decoded)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="Invalid JSON payload",
        ) from exc

    if not isinstance(raw_obj, dict):
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="Webhook payload must be a JSON object",
        )

    try:
        payload = WebhookLeadIn.model_validate(raw_obj)
    except ValidationError as exc:
        safe_errors = [
            {"loc": list(err["loc"]), "msg": err["msg"], "type": err["type"]}
            for err in exc.errors(include_input=False)
        ]
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=safe_errors,
        ) from exc

    return raw_obj, payload


def _publish_qualification_task(
    tenant_id: UUID,
    lead_id: UUID,
    correlation_id: str,
) -> None:
    celery_app.send_task(
        "app.tasks.qualify.qualify_lead",
        kwargs={
            "tenant_id": str(tenant_id),
            "lead_id": str(lead_id),
            "correlation_id": correlation_id,
        },
        queue="qualification",
        serializer="json",
        headers={"x_correlation_id": correlation_id},
        ignore_result=bool(celery_app.conf.task_ignore_result),
    )


async def enqueue_qualification_task(
    *,
    tenant_id: UUID,
    lead_id: UUID,
    correlation_id: str,
) -> None:
    """Publish qualification task after DB commit without blocking the HTTP loop."""
    try:
        await asyncio.wait_for(
            asyncio.to_thread(
                _publish_qualification_task,
                tenant_id,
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
            stage="webhook_ingestion",
            error_class=type(exc).__name__,
            error_message=str(exc) or type(exc).__name__,
        )


async def insert_lead_idempotently_in_session(
    session: AsyncSession,
    *,
    tenant_id: UUID,
    canonical_external_id: str,
    clean_idempotency_key: str | None,
    payload: WebhookLeadIn,
    raw_payload_json: str,
    correlation_id: str,
) -> tuple[UUID, str, bool]:
    """Execute ON CONFLICT DO NOTHING lead insert and RLS-scoped lookup inside an active session."""
    source_metadata_json = json.dumps(payload.source_metadata)
    inserted = (
        await session.execute(
            _INSERT_LEAD_SQL,
            {
                "id": uuid4(),
                "tenant_id": tenant_id,
                "external_lead_id": canonical_external_id,
                "idempotency_key": clean_idempotency_key,
                "name": payload.name,
                "company": payload.company,
                "email": payload.email,
                "message": payload.message,
                "source_metadata": source_metadata_json,
                "raw_payload": raw_payload_json,
                "correlation_id": correlation_id,
            },
        )
    ).mappings().one_or_none()

    if inserted is not None:
        return (
            UUID(str(inserted["id"])),
            str(inserted["status"]),
            True,
        )

    if clean_idempotency_key is not None:
        existing_by_idem = (
            await session.execute(
                _FIND_BY_IDEMPOTENCY_KEY_SQL,
                {"idem": clean_idempotency_key},
            )
        ).mappings().one_or_none()

        if existing_by_idem is not None:
            if str(existing_by_idem["external_lead_id"]) != canonical_external_id:
                log_event(
                    logger,
                    logging.WARNING,
                    LogEvents.IDEMPOTENCY_CONFLICT,
                    lead_id=str(existing_by_idem["id"]),
                    status_code=409,
                )
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail="Idempotency key already used for a different external_lead_id",
                )
            return (
                UUID(str(existing_by_idem["id"])),
                str(existing_by_idem["status"]),
                False,
            )

    existing_by_ext = (
        await session.execute(
            _FIND_BY_EXTERNAL_ID_SQL,
            {"ext": canonical_external_id},
        )
    ).mappings().one_or_none()

    if existing_by_ext is not None:
        return (
            UUID(str(existing_by_ext["id"])),
            str(existing_by_ext["status"]),
            False,
        )

    raise HTTPException(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        detail="Temporary persistence conflict, please retry",
    )


async def _persist_lead_idempotently(
    *,
    tenant_id: UUID,
    canonical_external_id: str,
    clean_idempotency_key: str | None,
    payload: WebhookLeadIn,
    raw_obj: dict[str, Any],
    correlation_id: str,
    session_factory: async_sessionmaker[AsyncSession] | None = None,
) -> tuple[UUID, str, bool]:
    raw_payload_json = json.dumps(raw_obj)

    for attempt in range(_MAX_TX_ATTEMPTS):
        try:
            async with tenant_session(tenant_id, session_factory=session_factory) as session:
                return await insert_lead_idempotently_in_session(
                    session,
                    tenant_id=tenant_id,
                    canonical_external_id=canonical_external_id,
                    clean_idempotency_key=clean_idempotency_key,
                    payload=payload,
                    raw_payload_json=raw_payload_json,
                    correlation_id=correlation_id,
                )
        except DBAPIError as exc:
            if (
                _extract_pg_sqlstate(exc) in _RETRYABLE_PG_SQLSTATES
                and attempt + 1 < _MAX_TX_ATTEMPTS
            ):
                continue
            raise

    raise HTTPException(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        detail="Temporary persistence conflict, please retry",
    )


async def ingest_webhook_lead(
    *,
    tenant_slug: str,
    raw_body: bytes,
    signature: str | None,
    x_idempotency_key: str | None,
    x_correlation_id: str | None,
) -> WebhookLeadOut:
    """Authenticate, validate, idempotently persist, and post-commit enqueue a lead."""
    correlation_id = resolve_or_generate_correlation_id(x_correlation_id)
    bind_correlation_id(correlation_id)
    log_event(
        logger,
        logging.INFO,
        LogEvents.WEBHOOK_RECEIVED,
        tenant_slug=tenant_slug,
        body_bytes=len(raw_body),
    )

    if len(raw_body) > settings.WEBHOOK_MAX_BODY_BYTES:
        raise HTTPException(status_code=413, detail="Payload too large")

    async with system_session() as session:
        tenant_row = (
            await session.execute(
                text(
                    "SELECT tenant_id, webhook_secret, is_active "
                    "FROM public.fn_resolve_tenant_for_webhook(:slug)"
                ),
                {"slug": tenant_slug},
            )
        ).mappings().one_or_none()

    is_active = bool(tenant_row["is_active"]) if tenant_row is not None else False
    secret = (
        str(tenant_row["webhook_secret"])
        if tenant_row is not None and is_active
        else None
    )
    signature_ok = verify_webhook_signature(secret, raw_body, signature)

    if tenant_row is None or not is_active or not signature_ok:
        log_event(
            logger,
            logging.WARNING,
            LogEvents.SIGNATURE_REJECTED,
            tenant_slug=tenant_slug,
            status_code=401,
        )
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail=_UNIFORM_AUTH_DETAIL,
        )

    tenant_id = UUID(str(tenant_row["tenant_id"]))
    bind_tenant_id(tenant_id)
    raw_obj, payload = _parse_and_validate_payload(raw_body)

    clean_idempotency_key = (
        x_idempotency_key.strip()
        if x_idempotency_key is not None and x_idempotency_key.strip()
        else None
    )
    if clean_idempotency_key is not None and len(clean_idempotency_key) > 255:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="X-Idempotency-Key must be at most 255 characters",
        )

    canonical_external_id = payload.external_lead_id or clean_idempotency_key
    if canonical_external_id is None:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="Either external_lead_id or X-Idempotency-Key is required",
        )

    lead_id, lead_status, is_winner = await _persist_lead_idempotently(
        tenant_id=tenant_id,
        canonical_external_id=canonical_external_id,
        clean_idempotency_key=clean_idempotency_key,
        payload=payload,
        raw_obj=raw_obj,
        correlation_id=correlation_id,
    )
    bind_lead_id(lead_id)

    if is_winner:
        log_event(
            logger,
            logging.INFO,
            LogEvents.LEAD_INGESTED,
            lead_status=lead_status,
        )
        await enqueue_qualification_task(
            tenant_id=tenant_id,
            lead_id=lead_id,
            correlation_id=correlation_id,
        )
    else:
        log_event(
            logger,
            logging.INFO,
            LogEvents.DUPLICATE_IGNORED,
            lead_status=lead_status,
        )

    return WebhookLeadOut(
        lead_id=lead_id,
        status=lead_status,
        duplicate=not is_winner,
        correlation_id=correlation_id,
    )
