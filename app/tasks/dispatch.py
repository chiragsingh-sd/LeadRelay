import asyncio
import json
import logging
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any
from uuid import UUID, uuid4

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
from app.services.crm_client import (
    CRMClient,
    CRMDeliveryResult,
    CRMError,
    PermanentCRMError,
    TransientCRMError,
)
from app.services.retry import compute_backoff_seconds
from app.tasks.base import TenantTask, get_task_correlation_id

logger = logging.getLogger(__name__)

_SELECT_TENANT_CRM_SQL = text(
    """
    SELECT crm_webhook_url, is_active
    FROM tenants
    WHERE id = :tenant_id
    LIMIT 1
    """
)

_SELECT_OUTBOX_LEAD_ID_SQL = text(
    """
    SELECT lead_id
    FROM outbox_events
    WHERE id = :outbox_event_id
    LIMIT 1
    """
)

_LOCK_LEAD_SQL = text(
    """
    SELECT id
    FROM leads
    WHERE id = :lead_id
    LIMIT 1
    FOR NO KEY UPDATE
    """
)

_CLAIM_OUTBOX_SQL = text(
    """
    UPDATE outbox_events
    SET status = 'IN_FLIGHT',
        claimed_by = :claim_token,
        lease_expires_at = pg_catalog.now() + make_interval(secs => :lease_seconds),
        attempt_count = attempt_count + 1
    WHERE id = :outbox_event_id
      AND (
          (status = 'PENDING' AND next_attempt_at <= pg_catalog.now())
          OR (status = 'IN_FLIGHT' AND lease_expires_at < pg_catalog.now())
      )
      AND attempt_count < attempt_floor + :max_dispatch_attempts
    RETURNING id, lead_id, payload, delivery_id, attempt_count, attempt_floor
    """
)

_INSPECT_OUTBOX_SQL = text(
    """
    SELECT
        id,
        lead_id,
        status,
        attempt_count,
        attempt_floor,
        (
            (status = 'PENDING' AND next_attempt_at <= pg_catalog.now())
            OR (status = 'IN_FLIGHT' AND lease_expires_at IS NOT NULL AND lease_expires_at < pg_catalog.now())
        ) AS is_eligible
    FROM outbox_events
    WHERE id = :outbox_event_id
    LIMIT 1
    """
)

_FAIL_EXHAUSTED_OUTBOX_SQL = text(
    """
    UPDATE outbox_events
    SET status = 'FAILED',
        last_error = :last_error,
        claimed_by = NULL,
        lease_expires_at = NULL
    WHERE id = :outbox_event_id
      AND status IN ('PENDING', 'IN_FLIGHT')
    RETURNING id
    """
)

_MARK_OUTBOX_DELIVERED_SQL = text(
    """
    UPDATE outbox_events
    SET status = 'DELIVERED',
        last_http_status = :http_status,
        last_error = NULL,
        claimed_by = NULL,
        lease_expires_at = NULL
    WHERE id = :outbox_event_id
      AND status = 'IN_FLIGHT'
      AND claimed_by = :claim_token
    RETURNING id
    """
)

_MARK_OUTBOX_FAILED_SQL = text(
    """
    UPDATE outbox_events
    SET status = 'FAILED',
        last_http_status = :http_status,
        last_error = :last_error,
        claimed_by = NULL,
        lease_expires_at = NULL
    WHERE id = :outbox_event_id
      AND status = 'IN_FLIGHT'
      AND claimed_by = :claim_token
    RETURNING id
    """
)

_MARK_OUTBOX_RETRY_PENDING_SQL = text(
    """
    UPDATE outbox_events
    SET status = 'PENDING',
        next_attempt_at = pg_catalog.now() + make_interval(secs => :db_backoff_seconds),
        last_http_status = :http_status,
        last_error = :last_error,
        claimed_by = NULL,
        lease_expires_at = NULL
    WHERE id = :outbox_event_id
      AND status = 'IN_FLIGHT'
      AND claimed_by = :claim_token
    RETURNING id
    """
)

_MARK_LEAD_DISPATCHED_SQL = text(
    """
    UPDATE leads
    SET status = 'DISPATCHED'
    WHERE id = :lead_id
      AND status IN ('DISPATCH_PENDING', 'DISPATCH_FAILED')
    """
)

_MARK_LEAD_DISPATCH_FAILED_SQL = text(
    """
    UPDATE leads
    SET status = 'DISPATCH_FAILED'
    WHERE id = :lead_id
      AND status = 'DISPATCH_PENDING'
    """
)

_INSERT_DELIVERY_ATTEMPT_SQL = text(
    """
    INSERT INTO delivery_attempts (
        id,
        tenant_id,
        outbox_event_id,
        attempt_number,
        started_at,
        finished_at,
        http_status,
        error_class,
        error_detail,
        latency_ms,
        correlation_id
    )
    VALUES (
        :id,
        :tenant_id,
        :outbox_event_id,
        :attempt_number,
        :started_at,
        :finished_at,
        :http_status,
        :error_class,
        :error_detail,
        :latency_ms,
        :correlation_id
    )
    ON CONFLICT (outbox_event_id, attempt_number) DO NOTHING
    """
)


@dataclass(frozen=True)
class _ClaimedOutbox:
    outbox_event_id: UUID
    lead_id: UUID
    payload: dict[str, Any]
    delivery_id: UUID
    attempt_count: int
    attempt_floor: int
    crm_webhook_url: str
    claim_token: str
    correlation_id: str


def _parse_json_dict(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return dict(value)
    if isinstance(value, str):
        try:
            loaded = json.loads(value)
            return dict(loaded) if isinstance(loaded, dict) else {}
        except json.JSONDecodeError:
            return {}
    return {}


def _extract_explicit_correlation_id(
    task: TenantTask,
    kwarg_correlation_id: str | None,
) -> str | None:
    headers = (
        getattr(task.request, "headers", None)
        if getattr(task, "request", None) is not None
        else None
    )
    header_corr = headers.get("x_correlation_id") if isinstance(headers, dict) else None
    for candidate in (kwarg_correlation_id, header_corr):
        if isinstance(candidate, str):
            cleaned = candidate.strip()
            if _CORRELATION_ID_RE.fullmatch(cleaned):
                return cleaned
    return None


async def _lock_tenant_and_lead(
    session: AsyncSession,
    *,
    tenant_uuid: UUID,
    lead_uuid: UUID | None = None,
    outbox_uuid: UUID | None = None,
) -> UUID | None:
    """Lock lead (NO KEY UPDATE) before outbox_events to match parent-child delete/update order."""
    tenant_exists = (
        await session.execute(_SELECT_TENANT_CRM_SQL, {"tenant_id": tenant_uuid})
    ).first()
    if tenant_exists is None:
        return None

    target_lead = lead_uuid
    if target_lead is None and outbox_uuid is not None:
        target_lead = (
            await session.execute(
                _SELECT_OUTBOX_LEAD_ID_SQL, {"outbox_event_id": outbox_uuid}
            )
        ).scalar_one_or_none()
    if target_lead is None:
        return None

    lead_exists = (
        await session.execute(_LOCK_LEAD_SQL, {"lead_id": target_lead})
    ).one_or_none()
    if lead_exists is None:
        return None
    return UUID(str(target_lead))


async def _fail_without_http(
    session: AsyncSession,
    *,
    outbox_uuid: UUID,
    lead_uuid: UUID,
    claim_token: str | None,
    last_error: str,
) -> bool:
    if claim_token is not None:
        updated = (
            await session.execute(
                _MARK_OUTBOX_FAILED_SQL,
                {
                    "outbox_event_id": outbox_uuid,
                    "http_status": None,
                    "last_error": redact_and_truncate(last_error, max_len=500),
                    "claim_token": claim_token,
                },
            )
        ).one_or_none()
    else:
        updated = (
            await session.execute(
                _FAIL_EXHAUSTED_OUTBOX_SQL,
                {
                    "outbox_event_id": outbox_uuid,
                    "last_error": redact_and_truncate(last_error, max_len=500),
                },
            )
        ).one_or_none()
    if updated is None:
        return False

    await session.execute(_MARK_LEAD_DISPATCH_FAILED_SQL, {"lead_id": lead_uuid})
    return True


async def _claim_outbox_for_dispatch(
    session: AsyncSession,
    *,
    tenant_uuid: UUID,
    outbox_uuid: UUID,
    explicit_corr: str | None,
    task_corr: str,
    claim_token: str,
) -> tuple[_ClaimedOutbox | None, str | None]:
    """Tx 1: claim eligible PENDING or expired IN_FLIGHT outbox row with short lease."""
    max_attempts = int(settings.CRM_MAX_ATTEMPTS)
    tenant_row = (
        await session.execute(_SELECT_TENANT_CRM_SQL, {"tenant_id": tenant_uuid})
    ).mappings().one_or_none()
    if tenant_row is None:
        return None, "no_op"

    target_lead_id = (
        await session.execute(
            _SELECT_OUTBOX_LEAD_ID_SQL, {"outbox_event_id": outbox_uuid}
        )
    ).scalar_one_or_none()
    if target_lead_id is None:
        return None, "no_op"

    lead_exists = (
        await session.execute(_LOCK_LEAD_SQL, {"lead_id": target_lead_id})
    ).one_or_none()
    if lead_exists is None:
        return None, "no_op"

    claimed_row = (
        await session.execute(
            _CLAIM_OUTBOX_SQL,
            {
                "outbox_event_id": outbox_uuid,
                "claim_token": claim_token,
                "lease_seconds": float(settings.CRM_LEASE_SECONDS),
                "max_dispatch_attempts": max_attempts,
            },
        )
    ).mappings().one_or_none()

    if claimed_row is None:
        inspected = (
            await session.execute(
                _INSPECT_OUTBOX_SQL, {"outbox_event_id": outbox_uuid}
            )
        ).mappings().one_or_none()
        if (
            inspected is not None
            and bool(inspected["is_eligible"])
            and int(inspected["attempt_count"])
            >= int(inspected["attempt_floor"]) + max_attempts
        ):
            lead_uuid = UUID(str(inspected["lead_id"]))
            failed = await _fail_without_http(
                session,
                outbox_uuid=outbox_uuid,
                lead_uuid=lead_uuid,
                claim_token=None,
                last_error="max_attempts_exhausted",
            )
            if failed:
                return None, "failed"
        return None, "no_op"

    lead_uuid = UUID(str(claimed_row["lead_id"]))
    payload = _parse_json_dict(claimed_row["payload"])
    payload_corr = payload.get("correlation_id")
    effective_corr = explicit_corr or resolve_or_generate_correlation_id(
        str(payload_corr) if isinstance(payload_corr, str) else task_corr
    )

    if tenant_row is None or not bool(tenant_row["is_active"]):
        await _fail_without_http(
            session,
            outbox_uuid=outbox_uuid,
            lead_uuid=lead_uuid,
            claim_token=claim_token,
            last_error="tenant_inactive",
        )
        return None, "failed"

    raw_url = tenant_row["crm_webhook_url"]
    crm_url = str(raw_url).strip() if raw_url is not None else ""
    if not crm_url:
        await _fail_without_http(
            session,
            outbox_uuid=outbox_uuid,
            lead_uuid=lead_uuid,
            claim_token=claim_token,
            last_error="no_crm_url",
        )
        return None, "failed"

    return (
        _ClaimedOutbox(
            outbox_event_id=UUID(str(claimed_row["id"])),
            lead_id=lead_uuid,
            payload=payload,
            delivery_id=UUID(str(claimed_row["delivery_id"])),
            attempt_count=int(claimed_row["attempt_count"]),
            attempt_floor=int(claimed_row["attempt_floor"]),
            crm_webhook_url=crm_url,
            claim_token=claim_token,
            correlation_id=effective_corr,
        ),
        None,
    )


async def _record_delivery_attempt(
    session: AsyncSession,
    *,
    tenant_uuid: UUID,
    claimed: _ClaimedOutbox,
    started_at: datetime,
    finished_at: datetime,
    http_status: int | None,
    error_class: str | None,
    error_detail: str | None,
    latency_ms: int,
) -> None:
    await session.execute(
        _INSERT_DELIVERY_ATTEMPT_SQL,
        {
            "id": uuid4(),
            "tenant_id": tenant_uuid,
            "outbox_event_id": claimed.outbox_event_id,
            "attempt_number": claimed.attempt_count,
            "started_at": started_at,
            "finished_at": finished_at,
            "http_status": http_status,
            "error_class": error_class[:128] if error_class else None,
            "error_detail": redact_and_truncate(error_detail, max_len=500),
            "latency_ms": max(0, int(latency_ms)),
            "correlation_id": claimed.correlation_id[:128],
        },
    )


@celery_app.task(
    name="app.tasks.dispatch.dispatch_outbox_event",
    base=TenantTask,
    bind=True,
    queue="dispatch",
    required_uuid_fields=("tenant_id", "outbox_event_id"),
    soft_time_limit=settings.DISPATCH_SOFT_TIME_LIMIT_SECONDS,
    time_limit=settings.DISPATCH_HARD_TIME_LIMIT_SECONDS,
)
def dispatch_outbox_event(
    self: TenantTask,
    tenant_id: str,
    outbox_event_id: str,
    lead_id: str | None = None,
    correlation_id: str | None = None,
) -> dict[str, Any]:
    """Deliver a claimed outbox event to the tenant's CRM outside DB transactions."""
    tenant_uuid = UUID(str(tenant_id))
    outbox_uuid = UUID(str(outbox_event_id))
    task_id = str(getattr(self.request, "id", "") or "") or None
    task_corr = get_task_correlation_id() or resolve_or_generate_correlation_id(
        correlation_id
    )
    explicit_corr = _extract_explicit_correlation_id(self, correlation_id)
    claim_token = f"{task_id or 'worker'}:{uuid4().hex[:12]}"[:128]
    max_dispatch_attempts = int(settings.CRM_MAX_ATTEMPTS)

    async def _execute_cycle() -> tuple[str, Any]:
        engine = create_runtime_engine(poolclass=NullPool)
        factory = create_session_factory(engine)

        try:
            # Tx 1: Claim PENDING or expired IN_FLIGHT outbox row with short lease
            async with tenant_session(tenant_uuid, session_factory=factory) as session:
                claimed, terminal_status = await _claim_outbox_for_dispatch(
                    session,
                    tenant_uuid=tenant_uuid,
                    outbox_uuid=outbox_uuid,
                    explicit_corr=explicit_corr,
                    task_corr=task_corr,
                    claim_token=claim_token,
                )

            if claimed is None:
                return (
                    "done",
                    {
                        "status": terminal_status or "no_op",
                        "observed_tenant_id": str(tenant_uuid),
                        "outbox_event_id": str(outbox_uuid),
                        "correlation_id": task_corr,
                    },
                )

            set_log_context(
                correlation_id=claimed.correlation_id,
                tenant_id=tenant_uuid,
                lead_id=claimed.lead_id,
            )
            log_event(
                logger,
                logging.INFO,
                LogEvents.DISPATCH_CLAIMED,
                outbox_event_id=str(claimed.outbox_event_id),
                delivery_id=str(claimed.delivery_id),
                attempt_number=claimed.attempt_count,
            )

            # Outside DB session: deliver outbound HTTP POST to tenant CRM webhook
            crm_client = CRMClient()
            started_at = datetime.now(timezone.utc)
            mono_start = time.monotonic()
            delivery_result: CRMDeliveryResult | None = None
            delivery_exc: Exception | None = None

            try:
                delivery_result = await crm_client.deliver(
                    crm_webhook_url=claimed.crm_webhook_url,
                    payload=claimed.payload,
                    delivery_id=claimed.delivery_id,
                    correlation_id=claimed.correlation_id,
                )
            except Exception as exc:
                delivery_exc = exc

            attempt_latency = (
                delivery_result.latency_ms
                if delivery_result is not None
                else getattr(
                    delivery_exc,
                    "latency_ms",
                    max(0, int((time.monotonic() - mono_start) * 1000)),
                )
            )
            attempt_status = (
                delivery_result.http_status
                if delivery_result is not None
                else getattr(delivery_exc, "http_status", None)
            )
            log_event(
                logger,
                logging.INFO if delivery_result is not None else logging.WARNING,
                LogEvents.DISPATCH_ATTEMPT,
                outbox_event_id=str(claimed.outbox_event_id),
                delivery_id=str(claimed.delivery_id),
                attempt_number=claimed.attempt_count,
                http_status=attempt_status,
                latency_ms=attempt_latency,
                succeeded=delivery_result is not None,
                error_class=(
                    type(delivery_exc).__name__ if delivery_exc is not None else None
                ),
            )

            # Tx 2: Record delivery_attempts + guarded state transition
            if delivery_result is not None:
                async with tenant_session(
                    tenant_uuid, session_factory=factory
                ) as session:
                    if (
                        await _lock_tenant_and_lead(
                            session,
                            tenant_uuid=tenant_uuid,
                            lead_uuid=claimed.lead_id,
                        )
                        is None
                    ):
                        return (
                            "done",
                            {
                                "status": "no_op",
                                "observed_tenant_id": str(tenant_uuid),
                                "outbox_event_id": str(claimed.outbox_event_id),
                                "correlation_id": task_corr,
                            },
                        )
                    updated = (
                        await session.execute(
                            _MARK_OUTBOX_DELIVERED_SQL,
                            {
                                "outbox_event_id": claimed.outbox_event_id,
                                "http_status": delivery_result.http_status,
                                "claim_token": claimed.claim_token,
                            },
                        )
                    ).one_or_none()
                    if updated is None:
                        log_event(
                            logger,
                            logging.WARNING,
                            LogEvents.STALE_CLAIM_DISCARDED,
                            outbox_event_id=str(claimed.outbox_event_id),
                            delivery_id=str(claimed.delivery_id),
                        )
                        return (
                            "done",
                            {
                                "status": "no_op",
                                "observed_tenant_id": str(tenant_uuid),
                                "outbox_event_id": str(claimed.outbox_event_id),
                                "correlation_id": task_corr,
                            },
                        )

                    await _record_delivery_attempt(
                        session,
                        tenant_uuid=tenant_uuid,
                        claimed=claimed,
                        started_at=delivery_result.started_at,
                        finished_at=delivery_result.finished_at,
                        http_status=delivery_result.http_status,
                        error_class=None,
                        error_detail=None,
                        latency_ms=delivery_result.latency_ms,
                    )
                    await session.execute(
                        _MARK_LEAD_DISPATCHED_SQL, {"lead_id": claimed.lead_id}
                    )

                log_event(
                    logger,
                    logging.INFO,
                    LogEvents.DISPATCH_SUCCEEDED,
                    outbox_event_id=str(claimed.outbox_event_id),
                    delivery_id=str(claimed.delivery_id),
                    attempt_number=claimed.attempt_count,
                    http_status=delivery_result.http_status,
                    latency_ms=delivery_result.latency_ms,
                    duplicate_ack=delivery_result.duplicate_acknowledged,
                )
                return (
                    "done",
                    {
                        "status": "delivered",
                        "observed_tenant_id": str(tenant_uuid),
                        "outbox_event_id": str(claimed.outbox_event_id),
                        "outbox_status": "DELIVERED",
                        "http_status": delivery_result.http_status,
                        "attempt_number": claimed.attempt_count,
                        "correlation_id": task_corr,
                    },
                )

            assert delivery_exc is not None
            err_started = getattr(delivery_exc, "started_at", started_at)
            err_finished = getattr(
                delivery_exc, "finished_at", datetime.now(timezone.utc)
            )
            err_latency = getattr(
                delivery_exc,
                "latency_ms",
                max(0, int((time.monotonic() - mono_start) * 1000)),
            )
            err_http_status = getattr(delivery_exc, "http_status", None)
            err_class = type(delivery_exc).__name__
            err_detail = (
                redact_and_truncate(str(delivery_exc), max_len=500) or err_class
            )

            is_permanent = isinstance(delivery_exc, PermanentCRMError) or (
                not isinstance(
                    delivery_exc, (TransientCRMError, SoftTimeLimitExceeded)
                )
            )
            attempts_remaining = (
                claimed.attempt_count < claimed.attempt_floor + max_dispatch_attempts
            )

            if is_permanent or not attempts_remaining:
                async with tenant_session(
                    tenant_uuid, session_factory=factory
                ) as session:
                    if (
                        await _lock_tenant_and_lead(
                            session,
                            tenant_uuid=tenant_uuid,
                            lead_uuid=claimed.lead_id,
                        )
                        is None
                    ):
                        return (
                            "done",
                            {
                                "status": "no_op",
                                "observed_tenant_id": str(tenant_uuid),
                                "outbox_event_id": str(claimed.outbox_event_id),
                                "correlation_id": task_corr,
                            },
                        )
                    updated = (
                        await session.execute(
                            _MARK_OUTBOX_FAILED_SQL,
                            {
                                "outbox_event_id": claimed.outbox_event_id,
                                "http_status": err_http_status,
                                "last_error": err_detail,
                                "claim_token": claimed.claim_token,
                            },
                        )
                    ).one_or_none()
                    if updated is None:
                        log_event(
                            logger,
                            logging.WARNING,
                            LogEvents.STALE_CLAIM_DISCARDED,
                            outbox_event_id=str(claimed.outbox_event_id),
                            delivery_id=str(claimed.delivery_id),
                        )
                        return (
                            "done",
                            {
                                "status": "no_op",
                                "observed_tenant_id": str(tenant_uuid),
                                "outbox_event_id": str(claimed.outbox_event_id),
                                "correlation_id": task_corr,
                            },
                        )

                    await _record_delivery_attempt(
                        session,
                        tenant_uuid=tenant_uuid,
                        claimed=claimed,
                        started_at=err_started,
                        finished_at=err_finished,
                        http_status=err_http_status,
                        error_class=err_class,
                        error_detail=err_detail,
                        latency_ms=err_latency,
                    )
                    await session.execute(
                        _MARK_LEAD_DISPATCH_FAILED_SQL,
                        {"lead_id": claimed.lead_id},
                    )

                log_event(
                    logger,
                    logging.ERROR,
                    LogEvents.DISPATCH_FAILED,
                    outbox_event_id=str(claimed.outbox_event_id),
                    delivery_id=str(claimed.delivery_id),
                    attempt_number=claimed.attempt_count,
                    http_status=err_http_status,
                    error_class=err_class,
                    error_message=err_detail,
                )
                return (
                    "done",
                    {
                        "status": "failed",
                        "observed_tenant_id": str(tenant_uuid),
                        "outbox_event_id": str(claimed.outbox_event_id),
                        "outbox_status": "FAILED",
                        "http_status": err_http_status,
                        "attempt_number": claimed.attempt_count,
                        "error_class": err_class,
                        "correlation_id": task_corr,
                    },
                )

            attempt_index = max(0, (claimed.attempt_count - claimed.attempt_floor) - 1)
            backoff_secs = compute_backoff_seconds(
                attempt_index,
                retry_after=getattr(delivery_exc, "retry_after", None),
            )
            db_backoff_secs = max(0.0, float(backoff_secs) - 0.05)

            async with tenant_session(
                tenant_uuid, session_factory=factory
            ) as session:
                if (
                    await _lock_tenant_and_lead(
                        session,
                        tenant_uuid=tenant_uuid,
                        lead_uuid=claimed.lead_id,
                    )
                    is None
                ):
                    return (
                        "done",
                        {
                            "status": "no_op",
                            "observed_tenant_id": str(tenant_uuid),
                            "outbox_event_id": str(claimed.outbox_event_id),
                            "correlation_id": task_corr,
                        },
                    )
                updated = (
                    await session.execute(
                        _MARK_OUTBOX_RETRY_PENDING_SQL,
                        {
                            "outbox_event_id": claimed.outbox_event_id,
                            "db_backoff_seconds": db_backoff_secs,
                            "http_status": err_http_status,
                            "last_error": err_detail,
                            "claim_token": claimed.claim_token,
                        },
                    )
                ).one_or_none()
                if updated is None:
                    log_event(
                        logger,
                        logging.WARNING,
                        LogEvents.STALE_CLAIM_DISCARDED,
                        outbox_event_id=str(claimed.outbox_event_id),
                        delivery_id=str(claimed.delivery_id),
                    )
                    return (
                        "done",
                        {
                            "status": "no_op",
                            "observed_tenant_id": str(tenant_uuid),
                            "outbox_event_id": str(claimed.outbox_event_id),
                            "correlation_id": task_corr,
                        },
                    )

                await _record_delivery_attempt(
                    session,
                    tenant_uuid=tenant_uuid,
                    claimed=claimed,
                    started_at=err_started,
                    finished_at=err_finished,
                    http_status=err_http_status,
                    error_class=err_class,
                    error_detail=err_detail,
                    latency_ms=err_latency,
                )

            log_event(
                logger,
                logging.WARNING,
                LogEvents.DISPATCH_RETRY_SCHEDULED,
                outbox_event_id=str(claimed.outbox_event_id),
                delivery_id=str(claimed.delivery_id),
                attempt_number=claimed.attempt_count,
                http_status=err_http_status,
                error_class=err_class,
                error_message=err_detail,
                countdown_seconds=round(float(backoff_secs), 3),
            )
            return ("retry", (delivery_exc, float(backoff_secs), claimed, err_detail))
        finally:
            await engine.dispose()

    def _fail_after_celery_retry_exhaustion(
        *,
        outbox_id_val: UUID,
        lead_id_val: UUID | None,
        err_msg: str,
    ) -> dict[str, Any]:
        async def _mark_failed(session: AsyncSession) -> None:
            target_lead = await _lock_tenant_and_lead(
                session,
                tenant_uuid=tenant_uuid,
                lead_uuid=lead_id_val,
                outbox_uuid=outbox_id_val,
            )
            if target_lead is None:
                return
            updated = (
                await session.execute(
                    _FAIL_EXHAUSTED_OUTBOX_SQL,
                    {
                        "outbox_event_id": outbox_id_val,
                        "last_error": redact_and_truncate(err_msg, max_len=500),
                    },
                )
            ).one_or_none()
            if updated is not None and target_lead is not None:
                await session.execute(
                    _MARK_LEAD_DISPATCH_FAILED_SQL, {"lead_id": target_lead}
                )
                log_event(
                    logger,
                    logging.ERROR,
                    LogEvents.DISPATCH_FAILED,
                    outbox_event_id=str(outbox_id_val),
                    lead_id=str(target_lead),
                    error_class="MaxRetriesExceededError",
                    error_message=redact_and_truncate(err_msg, max_len=300),
                )

        self.run_in_tenant_session(tenant_uuid, _mark_failed)
        return {
            "status": "failed",
            "observed_tenant_id": str(tenant_uuid),
            "outbox_event_id": str(outbox_id_val),
            "outbox_status": "FAILED",
            "correlation_id": task_corr,
        }

    try:
        outcome, payload = asyncio.run(_execute_cycle())
    except Retry:
        raise
    except Exception as exc:
        parsed_lead = UUID(str(lead_id)) if lead_id else None
        return _fail_after_celery_retry_exhaustion(
            outbox_id_val=outbox_uuid,
            lead_id_val=parsed_lead,
            err_msg=str(exc) or type(exc).__name__,
        )

    if outcome == "done":
        return payload

    exc, countdown, claimed, err_detail = payload
    max_celery_retries = max(0, max_dispatch_attempts - 1)
    try:
        self.retry(
            exc=exc,
            countdown=countdown,
            max_retries=max_celery_retries,
        )
    except Retry:
        raise
    except (MaxRetriesExceededError, CRMError, SoftTimeLimitExceeded, Exception):
        return _fail_after_celery_retry_exhaustion(
            outbox_id_val=claimed.outbox_event_id,
            lead_id_val=claimed.lead_id,
            err_msg=err_detail,
        )
