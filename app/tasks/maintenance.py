from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import logging
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.celery_app import celery_app
from app.config import settings
from app.core.logging import LogEvents, log_event
from app.core.security import resolve_or_generate_correlation_id
from app.tasks.base import SystemTask, get_task_correlation_id
from app.tasks.dispatch import dispatch_outbox_event
from app.tasks.qualify import qualify_lead

logger = logging.getLogger(__name__)

_DISCOVER_STALE_WORK_SQL = text(
    """
    SELECT tenant_id, entity_id, kind
    FROM public.fn_discover_stale_work(
        :ingested_before, :pending_before, :now, :batch_limit
    )
    """
)

_QUALIFY_CANDIDATE_KINDS = frozenset({"stale_ingested", "orphaned_scored"})
_DISPATCH_CANDIDATE_KINDS = frozenset({"due_pending", "expired_in_flight"})


@dataclass(frozen=True)
class _StaleCandidate:
    tenant_id: str
    entity_id: str
    kind: str


def _publish_candidate_task(
    candidate: _StaleCandidate,
    *,
    correlation_id: str,
) -> str:
    """Publish one tenant-scoped recovery task to Celery and return route bucket."""
    ignore_res = bool(celery_app.conf.task_ignore_result)
    headers = {"x_correlation_id": correlation_id}

    if candidate.kind in _QUALIFY_CANDIDATE_KINDS:
        qualify_lead.apply_async(
            kwargs={
                "tenant_id": candidate.tenant_id,
                "lead_id": candidate.entity_id,
                "correlation_id": correlation_id,
            },
            queue="qualification",
            serializer="json",
            headers=headers,
            ignore_result=ignore_res,
        )
        return "qualify"

    if candidate.kind in _DISPATCH_CANDIDATE_KINDS:
        dispatch_outbox_event.apply_async(
            kwargs={
                "tenant_id": candidate.tenant_id,
                "outbox_event_id": candidate.entity_id,
                "correlation_id": correlation_id,
            },
            queue="dispatch",
            serializer="json",
            headers=headers,
            ignore_result=ignore_res,
        )
        return "dispatch"

    raise ValueError(f"Unknown stale work candidate kind={candidate.kind!r}")


@celery_app.task(
    name="app.tasks.maintenance.reconcile_stale_work",
    base=SystemTask,
    bind=True,
    queue="maintenance",
    soft_time_limit=settings.RECONCILE_SOFT_TIME_LIMIT_SECONDS,
    time_limit=settings.RECONCILE_HARD_TIME_LIMIT_SECONDS,
)
def reconcile_stale_work(self: SystemTask) -> dict[str, Any]:
    """Discover stale work via SECURITY DEFINER SQL and re-enqueue tenant-scoped tasks."""
    sweep_corr = resolve_or_generate_correlation_id(get_task_correlation_id())

    async def _discover(session: AsyncSession) -> tuple[str, list[_StaleCandidate]]:
        observed_tid = (
            await session.execute(
                text("SELECT pg_catalog.current_setting('app.current_tenant_id', true)")
            )
        ).scalar_one_or_none()
        if observed_tid not in (None, ""):
            raise RuntimeError(
                f"Expected empty tenant context in SystemTask, got {observed_tid!r}"
            )

        now = datetime.now(timezone.utc)
        rows = (
            await session.execute(
                _DISCOVER_STALE_WORK_SQL,
                {
                    "ingested_before": now - timedelta(seconds=settings.STALE_INGESTED_SECONDS),
                    "pending_before": now - timedelta(seconds=settings.PENDING_SLA_SECONDS),
                    "now": now,
                    "batch_limit": int(settings.RECONCILE_BATCH_SIZE),
                },
            )
        ).mappings().all()

        discovered_items = [
            _StaleCandidate(
                tenant_id=str(row["tenant_id"]),
                entity_id=str(row["entity_id"]),
                kind=str(row["kind"]),
            )
            for row in rows
        ]
        return (observed_tid or ""), discovered_items

    # DB session and NullPool engine close inside run_in_system_session before publishing
    observed_tid, candidates = self.run_in_system_session(_discover)

    discovered = len(candidates)
    enqueued_qualify = 0
    enqueued_dispatch = 0
    publish_errors = 0
    stale_ingested = sum(1 for c in candidates if c.kind == "stale_ingested")
    due_pending = sum(1 for c in candidates if c.kind == "due_pending")
    expired_in_flight = sum(1 for c in candidates if c.kind == "expired_in_flight")
    orphaned_scored = sum(1 for c in candidates if c.kind == "orphaned_scored")
    unknown_kinds = discovered - (
        stale_ingested + due_pending + expired_in_flight + orphaned_scored
    )

    for candidate in candidates:
        try:
            route = _publish_candidate_task(candidate, correlation_id=sweep_corr)
            if route == "qualify":
                enqueued_qualify += 1
            elif route == "dispatch":
                enqueued_dispatch += 1
            if candidate.kind == "orphaned_scored":
                log_event(
                    logger,
                    logging.CRITICAL,
                    LogEvents.ORPHAN_REPAIRED,
                    repair_action="re_enqueued_orphan_scored",
                    tenant_id=candidate.tenant_id,
                    lead_id=candidate.entity_id,
                )
        except Exception as exc:
            publish_errors += 1
            log_event(
                logger,
                logging.WARNING,
                LogEvents.RECONCILE_PUBLISH_FAILED,
                tenant_id=candidate.tenant_id,
                entity_id=candidate.entity_id,
                kind=candidate.kind,
                error_class=type(exc).__name__,
                error_message=str(exc) or type(exc).__name__,
            )

    log_event(
        logger,
        logging.INFO,
        LogEvents.RECONCILE_SWEEP,
        discovered=discovered,
        stale_ingested=stale_ingested,
        due_pending=due_pending,
        expired_in_flight=expired_in_flight,
        orphaned_scored=orphaned_scored,
        unknown_kinds=unknown_kinds,
        enqueued_qualify=enqueued_qualify,
        enqueued_dispatch=enqueued_dispatch,
        publish_errors=publish_errors,
    )

    return {
        "status": "ok",
        "observed_tenant_id": observed_tid,
        "candidates": discovered,
        "discovered": discovered,
        "enqueued_qualify": enqueued_qualify,
        "enqueued_dispatch": enqueued_dispatch,
        "publish_errors": publish_errors,
        "correlation_id": sweep_corr,
    }
