from typing import Any

from celery import Celery
from celery.signals import (
    after_setup_logger,
    after_setup_task_logger,
    setup_logging,
    task_postrun,
    task_prerun,
)

from app.config import settings
from app.core.logging import (
    clear_log_context,
    configure_logging,
    set_log_context,
)
from app.core.security import resolve_or_generate_correlation_id

celery_app = Celery(
    "leadrelay",
    broker=settings.CELERY_BROKER_URL,
    backend=settings.CELERY_RESULT_BACKEND,
    include=[
        "app.tasks.qualify",
        "app.tasks.dispatch",
        "app.tasks.maintenance",
    ],
)

celery_app.conf.update(
    task_serializer="json",
    accept_content=["json"],
    result_serializer="json",
    event_serializer="json",
    timezone="UTC",
    enable_utc=True,
    worker_hijack_root_logger=False,
    task_acks_late=True,
    task_reject_on_worker_lost=True,
    task_ignore_result=True,
    result_expires=300,
    worker_prefetch_multiplier=1,
    task_soft_time_limit=settings.QUALIFY_SOFT_TIME_LIMIT_SECONDS,
    task_time_limit=settings.QUALIFY_HARD_TIME_LIMIT_SECONDS,
    broker_transport_options={
        "visibility_timeout": settings.CELERY_VISIBILITY_TIMEOUT_SECONDS
    },
    broker_connection_retry_on_startup=True,
    task_default_queue="qualification",
    task_routes={
        "app.tasks.qualify.qualify_lead": {"queue": "qualification"},
        "app.tasks.dispatch.dispatch_outbox_event": {"queue": "dispatch"},
        "app.tasks.maintenance.reconcile_stale_work": {"queue": "maintenance"},
    },
    task_annotations={
        "app.tasks.qualify.qualify_lead": {
            "soft_time_limit": settings.QUALIFY_SOFT_TIME_LIMIT_SECONDS,
            "time_limit": settings.QUALIFY_HARD_TIME_LIMIT_SECONDS,
        },
        "app.tasks.dispatch.dispatch_outbox_event": {
            "soft_time_limit": settings.DISPATCH_SOFT_TIME_LIMIT_SECONDS,
            "time_limit": settings.DISPATCH_HARD_TIME_LIMIT_SECONDS,
        },
        "app.tasks.maintenance.reconcile_stale_work": {
            "soft_time_limit": settings.RECONCILE_SOFT_TIME_LIMIT_SECONDS,
            "time_limit": settings.RECONCILE_HARD_TIME_LIMIT_SECONDS,
        },
    },
    beat_schedule={
        "reconcile-stale-work": {
            "task": "app.tasks.maintenance.reconcile_stale_work",
            "schedule": float(settings.RECONCILE_INTERVAL_SECONDS),
            "options": {
                "queue": "maintenance",
                "expires": float(settings.RECONCILE_INTERVAL_SECONDS * 2),
            },
        },
    },
)


@setup_logging.connect
def _configure_celery_json_logging(**_kwargs: Any) -> None:
    """Install shared JSON logging instead of Celery's default plaintext formatter."""
    configure_logging()


@after_setup_logger.connect
@after_setup_task_logger.connect
def _reapply_shared_json_logging(**_kwargs: Any) -> None:
    """Ensure Celery worker and task loggers preserve shared JSON formatting."""
    configure_logging()


@task_prerun.connect
def _bind_celery_task_log_context(
    task: Any = None,
    kwargs: dict[str, Any] | None = None,
    **_extra: Any,
) -> None:
    """Bind correlation_id, tenant_id, and lead_id contextvars before task execution."""
    clear_log_context()
    safe_kwargs = kwargs if isinstance(kwargs, dict) else {}
    raw_corr = safe_kwargs.get("correlation_id")
    if raw_corr is None and task is not None and getattr(task, "request", None) is not None:
        headers = getattr(task.request, "headers", None)
        if isinstance(headers, dict):
            raw_corr = headers.get("x_correlation_id")
    correlation_id = resolve_or_generate_correlation_id(
        raw_corr if isinstance(raw_corr, str) else None
    )
    set_log_context(
        correlation_id=correlation_id,
        tenant_id=safe_kwargs.get("tenant_id"),
        lead_id=safe_kwargs.get("lead_id"),
    )


@task_postrun.connect
def _clear_celery_task_log_context(**_extra: Any) -> None:
    """Clear task correlation_id, tenant_id, and lead_id contextvars after execution."""
    clear_log_context()
