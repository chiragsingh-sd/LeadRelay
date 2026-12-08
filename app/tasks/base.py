import asyncio
import inspect
import logging
from collections.abc import Awaitable, Callable
from typing import Any, TypeVar
from uuid import UUID

from celery import Task
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.pool import NullPool

from app.core.logging import (
    LogEvents,
    clear_log_context,
    get_correlation_id,
    log_event,
    set_log_context,
)
from app.core.security import resolve_or_generate_correlation_id
from app.db.session import (
    create_runtime_engine,
    create_session_factory,
    system_session,
    tenant_session,
    validate_tenant_uuid,
)

logger = logging.getLogger(__name__)

_T = TypeVar("_T")


def get_task_correlation_id() -> str | None:
    """Return the correlation_id bound to the currently executing Celery task."""
    return get_correlation_id()


def resolve_task_log_context(
    task: Task | None,
    kwargs: dict[str, Any] | None,
) -> tuple[str, str | None, str | None]:
    """Extract safe correlation_id, tenant_id, and lead_id strings for Celery logging."""
    safe_kwargs = kwargs if isinstance(kwargs, dict) else {}
    raw_corr = safe_kwargs.get("correlation_id")
    if raw_corr is None and task is not None and getattr(task, "request", None) is not None:
        headers = getattr(task.request, "headers", None)
        if isinstance(headers, dict):
            raw_corr = headers.get("x_correlation_id")
    correlation_id = resolve_or_generate_correlation_id(
        raw_corr if isinstance(raw_corr, str) else None
    )

    tenant_val = safe_kwargs.get("tenant_id")
    lead_val = safe_kwargs.get("lead_id")
    tenant_id = str(tenant_val).strip() if tenant_val is not None else None
    lead_id = str(lead_val).strip() if lead_val is not None else None
    return correlation_id, (tenant_id or None), (lead_id or None)


class _LeadRelayBaseTask(Task):
    """Shared base task providing correlation_id binding and isolated asyncio DB execution."""

    abstract = True
    dont_autoretry_for = (ValueError,)

    def _resolve_correlation_id(self, kwargs: dict[str, Any]) -> str:
        correlation_id, _, _ = resolve_task_log_context(self, kwargs)
        return correlation_id

    def _bind_fallback_context(self, kwargs: dict[str, Any]) -> bool:
        """Bind contextvars when invoked outside Celery's prerun/postrun signals."""
        if get_correlation_id() is not None:
            return False
        correlation_id, tenant_id, lead_id = resolve_task_log_context(self, kwargs)
        set_log_context(
            correlation_id=correlation_id,
            tenant_id=tenant_id,
            lead_id=lead_id,
        )
        return True

    def _execute_async_in_session(
        self,
        coro_fn: Callable[[AsyncSession], Awaitable[_T]],
        *,
        tenant_id: UUID | None,
    ) -> _T:
        """Run one asyncio.run() invocation with a NullPool task-local runtime engine."""

        async def _runner() -> _T:
            engine = create_runtime_engine(poolclass=NullPool)
            factory = create_session_factory(engine)
            try:
                if tenant_id is not None:
                    async with tenant_session(
                        tenant_id, session_factory=factory
                    ) as session:
                        return await coro_fn(session)
                async with system_session(session_factory=factory) as session:
                    return await coro_fn(session)
            finally:
                await engine.dispose()

        return asyncio.run(_runner())

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        bound_locally = self._bind_fallback_context(kwargs)
        try:
            return super().__call__(*args, **kwargs)
        finally:
            if bound_locally:
                clear_log_context()


class TenantTask(_LeadRelayBaseTask):
    """Base task for tenant-scoped jobs; validates UUID args before execution."""

    abstract = True
    required_uuid_fields: tuple[str, ...] = ("tenant_id",)
    optional_uuid_fields: tuple[str, ...] = ("lead_id", "outbox_event_id")

    def _validate_uuid_arguments(self, *args: Any, **kwargs: Any) -> None:
        bound = inspect.signature(self.run).bind_partial(*args, **kwargs)
        bound.apply_defaults()
        arguments = bound.arguments

        for field_name in self.required_uuid_fields:
            raw_value = arguments.get(field_name)
            try:
                validate_tenant_uuid(raw_value)
            except ValueError as exc:
                log_event(
                    logger,
                    logging.ERROR,
                    LogEvents.TASK_INVALID_UUID_ARG,
                    task=self.name,
                    field=field_name,
                    error_class="ValueError",
                    error_message="Invalid required UUID argument",
                )
                raise ValueError(
                    f"Invalid or missing required UUID argument {field_name!r}"
                ) from exc

        for field_name in self.optional_uuid_fields:
            if field_name in arguments and arguments[field_name] is not None:
                try:
                    validate_tenant_uuid(arguments[field_name])
                except ValueError as exc:
                    log_event(
                        logger,
                        logging.ERROR,
                        LogEvents.TASK_INVALID_UUID_ARG,
                        task=self.name,
                        field=field_name,
                        error_class="ValueError",
                        error_message="Invalid optional UUID argument",
                    )
                    raise ValueError(
                        f"Invalid optional UUID argument {field_name!r}"
                    ) from exc

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        bound_locally = self._bind_fallback_context(kwargs)
        try:
            self._validate_uuid_arguments(*args, **kwargs)
            return super(_LeadRelayBaseTask, self).__call__(*args, **kwargs)
        finally:
            if bound_locally:
                clear_log_context()

    def run_in_tenant_session(
        self,
        tenant_id: UUID | str,
        coro_fn: Callable[[AsyncSession], Awaitable[_T]],
    ) -> _T:
        """Execute an async DB callback inside tenant_session(tenant_id) on NullPool."""
        tenant_uuid = validate_tenant_uuid(tenant_id)
        return self._execute_async_in_session(coro_fn, tenant_id=tenant_uuid)


class SystemTask(_LeadRelayBaseTask):
    """Base task for context-less system maintenance jobs calling SECURITY DEFINER SQL."""

    abstract = True

    def run_in_system_session(
        self,
        coro_fn: Callable[[AsyncSession], Awaitable[_T]],
    ) -> _T:
        """Execute an async DB callback inside system_session() on NullPool."""
        return self._execute_async_in_session(coro_fn, tenant_id=None)
