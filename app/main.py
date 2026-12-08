"""FastAPI application entrypoint, correlation middleware, and health probes."""

import logging
import time

from fastapi import FastAPI, Response, status
from starlette.datastructures import Headers, MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from app.api.routes.leads import router as leads_router
from app.api.routes.webhooks import router as webhooks_router
from app.core.logging import (
    LogEvents,
    bind_correlation_id,
    clear_log_context,
    configure_logging,
    log_event,
)
from app.core.security import resolve_or_generate_correlation_id
from app.services.readiness import evaluate_readiness

configure_logging()
_http_logger = logging.getLogger("leadrelay.http")


class CorrelationAndAccessLogMiddleware:
    """Propagate X-Correlation-ID across requests and emit JSON access logs."""

    def __init__(self, app: ASGIApp) -> None:
        self._app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return

        headers = Headers(scope=scope)
        correlation_id = resolve_or_generate_correlation_id(
            headers.get("x-correlation-id")
        )
        clear_log_context()
        bind_correlation_id(correlation_id)
        scope.setdefault("state", {})["correlation_id"] = correlation_id

        started = time.perf_counter()
        status_code = 500

        async def send_wrapper(message: Message) -> None:
            nonlocal status_code
            if message["type"] == "http.response.start":
                status_code = int(message["status"])
                mutable_headers = MutableHeaders(scope=message)
                if "x-correlation-id" not in mutable_headers:
                    mutable_headers.append("X-Correlation-ID", correlation_id)
            await send(message)

        try:
            await self._app(scope, receive, send_wrapper)
        finally:
            elapsed_ms = round((time.perf_counter() - started) * 1000.0, 2)
            route = scope.get("route")
            route_path = getattr(route, "path", None) or scope.get("path", "/")
            log_event(
                _http_logger,
                logging.INFO,
                LogEvents.HTTP_REQUEST,
                method=scope.get("method", "UNKNOWN"),
                path=str(route_path)[:128],
                status_code=status_code,
                duration_ms=elapsed_ms,
            )
            clear_log_context()


def create_app() -> FastAPI:
    """Build and configure the LeadRelay FastAPI application."""
    application = FastAPI(
        title="LeadRelay API",
        description="Multi-tenant lead ingestion, structured LLM qualification, and outbox CRM sync.",
        version="1.0.0",
    )
    application.add_middleware(CorrelationAndAccessLogMiddleware)
    application.include_router(webhooks_router)
    application.include_router(leads_router)

    @application.get("/health")
    async def liveness_probe() -> dict[str, str]:
        return {"status": "booted"}

    @application.get("/health/ready")
    async def readiness_probe(response: Response) -> dict[str, object]:
        """Verify PostgreSQL, Redis, and Celery worker readiness concurrently."""
        is_ready, payload = await evaluate_readiness()
        response.status_code = (
            status.HTTP_200_OK if is_ready else status.HTTP_503_SERVICE_UNAVAILABLE
        )
        return payload

    return application


app = create_app()
