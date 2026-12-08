from contextvars import ContextVar, Token
from datetime import datetime, timezone
import json
import logging
import re
import sys
from typing import Any
from uuid import UUID

from app.config import settings

_UNSET = object()

_correlation_id_ctx: ContextVar[str | None] = ContextVar(
    "leadrelay_correlation_id", default=None
)
_tenant_id_ctx: ContextVar[str | None] = ContextVar(
    "leadrelay_tenant_id", default=None
)
_lead_id_ctx: ContextVar[str | None] = ContextVar(
    "leadrelay_lead_id", default=None
)

_MAX_ERROR_MESSAGE_CHARS = 300
_MAX_DETAIL_CHARS = 300
_SNAKE_CASE_EVENT_RE = re.compile(r"^[a-z][a-z0-9_]{1,95}$")

_EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
_TOKEN_RE = re.compile(
    r"(?:Bearer\s+|Basic\s+|sk-|whsec_)[A-Za-z0-9._+/=-]{6,}",
    re.IGNORECASE,
)
_SENSITIVE_KV_RE = re.compile(
    r"(?i)\b(x-api-key|x-leadrelay-signature|authorization|webhook_secret|api_key|secret|password)"
    r"(\s*[:=]\s*['\"]?)([^\s'\",}]+)"
)
_DSN_PASSWORD_RE = re.compile(
    r"(postgresql(?:\+[a-z0-9_]+)?://[^:\s/]+:)([^@\s]+)(@)",
    re.IGNORECASE,
)
_HEX64_RE = re.compile(r"(?<![A-Za-z0-9])[0-9a-fA-F]{64}(?![A-Za-z0-9])")

_SENSITIVE_EXTRA_KEYS = frozenset(
    {
        "secret",
        "webhook_secret",
        "api_key",
        "x_api_key",
        "api_key_hash",
        "signature",
        "x_leadrelay_signature",
        "authorization",
        "auth",
        "token",
        "password",
        "passwd",
        "raw_body",
        "raw_payload",
        "raw_response",
        "llm_response",
        "body",
        "email",
        "message",
        "lead_message",
        "lead_email",
        "payload",
        "headers",
        "credentials",
    }
)

_STANDARD_RECORD_ATTRS = frozenset(
    {
        "args",
        "asctime",
        "created",
        "exc_info",
        "exc_text",
        "filename",
        "funcName",
        "levelname",
        "levelno",
        "lineno",
        "module",
        "msecs",
        "message",
        "msg",
        "name",
        "pathname",
        "process",
        "processName",
        "relativeCreated",
        "stack_info",
        "taskName",
        "thread",
        "threadName",
    }
)


class LogEvents:
    """Canonical snake_case structured logging event names."""

    HTTP_REQUEST = "http_request"
    WEBHOOK_RECEIVED = "webhook_received"
    SIGNATURE_REJECTED = "signature_rejected"
    LEAD_INGESTED = "lead_ingested"
    DUPLICATE_IGNORED = "duplicate_ignored"
    IDEMPOTENCY_CONFLICT = "idempotency_conflict"
    ENQUEUE_FAILED = "enqueue_failed"
    QUALIFICATION_STARTED = "qualification_started"
    LLM_REQUEST = "llm_request"
    LLM_RETRY_SCHEDULED = "llm_retry_scheduled"
    SCHEMA_CORRECTION_ATTEMPTED = "schema_correction_attempted"
    QUALIFICATION_SUCCEEDED = "qualification_succeeded"
    QUALIFICATION_FAILED_PERMANENT = "qualification_failed_permanent"
    OUTBOX_CREATED = "outbox_created"
    DISPATCH_CLAIMED = "dispatch_claimed"
    DISPATCH_ATTEMPT = "dispatch_attempt"
    DISPATCH_SUCCEEDED = "dispatch_succeeded"
    DISPATCH_RETRY_SCHEDULED = "dispatch_retry_scheduled"
    DISPATCH_FAILED = "dispatch_failed"
    STALE_CLAIM_DISCARDED = "stale_claim_discarded"
    REPLAY_REQUESTED = "replay_requested"
    RECONCILE_SWEEP = "reconcile_sweep"
    RECONCILE_PUBLISH_FAILED = "reconcile_publish_failed"
    ORPHAN_REPAIRED = "orphan_repaired"
    READINESS_CHECK_FAILED = "readiness_check_failed"
    TASK_INVALID_UUID_ARG = "task_invalid_uuid_arg"
    UVICORN_LIFECYCLE = "uvicorn_lifecycle"
    CELERY_WORKER = "celery_worker"
    CELERY_BEAT = "celery_beat"
    APPLICATION_LOG = "application_log"


ALL_LOG_EVENTS: frozenset[str] = frozenset(
    value
    for name, value in vars(LogEvents).items()
    if not name.startswith("_") and isinstance(value, str)
)


def _normalize_id(value: UUID | str | None) -> str | None:
    if value is None:
        return None
    text_val = str(value).strip()
    return text_val or None


def get_correlation_id() -> str | None:
    """Return the correlation_id currently bound to logging context."""
    return _correlation_id_ctx.get()


def get_tenant_id() -> str | None:
    """Return the tenant_id currently bound to logging context."""
    return _tenant_id_ctx.get()


def get_lead_id() -> str | None:
    """Return the lead_id currently bound to logging context."""
    return _lead_id_ctx.get()


def bind_correlation_id(correlation_id: str | None) -> Token[str | None]:
    """Bind correlation_id to the current async/thread context and return its reset token."""
    return _correlation_id_ctx.set(_normalize_id(correlation_id))


def reset_correlation_id(token: Token[str | None]) -> None:
    """Restore correlation_id context to the value saved in token."""
    _correlation_id_ctx.reset(token)


def bind_tenant_id(tenant_id: UUID | str | None) -> Token[str | None]:
    """Bind tenant_id to the current async/thread context and return its reset token."""
    return _tenant_id_ctx.set(_normalize_id(tenant_id))


def reset_tenant_id(token: Token[str | None]) -> None:
    """Restore tenant_id context to the value saved in token."""
    _tenant_id_ctx.reset(token)


def bind_lead_id(lead_id: UUID | str | None) -> Token[str | None]:
    """Bind lead_id to the current async/thread context and return its reset token."""
    return _lead_id_ctx.set(_normalize_id(lead_id))


def reset_lead_id(token: Token[str | None]) -> None:
    """Restore lead_id context to the value saved in token."""
    _lead_id_ctx.reset(token)


def set_log_context(
    *,
    correlation_id: Any = _UNSET,
    tenant_id: Any = _UNSET,
    lead_id: Any = _UNSET,
) -> None:
    """Update one or more logging contextvars in place for the active request or task."""
    if correlation_id is not _UNSET:
        _correlation_id_ctx.set(_normalize_id(correlation_id))
    if tenant_id is not _UNSET:
        _tenant_id_ctx.set(_normalize_id(tenant_id))
    if lead_id is not _UNSET:
        _lead_id_ctx.set(_normalize_id(lead_id))


def clear_log_context() -> None:
    """Clear correlation_id, tenant_id, and lead_id from the current context."""
    _correlation_id_ctx.set(None)
    _tenant_id_ctx.set(None)
    _lead_id_ctx.set(None)


def redact_sensitive_text(value: str, *, max_len: int | None = None) -> str:
    """Scrub secrets, signatures, API keys, DSN passwords, and emails from log text."""
    scrubbed = _DSN_PASSWORD_RE.sub(r"\1[REDACTED]\3", value)
    scrubbed = _SENSITIVE_KV_RE.sub(r"\1\2[REDACTED]", scrubbed)
    scrubbed = _TOKEN_RE.sub("[REDACTED_SECRET]", scrubbed)
    scrubbed = _EMAIL_RE.sub("[REDACTED_EMAIL]", scrubbed)
    scrubbed = _HEX64_RE.sub("[REDACTED_HEX64]", scrubbed)
    if max_len is not None and max_len >= 0:
        return scrubbed[:max_len]
    return scrubbed


def _redact_structured_value(
    value: Any,
    *,
    key_name: str | None = None,
    max_len: int | None = None,
) -> Any:
    if key_name is not None:
        normalized_key = key_name.strip().lower().replace("-", "_")
        if normalized_key in _SENSITIVE_EXTRA_KEYS:
            return "[REDACTED]"

    if isinstance(value, str):
        return redact_sensitive_text(value, max_len=max_len)
    if isinstance(value, dict):
        return {
            str(k): _redact_structured_value(
                v,
                key_name=str(k),
                max_len=max_len,
            )
            for k, v in value.items()
        }
    if isinstance(value, tuple):
        return tuple(
            _redact_structured_value(item, max_len=max_len) for item in value
        )
    if isinstance(value, list):
        return [_redact_structured_value(item, max_len=max_len) for item in value]
    return value


class RedactingFilter(logging.Filter):
    """Defensive log filter scrubbing secrets, signatures, keys, payloads, and PII."""

    def filter(self, record: logging.LogRecord) -> bool:
        if isinstance(record.msg, str):
            record.msg = redact_sensitive_text(record.msg)

        if record.args:
            if isinstance(record.args, dict):
                record.args = {
                    k: _redact_structured_value(v, key_name=str(k))
                    for k, v in record.args.items()
                }
            elif isinstance(record.args, tuple):
                record.args = tuple(
                    _redact_structured_value(item) for item in record.args
                )

        if record.exc_info and len(record.exc_info) >= 2 and record.exc_info[0] is not None:
            exc_type, exc_value = record.exc_info[0], record.exc_info[1]
            if getattr(record, "error_class", None) is None:
                record.error_class = exc_type.__name__
            if getattr(record, "error_message", None) is None and exc_value is not None:
                record.error_message = redact_sensitive_text(
                    str(exc_value) or exc_type.__name__,
                    max_len=_MAX_ERROR_MESSAGE_CHARS,
                )
            # Suppress raw multi-line stack traces so payloads or secrets never dump to stdout.
            record.exc_info = None
            record.exc_text = None

        for key in list(record.__dict__.keys()):
            if key in _STANDARD_RECORD_ATTRS or key in {
                "event",
                "correlation_id",
                "tenant_id",
                "lead_id",
            }:
                continue
            max_chars = (
                _MAX_ERROR_MESSAGE_CHARS
                if key in {"error_message", "detail"}
                else None
            )
            record.__dict__[key] = _redact_structured_value(
                record.__dict__[key],
                key_name=key,
                max_len=max_chars,
            )

        return True


def _infer_fallback_event(logger_name: str) -> str:
    if logger_name.startswith("uvicorn"):
        return LogEvents.UVICORN_LIFECYCLE
    if logger_name.startswith("celery.beat"):
        return LogEvents.CELERY_BEAT
    if logger_name.startswith("celery"):
        return LogEvents.CELERY_WORKER
    return LogEvents.APPLICATION_LOG


def _json_default(value: Any) -> str:
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    return str(value)


class JsonFormatter(logging.Formatter):
    """Emit exactly one structured JSON object per log record."""

    def format(self, record: logging.LogRecord) -> str:
        timestamp = (
            datetime.fromtimestamp(record.created, tz=timezone.utc)
            .isoformat()
            .replace("+00:00", "Z")
        )

        raw_event = getattr(record, "event", None)
        if isinstance(raw_event, str) and _SNAKE_CASE_EVENT_RE.fullmatch(raw_event):
            event_name = raw_event
        elif isinstance(record.msg, str) and record.msg in ALL_LOG_EVENTS:
            event_name = record.msg
        else:
            event_name = _infer_fallback_event(record.name)

        correlation_id = getattr(record, "correlation_id", None) or get_correlation_id()
        tenant_id = getattr(record, "tenant_id", None) or get_tenant_id()
        lead_id = getattr(record, "lead_id", None) or get_lead_id()

        payload: dict[str, Any] = {
            "timestamp": timestamp,
            "level": record.levelname,
            "logger": record.name,
            "event": event_name,
            "correlation_id": str(correlation_id) if correlation_id is not None else None,
        }
        if tenant_id is not None:
            payload["tenant_id"] = str(tenant_id)
        if lead_id is not None:
            payload["lead_id"] = str(lead_id)

        rendered_msg = ""
        try:
            rendered_msg = record.getMessage()
        except Exception:
            rendered_msg = str(record.msg)

        error_class = getattr(record, "error_class", None)
        error_message = getattr(record, "error_message", None)
        has_exc = bool(
            record.exc_info
            and len(record.exc_info) >= 2
            and record.exc_info[0] is not None
        )
        if has_exc and error_class is None:
            error_class = record.exc_info[0].__name__  # type: ignore[index]
        if has_exc and error_message is None and record.exc_info[1] is not None:  # type: ignore[index]
            error_message = str(record.exc_info[1])  # type: ignore[index]

        if error_class is not None or record.levelno >= logging.ERROR:
            payload["error_class"] = str(error_class or "ApplicationError")
            resolved_err_msg = error_message or (
                rendered_msg if rendered_msg and rendered_msg != event_name else str(error_class or event_name)
            )
            payload["message"] = str(resolved_err_msg)[:_MAX_ERROR_MESSAGE_CHARS]
        elif rendered_msg and rendered_msg != event_name:
            payload["detail"] = rendered_msg[:_MAX_DETAIL_CHARS]

        for key, value in record.__dict__.items():
            if key in _STANDARD_RECORD_ATTRS or key in {
                "event",
                "correlation_id",
                "tenant_id",
                "lead_id",
                "error_class",
                "error_message",
                "detail",
                "color_message",
            }:
                continue
            if value is not None:
                payload[key] = value

        return json.dumps(
            payload,
            default=_json_default,
            separators=(",", ":"),
            ensure_ascii=True,
        )


def log_event(
    logger: logging.Logger,
    level: int,
    event: str,
    *,
    exc_info: Any = None,
    **fields: Any,
) -> None:
    """Emit a structured event log using extra fields without string interpolation."""
    extra = {"event": event}
    extra.update(fields)
    logger.log(level, event, extra=extra, exc_info=exc_info)


def configure_logging(*, level: str | int | None = None) -> logging.Logger:
    """Configure single-line redacted JSON logging on stdout for API, worker, and beat."""
    raw_level = settings.LOG_LEVEL if level is None else level
    if isinstance(raw_level, str):
        resolved_level = getattr(logging, raw_level.strip().upper(), logging.INFO)
    else:
        resolved_level = int(raw_level)

    handler = logging.StreamHandler(sys.stdout)
    handler.setLevel(resolved_level)
    handler.setFormatter(JsonFormatter())
    handler.addFilter(RedactingFilter())

    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(handler)
    root.setLevel(resolved_level)

    # Silence plain-text Uvicorn access logs; API middleware emits JSON http_request logs.
    access_logger = logging.getLogger("uvicorn.access")
    access_logger.handlers.clear()
    access_logger.propagate = False
    access_logger.disabled = True

    for logger_name in ("uvicorn", "uvicorn.error", "celery", "celery.worker", "celery.beat", "celery.app.trace"):
        lib_logger = logging.getLogger(logger_name)
        lib_logger.handlers.clear()
        lib_logger.propagate = True

    # Reduce noisy HTTP client INFO request dumps while preserving WARNING+.
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)

    return root
