import ast
from datetime import datetime
import hashlib
import io
import json
import logging
from pathlib import Path
import re
import uuid

import httpx
import pytest

from app.celery_app import celery_app
from app.core.logging import (
    ALL_LOG_EVENTS,
    JsonFormatter,
    LogEvents,
    RedactingFilter,
    clear_log_context,
    configure_logging,
    get_correlation_id,
    get_lead_id,
    get_tenant_id,
    log_event,
)
from app.main import app
from app.tasks.base import TenantTask


_SNAKE_CASE_RE = re.compile(r"^[a-z][a-z0-9_]{1,95}$")


@pytest.fixture
def capture_json_stdout(monkeypatch: pytest.MonkeyPatch):
    """Route shared configure_logging() output into an in-memory buffer and restore cleanly."""
    root = logging.getLogger()
    old_handlers = list(root.handlers)
    old_level = root.level
    buf = io.StringIO()
    monkeypatch.setattr("app.core.logging.sys.stdout", buf)
    configure_logging(level="DEBUG")
    try:
        yield buf
    finally:
        clear_log_context()
        root.handlers.clear()
        for handler in old_handlers:
            root.addHandler(handler)
        root.setLevel(old_level)


@pytest.mark.unit
def test_json_log_shape_required_fields_and_error_truncation(
    capture_json_stdout: io.StringIO,
) -> None:
    """Unit test: every record is single-line JSON with ISO UTC timestamp, event, context IDs, and bounded error metadata."""
    logger = logging.getLogger("tests.unit.shape")

    log_event(
        logger,
        logging.INFO,
        LogEvents.WEBHOOK_RECEIVED,
        tenant_slug="acme",
        body_bytes=128,
    )

    long_detail = "boom-" + ("x" * 600)
    try:
        raise RuntimeError(long_detail)
    except RuntimeError:
        log_event(
            logger,
            logging.ERROR,
            LogEvents.ENQUEUE_FAILED,
            exc_info=True,
            stage="unit_test",
        )

    lines = [line for line in capture_json_stdout.getvalue().splitlines() if line.strip()]
    assert len(lines) == 2

    first = json.loads(lines[0])
    assert first["level"] == "INFO"
    assert first["logger"] == "tests.unit.shape"
    assert first["event"] == "webhook_received"
    assert first["tenant_slug"] == "acme"
    assert first["body_bytes"] == 128
    assert first["correlation_id"] is None
    assert "tenant_id" not in first
    assert "lead_id" not in first
    parsed_ts = datetime.fromisoformat(first["timestamp"].replace("Z", "+00:00"))
    assert parsed_ts.utcoffset().total_seconds() == 0

    second = json.loads(lines[1])
    assert second["level"] == "ERROR"
    assert second["event"] == "enqueue_failed"
    assert second["error_class"] == "RuntimeError"
    assert len(second["message"]) <= 300
    assert "Traceback" not in lines[1]


@pytest.mark.unit
def test_redacting_filter_scrubs_secrets_signatures_keys_and_emails(
    capture_json_stdout: io.StringIO,
) -> None:
    """Unit test: RedactingFilter removes sensitive extras, header/DSN secrets, 64-hex digests, and emails."""
    logger = logging.getLogger("tests.unit.redaction")

    secret_value = "whsec_very_secret_signing_value_99"
    api_key_value = "sk-live-supersecretapikey12345"
    bearer_value = "Bearer eyJhbGciOiJIUzI1NiIssecret"
    sig_hex = hashlib.sha256(b"raw-signed-webhook-body").hexdigest()
    pii_email = "confidential.buyer@enterprise-acme.example"
    raw_msg = "My budget is $500k please contact asap"
    dsn_pw = "super_db_pass_42"

    logger.info(
        "sensitive_leak_probe",
        extra={
            "event": LogEvents.WEBHOOK_RECEIVED,
            "webhook_secret": secret_value,
            "x_api_key": api_key_value,
            "x_leadrelay_signature": sig_hex,
            "authorization": bearer_value,
            "email": pii_email,
            "lead_message": raw_msg,
            "raw_body": '{"secret":"payload"}',
            "nested": {
                "api_key": api_key_value,
                "email": pii_email,
            },
            "note": (
                f"x-api-key={api_key_value} "
                f"X-LeadRelay-Signature: {sig_hex} "
                f"postgresql+asyncpg://leadrelay_app:{dsn_pw}@postgres:5432/leadrelay "
                f"user={pii_email}"
            ),
        },
    )

    try:
        raise ValueError(
            f"Upstream rejected {bearer_value} for {pii_email} sig={sig_hex}"
        )
    except ValueError:
        log_event(
            logger,
            logging.ERROR,
            LogEvents.DISPATCH_FAILED,
            exc_info=True,
        )

    output = capture_json_stdout.getvalue()
    lines = [line for line in output.splitlines() if line.strip()]
    assert len(lines) == 2

    for forbidden in (
        secret_value,
        api_key_value,
        bearer_value,
        sig_hex,
        pii_email,
        raw_msg,
        dsn_pw,
        '"secret":"payload"',
    ):
        assert forbidden not in output, f"Sensitive value leaked in logs: {forbidden!r}"

    rec1 = json.loads(lines[0])
    assert rec1["webhook_secret"] == "[REDACTED]"
    assert rec1["x_api_key"] == "[REDACTED]"
    assert rec1["x_leadrelay_signature"] == "[REDACTED]"
    assert rec1["email"] == "[REDACTED]"
    assert rec1["nested"]["api_key"] == "[REDACTED]"
    assert rec1["nested"]["email"] == "[REDACTED]"


@pytest.mark.unit
def test_celery_task_contextvars_bound_and_cleared_across_consecutive_tasks(
    capture_json_stdout: io.StringIO,
) -> None:
    """Unit test: Celery prerun/postrun hooks isolate correlation_id, tenant_id, lead_id across tasks."""
    observed: list[dict[str, str | None]] = []

    @celery_app.task(
        name="tests.unit.probe_ctx_task",
        base=TenantTask,
        bind=True,
    )
    def _probe_task(
        self: TenantTask,
        tenant_id: str,
        lead_id: str | None = None,
        correlation_id: str | None = None,
        fail: bool = False,
    ) -> str:
        log = logging.getLogger("tests.unit.celery_probe")
        log_event(log, logging.INFO, LogEvents.QUALIFICATION_STARTED)
        observed.append(
            {
                "correlation_id": get_correlation_id(),
                "tenant_id": get_tenant_id(),
                "lead_id": get_lead_id(),
            }
        )
        if fail:
            raise RuntimeError("simulated task failure")
        return "ok"

    tid_1 = str(uuid.uuid4())
    lid_1 = str(uuid.uuid4())
    corr_1 = "unit-corr-task-1"
    tid_2 = str(uuid.uuid4())
    corr_2 = "unit-corr-task-2"

    res1 = _probe_task.apply(
        kwargs={"tenant_id": tid_1, "lead_id": lid_1, "correlation_id": corr_1}
    ).get()
    assert res1 == "ok"

    # Must be cleared immediately once Task 1 postrun completes.
    assert get_correlation_id() is None
    assert get_tenant_id() is None
    assert get_lead_id() is None

    # Task 2 without lead_id (even after a failing Task 1b) must NEVER inherit lead_1/tenant_1.
    with pytest.raises(RuntimeError, match="simulated task failure"):
        _probe_task.apply(
            kwargs={
                "tenant_id": tid_1,
                "lead_id": lid_1,
                "correlation_id": "unit-corr-fail",
                "fail": True,
            },
            throw=True,
        ).get()

    assert get_correlation_id() is None
    assert get_tenant_id() is None
    assert get_lead_id() is None

    res2 = _probe_task.apply(
        kwargs={"tenant_id": tid_2, "correlation_id": corr_2}
    ).get()
    assert res2 == "ok"

    assert observed[0] == {
        "correlation_id": corr_1,
        "tenant_id": tid_1,
        "lead_id": lid_1,
    }
    assert observed[2] == {
        "correlation_id": corr_2,
        "tenant_id": tid_2,
        "lead_id": None,
    }

    # Even outside tasks, postrun clearing guarantees zero bleed.
    log_event(logging.getLogger("tests.unit.after"), logging.INFO, LogEvents.APPLICATION_LOG)
    lines = [json.loads(line) for line in capture_json_stdout.getvalue().splitlines() if line.strip()]
    task2_logs = [entry for entry in lines if entry.get("correlation_id") == corr_2]
    assert task2_logs
    assert all("lead_id" not in entry for entry in task2_logs)
    assert all(entry.get("tenant_id") == tid_2 for entry in task2_logs)
    final_entry = lines[-1]
    assert final_entry["correlation_id"] is None
    assert "tenant_id" not in final_entry
    assert "lead_id" not in final_entry


@pytest.mark.unit
async def test_api_middleware_propagates_correlation_header_and_logs_json_http_request(
    capture_json_stdout: io.StringIO,
) -> None:
    """Unit test: HTTP middleware binds correlation_id, echoes X-Correlation-ID, emits http_request JSON, and clears context."""
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://testserver",
    ) as client:
        resp_explicit = await client.get(
            "/health",
            headers={"X-Correlation-ID": "middleware-corr-001"},
        )
        resp_generated = await client.get("/health")
        resp_missing_route = await client.get("/does-not-exist?secret=sk-test123456")

    assert resp_explicit.status_code == 200
    assert resp_explicit.headers["X-Correlation-ID"] == "middleware-corr-001"
    assert resp_generated.status_code == 200
    generated_id = resp_generated.headers["X-Correlation-ID"]
    uuid.UUID(generated_id)
    assert generated_id != "middleware-corr-001"
    assert resp_missing_route.status_code == 404
    assert "X-Correlation-ID" in resp_missing_route.headers

    # Context must be clean after request completion.
    assert get_correlation_id() is None
    assert get_tenant_id() is None
    assert get_lead_id() is None

    output = capture_json_stdout.getvalue()
    assert "sk-test123456" not in output

    http_events = [
        json.loads(line)
        for line in output.splitlines()
        if line.strip() and json.loads(line).get("event") == LogEvents.HTTP_REQUEST
    ]
    assert len(http_events) == 3
    assert http_events[0]["correlation_id"] == "middleware-corr-001"
    assert http_events[0]["method"] == "GET"
    assert http_events[0]["path"] == "/health"
    assert http_events[0]["status_code"] == 200
    assert isinstance(http_events[0]["duration_ms"], (int, float))
    assert "?" not in http_events[2]["path"]


@pytest.mark.unit
def test_event_catalogue_and_static_logger_hygiene() -> None:
    """Static verification: all LogEvents are snake_case and app logger calls use structured events without interpolation."""
    for event_name in ALL_LOG_EVENTS:
        assert _SNAKE_CASE_RE.fullmatch(event_name), f"Invalid event name: {event_name!r}"

    expected_required_events = {
        "http_request",
        "webhook_received",
        "signature_rejected",
        "lead_ingested",
        "duplicate_ignored",
        "idempotency_conflict",
        "enqueue_failed",
        "qualification_started",
        "llm_retry_scheduled",
        "schema_correction_attempted",
        "qualification_succeeded",
        "qualification_failed_permanent",
        "outbox_created",
        "dispatch_claimed",
        "dispatch_attempt",
        "dispatch_succeeded",
        "dispatch_retry_scheduled",
        "dispatch_failed",
        "stale_claim_discarded",
        "replay_requested",
        "reconcile_sweep",
        "orphan_repaired",
        "readiness_check_failed",
    }
    missing = expected_required_events - ALL_LOG_EVENTS
    assert not missing, f"Missing required event constants: {missing}"

    app_dir = Path(__file__).resolve().parents[2] / "app"
    violations: list[str] = []

    for py_file in sorted(app_dir.rglob("*.py")):
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            func = node.func
            if isinstance(func, ast.Attribute) and (
                isinstance(func.value, ast.Name)
                and func.value.id in {"logger", "_http_logger"}
                and func.attr in {"debug", "info", "warning", "error", "critical", "exception"}
            ):
                if py_file.name == "logging.py":
                    continue
                violations.append(
                    f"{py_file}:{node.lineno} direct {func.value.id}.{func.attr}() outside log_event()"
                )
            elif isinstance(func, ast.Name) and func.id == "log_event":
                if len(node.args) < 3 or isinstance(node.args[2], ast.JoinedStr):
                    violations.append(
                        f"{py_file}:{node.lineno} log_event() missing constant event arg"
                    )
                for kw in node.keywords:
                    if isinstance(kw.value, ast.JoinedStr):
                        violations.append(
                            f"{py_file}:{node.lineno} f-string passed to log_event field {kw.arg!r}"
                        )
                    if kw.arg and kw.arg.lower() in {
                        "webhook_secret",
                        "signature",
                        "api_key",
                        "raw_body",
                        "email",
                        "message",
                    }:
                        violations.append(
                            f"{py_file}:{node.lineno} forbidden sensitive field {kw.arg!r} in log_event"
                        )

    assert not violations, "Logger hygiene violations:\n" + "\n".join(violations)
