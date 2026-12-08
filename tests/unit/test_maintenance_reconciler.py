import logging
import uuid
from contextlib import asynccontextmanager
from typing import Any

import pytest

from app.tasks import maintenance


class _FakeResult:
    def __init__(self, *, scalar: Any = None, rows: list[dict[str, Any]] | None = None) -> None:
        self._scalar = scalar
        self._rows = rows or []

    def scalar_one_or_none(self) -> Any:
        return self._scalar

    def mappings(self) -> "_FakeResult":
        return self

    def all(self) -> list[dict[str, Any]]:
        return list(self._rows)


class _FakeSession:
    def __init__(self, rows: list[dict[str, Any]], events: list[str]) -> None:
        self._rows = rows
        self._events = events
        self.sql_calls: list[tuple[str, dict[str, Any] | None]] = []

    async def execute(self, statement: Any, params: dict[str, Any] | None = None) -> _FakeResult:
        sql_text = str(statement)
        self.sql_calls.append((sql_text, params))
        if "current_setting" in sql_text:
            return _FakeResult(scalar="")
        if "fn_discover_stale_work" in sql_text:
            return _FakeResult(rows=self._rows)
        raise AssertionError(f"Unexpected SQL in reconcile unit test: {sql_text}")


@pytest.mark.unit
def test_reconcile_routes_qualify_and_dispatch_after_closing_db_session(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Unit test: candidate routing, DB session close before publish, and correlation propagation."""
    events: list[str] = []
    tenant_a = str(uuid.uuid4())
    tenant_b = str(uuid.uuid4())
    lead_ingested = str(uuid.uuid4())
    lead_scored = str(uuid.uuid4())
    outbox_pending = str(uuid.uuid4())
    outbox_inflight = str(uuid.uuid4())

    rows = [
        {"tenant_id": tenant_a, "entity_id": lead_ingested, "kind": "stale_ingested"},
        {"tenant_id": tenant_b, "entity_id": lead_scored, "kind": "orphaned_scored"},
        {"tenant_id": tenant_a, "entity_id": outbox_pending, "kind": "due_pending"},
        {"tenant_id": tenant_b, "entity_id": outbox_inflight, "kind": "expired_in_flight"},
    ]
    fake_session = _FakeSession(rows, events)

    class _DummyEngine:
        async def dispose(self) -> None:
            events.append("engine_disposed")

    @asynccontextmanager
    async def _fake_system_session(*, session_factory: Any = None):
        events.append("db_entered")
        try:
            yield fake_session
        finally:
            events.append("db_exited")

    monkeypatch.setattr("app.tasks.base.create_runtime_engine", lambda **_: _DummyEngine())
    monkeypatch.setattr("app.tasks.base.create_session_factory", lambda engine: object())
    monkeypatch.setattr("app.tasks.base.system_session", _fake_system_session)

    qualify_calls: list[dict[str, Any]] = []
    dispatch_calls: list[dict[str, Any]] = []

    def _fake_qualify_apply_async(**kwargs: Any) -> None:
        events.append("publish_qualify")
        qualify_calls.append(kwargs)

    def _fake_dispatch_apply_async(**kwargs: Any) -> None:
        events.append("publish_dispatch")
        dispatch_calls.append(kwargs)

    monkeypatch.setattr(maintenance.qualify_lead, "apply_async", _fake_qualify_apply_async)
    monkeypatch.setattr(
        maintenance.dispatch_outbox_event, "apply_async", _fake_dispatch_apply_async
    )

    result = maintenance.reconcile_stale_work.apply(
        headers={"x_correlation_id": "corr-reconcile-sweep-1"}
    ).get()

    assert result["status"] == "ok"
    assert result["discovered"] == 4
    assert result["candidates"] == 4
    assert result["enqueued_qualify"] == 2
    assert result["enqueued_dispatch"] == 2
    assert result["publish_errors"] == 0
    assert result["observed_tenant_id"] == ""
    assert result["correlation_id"] == "corr-reconcile-sweep-1"

    # DB session closed & engine disposed strictly before publishing any Celery message
    first_publish_idx = next(
        idx for idx, item in enumerate(events) if item.startswith("publish_")
    )
    assert events.index("db_exited") < first_publish_idx
    assert events.index("engine_disposed") < first_publish_idx

    assert qualify_calls == [
        {
            "kwargs": {
                "tenant_id": tenant_a,
                "lead_id": lead_ingested,
                "correlation_id": "corr-reconcile-sweep-1",
            },
            "queue": "qualification",
            "serializer": "json",
            "headers": {"x_correlation_id": "corr-reconcile-sweep-1"},
            "ignore_result": True,
        },
        {
            "kwargs": {
                "tenant_id": tenant_b,
                "lead_id": lead_scored,
                "correlation_id": "corr-reconcile-sweep-1",
            },
            "queue": "qualification",
            "serializer": "json",
            "headers": {"x_correlation_id": "corr-reconcile-sweep-1"},
            "ignore_result": True,
        },
    ]
    assert dispatch_calls == [
        {
            "kwargs": {
                "tenant_id": tenant_a,
                "outbox_event_id": outbox_pending,
                "correlation_id": "corr-reconcile-sweep-1",
            },
            "queue": "dispatch",
            "serializer": "json",
            "headers": {"x_correlation_id": "corr-reconcile-sweep-1"},
            "ignore_result": True,
        },
        {
            "kwargs": {
                "tenant_id": tenant_b,
                "outbox_event_id": outbox_inflight,
                "correlation_id": "corr-reconcile-sweep-1",
            },
            "queue": "dispatch",
            "serializer": "json",
            "headers": {"x_correlation_id": "corr-reconcile-sweep-1"},
            "ignore_result": True,
        },
    ]

    _, discover_params = fake_session.sql_calls[1]
    assert discover_params is not None
    assert discover_params["batch_limit"] > 0
    assert discover_params["ingested_before"] < discover_params["now"]
    assert discover_params["pending_before"] < discover_params["now"]


@pytest.mark.unit
def test_reconcile_generates_uuid4_correlation_id_when_missing_or_invalid(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Unit test: missing/invalid correlation header generates a valid UUIDv4 propagated to children."""
    tenant_id = str(uuid.uuid4())
    lead_id = str(uuid.uuid4())
    monkeypatch.setattr(
        maintenance.reconcile_stale_work,
        "run_in_system_session",
        lambda _fn: ("", [maintenance._StaleCandidate(tenant_id, lead_id, "stale_ingested")]),
    )
    published: list[dict[str, Any]] = []
    monkeypatch.setattr(
        maintenance.qualify_lead, "apply_async", lambda **kw: published.append(kw)
    )

    result = maintenance.reconcile_stale_work.apply(
        headers={"x_correlation_id": "invalid\nheader value!"}
    ).get()

    corr = result["correlation_id"]
    assert uuid.UUID(corr).version == 4
    assert len(published) == 1
    assert published[0]["kwargs"]["correlation_id"] == corr
    assert published[0]["headers"]["x_correlation_id"] == corr


@pytest.mark.unit
def test_reconcile_resilient_to_partial_broker_failures_and_unknown_kinds(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Unit test: broker errors on individual items log safely and never abort the remaining sweep."""
    caplog.set_level(logging.WARNING)
    candidates = [
        maintenance._StaleCandidate(str(uuid.uuid4()), str(uuid.uuid4()), "stale_ingested"),
        maintenance._StaleCandidate(str(uuid.uuid4()), str(uuid.uuid4()), "due_pending"),
        maintenance._StaleCandidate(str(uuid.uuid4()), str(uuid.uuid4()), "unknown_future_kind"),
        maintenance._StaleCandidate(str(uuid.uuid4()), str(uuid.uuid4()), "expired_in_flight"),
    ]
    monkeypatch.setattr(
        maintenance.reconcile_stale_work,
        "run_in_system_session",
        lambda _fn: ("", candidates),
    )

    qualify_ok: list[str] = []
    dispatch_ok: list[str] = []

    def _ok_qualify(**kw: Any) -> None:
        qualify_ok.append(kw["kwargs"]["lead_id"])

    def _flaky_dispatch(**kw: Any) -> None:
        oid = kw["kwargs"]["outbox_event_id"]
        if oid == candidates[1].entity_id:
            raise ConnectionError("Redis temporary publish blip")
        dispatch_ok.append(oid)

    monkeypatch.setattr(maintenance.qualify_lead, "apply_async", _ok_qualify)
    monkeypatch.setattr(maintenance.dispatch_outbox_event, "apply_async", _flaky_dispatch)

    result = maintenance.reconcile_stale_work.apply().get()

    assert result["status"] == "ok"
    assert result["discovered"] == 4
    assert result["candidates"] == 4
    assert result["enqueued_qualify"] == 1
    assert result["enqueued_dispatch"] == 1
    assert result["publish_errors"] == 2
    assert qualify_ok == [candidates[0].entity_id]
    assert dispatch_ok == [candidates[3].entity_id]
    assert "reconcile_publish_failed" in caplog.text
    assert any(
        getattr(rec, "event", None) == "reconcile_publish_failed"
        and getattr(rec, "error_class", None) == "ConnectionError"
        for rec in caplog.records
    )
