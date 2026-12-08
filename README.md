# LeadRelay

**LeadRelay** is an asynchronous, multi-tenant webhook ingestion, structured LLM lead qualification, and transactional outbox CRM delivery service built with **FastAPI**, **PostgreSQL 15** (Async SQLAlchemy 2.0, Alembic, and Row-Level Security), **Redis 7**, and **Celery + Beat**.

---

## Problem Statement

Inbound B2B lead webhooks arrive from multiple tenants over untrusted networks and must be acknowledged quickly without coupling HTTP response latency or availability to downstream LLM inference or slow/flaky tenant CRM endpoints. At the same time, multi-tenant platforms cannot rely solely on application-layer `WHERE tenant_id = ...` clauses to prevent cross-tenant data leaks, nor can they afford silent lead loss when a broker, worker, or downstream webhook crashes mid-flight.

LeadRelay solves this by combining:
- Constant-time raw-body HMAC authentication and atomic `ON CONFLICT` idempotency at the HTTP edge
- Database-enforced tenant isolation via a two-role PostgreSQL RLS architecture
- Out-of-transaction LLM qualification and CRM delivery orchestrated through short leases, a transactional outbox, and a periodic Celery Beat reconciler

---

## Architecture Overview

```text
Webhook Sender
  │  POST /v1/webhooks/{tenant_slug}/leads
  │  X-LeadRelay-Signature (hex HMAC-SHA256)
  ▼
┌────────────────────────────────────────────────────────────────────┐
│ api (FastAPI + Uvicorn, DB role: leadrelay_app)                    │
│  • SECURITY DEFINER tenant lookup + constant-time HMAC verify      │
│  • set_config('app.current_tenant_id', ..., true) + ON CONFLICT    │
│  • Non-blocking Celery publish post-commit (202 new / 200 dup)     │
│  • X-API-Key tenant read & outbox replay API (/v1/leads*)          │
│  • /health (liveness) & /health/ready (bounded off-loop probes)    │
└──────────────────┬─────────────────────────────┬───────────────────┘
                   │ asyncpg (RLS)               │ Redis queues
                   ▼                             ▼
┌─────────────────────────────────┐  ┌───────────────────────────────┐
│ postgres (PostgreSQL 15)        │  │ redis (Redis 7 broker)        │
│  • leadrelay_owner (migrate)    │  │  • qualification              │
│  • leadrelay_app (runtime,      │  │  • dispatch                   │
│    NOSUPERUSER, NOBYPASSRLS)    │  │  • maintenance                │
└──────────────────┬──────────────┘  └──────────────┬────────────────┘
                   ▲                                │
┌──────────────────┴──────────────┐  ┌──────────────▼────────────────┐
│ migrate (one-shot Alembic)      │  │ worker (Celery, concurrency=2)│
└─────────────────────────────────┘  │  • qualify_lead               │
                                     │  • dispatch_outbox_event      │
┌─────────────────────────────────┐  │  • reconcile_stale_work       │
│ beat (Celery Beat, 15s tick)    │─▶└──────────────┬────────────────┘
│  • triggers reconcile_stale_work│                 │ HTTP (no open DB tx)
└─────────────────────────────────┘                 ▼
                                     ┌───────────────────────────────┐
                                     │ mock_upstreams (port 8001)    │
                                     │  • /mock-llm/qualify          │
                                     │  • /mock-crm/leads            │
                                     └───────────────────────────────┘
```

For full table schemas, state machines, lease/timeout equations, and crash-point guarantees, see [ARCHITECTURE.md](ARCHITECTURE.md).

---

## Core Engineering Decisions

- **Two-Role PostgreSQL RLS (`set_config` / `SET LOCAL`):**
  - Migrations run once as `leadrelay_owner` via the one-shot `migrate` container (`alembic upgrade head`; zero `Base.metadata.create_all()`).
  - Runtime services (`api`, `worker`, `beat`) connect strictly as `leadrelay_app` (`NOSUPERUSER`, `NOBYPASSRLS`, non-owner) with column-restricted `SELECT` on `tenants` (excluding `webhook_secret` and `api_key_hash`).
  - All seven tenant tables enforce `ENABLE ROW LEVEL SECURITY` keyed on transaction-local `NULLIF(pg_catalog.current_setting('app.current_tenant_id', true), '')::uuid`, paired with composite `(id, tenant_id)` foreign keys. Pre-auth lookups and Beat stale-work discovery execute only through three `SECURITY DEFINER` functions with pinned `search_path`.
- **Atomic `ON CONFLICT` Webhook Idempotency:**
  - `POST /v1/webhooks/{tenant_slug}/leads` verifies `X-LeadRelay-Signature` over raw request bytes using `hmac.compare_digest` (performing a dummy compare on unknown/inactive tenants so all rejections return identical `401 Unauthorized`), then runs an atomic single-round-trip `INSERT INTO leads (...) ON CONFLICT DO NOTHING RETURNING id` covering both `(tenant_id, external_lead_id)` and partial unique `(tenant_id, idempotency_key)`. Insert winners enqueue `qualify_lead` post-commit (`202 Accepted`); duplicates perform an RLS-scoped lookup (`200 OK`, or `409 Conflict` when an `X-Idempotency-Key` is reused with a different `external_lead_id`).
- **Transactional Outbox with Deterministic `X-Delivery-ID` and Monotonic `attempt_floor` Replay:**
  - Qualification commits `qualification_results`, an `outbox_events` row (`PENDING`, deterministic UUIDv5 `delivery_id`), and `leads.status = 'DISPATCH_PENDING'` inside one atomic transaction (T3).
  - `dispatch_outbox_event` claims a short lease (`FOR UPDATE SKIP LOCKED`), closes the DB session before making the SSRF-validated outbound CRM `POST` (`X-Delivery-ID`, `Idempotency-Key`, `X-Correlation-ID`), and treats CRM `409 {"error": "duplicate_delivery_detected"}` as `DELIVERED`.
  - Every attempt writes an append-only `delivery_attempts` record (`UNIQUE (outbox_event_id, attempt_number)`). `POST /v1/leads/{lead_id}/replay` preserves `delivery_id` and monotonic `attempt_count` while advancing `attempt_floor = attempt_count` so retry budgets reset cleanly without colliding on attempt history.
- **Lease-Based Celery Recovery & Beat Reconciler:**
  - Strict timeout ordering (`HTTP total < soft limit < hard limit < DB lease < broker visibility_timeout`) ensures leases expire cleanly after worker crashes.
  - Guarded updates (`WHERE status = 'IN_FLIGHT' AND claimed_by = :token`) cause stalled workers finishing after lease reclamation to discard their HTTP results (`stale_claim_discarded`) instead of clobbering newer state.
  - `reconcile_stale_work` runs periodically via Celery Beat, calls `fn_discover_stale_work` oldest-first, closes the system session, and re-enqueues `stale_ingested`, `orphaned_scored`, `due_pending`, and `expired_in_flight` work.
- **Bounded Off-Loop `/health/ready` Dependency Checks:**
  - `/health` stays a cheap process-only liveness probe (`{"status": "booted"}`).
  - `/health/ready` runs PostgreSQL (`SELECT 1` as `leadrelay_app`), Redis (`PING`), and Celery worker inspection (`control.inspect` ping + `active_queues()` inside `ThreadPoolExecutor` so blocking broadcasts never stall the ASGI event loop) concurrently under `READINESS_OVERALL_TIMEOUT_SECONDS = 3.0`, returning `200` only when all queues (`qualification`, `dispatch`, `maintenance`) are covered and `503` with sanitized error classes otherwise.

---

## Key Design Tradeoffs & Honest Known Limitations

- **Plaintext `tenants.webhook_secret` in PostgreSQL:** Required for server-side raw-body HMAC verification in local/self-hosted setups; production deployments should wrap secrets with KMS envelope encryption or an external secrets manager.
- **Shared runtime role (`leadrelay_app`) for `api` and `worker`:** Keeps local configuration simple, though splitting API and worker roles in production prevents `api` from holding `EXECUTE` on `fn_discover_stale_work`.
- **Reclaimed leases consume retry budget:** Incrementing `attempt_count` during T4 claim prevents duplicate attempt numbers on `delivery_attempts`, which means repeated mid-HTTP worker crashes can move an outbox row to `FAILED` until an operator triggers `/replay`.
- **Test-only owner DSN on `api` in Compose:** `api` receives `TEST_DATABASE_OWNER_URL` in `docker-compose.yml` solely so `docker compose exec -T api pytest -v` can seed and clean up integration fixtures; `worker` and `beat` receive zero owner credentials.
- **In-memory `mock_upstreams` telemetry & offline `openai_compatible` testing:** `mock_upstreams` resets counters on container restart, and `LLM_PROVIDER=openai_compatible` is verified against `httpx.MockTransport` unit fakes rather than a live third-party LLM endpoint.
- **Chunked bodies & pattern-based log redaction:** Requests omitting `Content-Length` (`Transfer-Encoding: chunked`) are buffered by `request.body()` before `WEBHOOK_MAX_BODY_BYTES` rejects them (`413`), and `RedactingFilter` scrubs known secret keys/regexes rather than arbitrary unlabelled strings.

---

## Service Topology

| Service | Runtime | Port | Role |
|---|---|---|---|
| `postgres` | `postgres:15-alpine` | `5432` | System of record with RLS + `leadrelay_owner` / `leadrelay_app` roles |
| `redis` | `redis:7-alpine` | `6379` | Celery broker (`qualification`, `dispatch`, `maintenance`) + result backend |
| `mock_upstreams` | FastAPI + Uvicorn | `8001` | Deterministic mock LLM (`/mock-llm/qualify`) and mock CRM (`/mock-crm/leads`) |
| `migrate` | One-shot Alembic | — | Runs `alembic upgrade head` as `leadrelay_owner` and exits `0` |
| `api` | FastAPI + Uvicorn | `8000` | Authenticated webhook ingress & tenant lead read/replay API (`leadrelay_app`) |
| `worker` | Celery (`concurrency=2`) | — | Executes `qualify_lead`, `dispatch_outbox_event`, `reconcile_stale_work` (`leadrelay_app`) |
| `beat` | Celery Beat | — | Emits `reconcile_stale_work` every `RECONCILE_INTERVAL_SECONDS` (15s) |

---

## Quickstart

```bash
# 1. Copy local offline configuration
cp .env.example .env

# 2. Build images, run migrations, and wait for all services to become healthy
docker compose up --build -d

# 3. Verify container health
docker compose ps -a

# 4. Seed local synthetic tenants (idempotent: tenant-a, tenant-b)
docker compose run --rm --no-deps migrate python -m scripts.seed_tenants
```

### Sample Webhook & Lead Inspection (`curl`)

```bash
BODY='{"external_lead_id":"demo-lead-001","name":"Ada Lovelace","company":"Analytical Engines","email":"ada@example.com","message":"Requesting enterprise onboarding TRIGGER_HOT"}'
SIG=$(printf '%s' "$BODY" | openssl dgst -sha256 -hmac 'local-dev-only-webhook-secret-tenant-a' | awk '{print $NF}')

# 1. Ingest signed webhook (returns 202 on first ingest, 200 on duplicate)
CREATE_RESP=$(curl -sS -X POST http://localhost:8000/v1/webhooks/tenant-a/leads \
  -H 'Content-Type: application/json' \
  -H "X-LeadRelay-Signature: $SIG" \
  -H 'X-Idempotency-Key: demo-idem-001' \
  -d "$BODY")
echo "$CREATE_RESP"

# 2. Inspect lead status, qualification score/tier, and outbox delivery attempts
LEAD_ID=$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["lead_id"])' "$CREATE_RESP")
curl -sS -H 'X-API-Key: local-dev-only-api-key-tenant-a' \
  "http://localhost:8000/v1/leads/$LEAD_ID"

# 3. List leads with keyset pagination or replay a failed outbox delivery
curl -sS -H 'X-API-Key: local-dev-only-api-key-tenant-a' \
  'http://localhost:8000/v1/leads?limit=20'
```

---

## Measured Local Webhook Latency

Measured with `docker compose exec -T api python -m app.scripts.benchmark_webhook` (12 CPU, 7.47 GiB RAM, WSL2 Linux 6.18, Python 3.11.18, single Uvicorn process, SQLAlchemy `AsyncAdaptedQueuePool` with `pool_size=5, max_overflow=10`):

- **Sequential (`n=100` signed webhooks after warmup):** `p50=16.76 ms`, `p95=19.55 ms`, `p99=22.38 ms`, `max=22.85 ms`, `wall=1696.04 ms`
- **Concurrent burst (`n=50` parallel signed webhooks via `asyncio.gather`):** `p50=962.23 ms`, `p95=1062.28 ms`, `p99=1089.33 ms`, `max=1089.33 ms`, `wall=1135.82 ms`

Concurrent burst latency rises sharply compared to sequential requests because all 50 requests share a single Uvicorn event loop, contend on the `pool_size=5, max_overflow=10` PostgreSQL connection pool for RLS-scoped insert transactions, and perform 50 parallel Redis/Celery task publishes and JSON log writes while background workers compete for database connections.

---

## Running Tests

The repository includes **227** automated tests (`143 unit`, `84 integration` — where `38 docker` and `7 harness` are subsets of `integration`):

```bash
# Run the complete suite inside the running api container
docker compose exec -T api pytest -v

# Run by marker
docker compose exec -T api pytest -m unit -v
docker compose exec -T api pytest -m integration -v
docker compose exec -T api pytest -m docker -v
docker compose exec -T api pytest -m harness -v
```
