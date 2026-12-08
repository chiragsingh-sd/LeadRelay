# LeadRelay Architecture

LeadRelay is an asynchronous, multi-tenant lead ingestion, AI qualification, and transactional outbox CRM delivery service built on FastAPI, PostgreSQL 15 (Async SQLAlchemy 2.0, Alembic, and Row-Level Security), Redis 7, and Celery + Beat.

---

## 1. System Architecture

```text
External Webhook Sender
  |  POST /v1/webhooks/{tenant_slug}/leads
  |  Headers: X-LeadRelay-Signature (hex HMAC-SHA256), X-Idempotency-Key?, X-Correlation-ID?
  v
+-----------------------------------------------------------------------------------+
| api (FastAPI + Uvicorn, role=leadrelay_app)                                       |
|  1. Resolve tenant_slug via narrow SECURITY DEFINER fn (unknown -> dummy compare) |
|  2. Verify HMAC-SHA256 on RAW request bytes (constant-time -> 401 on mismatch)    |
|  3. Parse/validate JSON via Pydantic (bounded payload)                            |
|  4. Open tenant-scoped tx: set_config('app.current_tenant_id', :tid, true)        |
|     INSERT INTO leads ... ON CONFLICT DO NOTHING RETURNING id                     |
|     (if no row: SELECT id, external_lead_id under RLS -> 409 if ext mismatch,     |
|      else 200 duplicate)                                                          |
|  5. COMMIT -> only insert winner enqueues {tenant_id, lead_id, correlation_id}    |
|     to Redis in bounded executor (non-blocking); return 202 (new) / 200 (dup)     |
|                                                                                   |
|  Tenant API (X-API-Key -> SHA-256 -> SECURITY DEFINER fn -> RLS session):         |
|   - GET  /v1/leads (keyset paginated, status & tier filters)                      |
|   - GET  /v1/leads/{lead_id} (422 malformed UUID; 404 not found / cross-tenant)   |
|   - POST /v1/leads/{lead_id}/replay (409 if no FAILED outbox; else reset->PENDING)|
|  Health: GET /health (liveness), GET /health/ready (postgres + redis + worker)    |
+--------------------+------------------------------------------+-------------------+
                     | async DB (leadrelay_app)                 | Celery publish
                     v                                          v
+-----------------------------------------+      +----------------------------------+
| postgres (PostgreSQL 15)                |      | redis (Redis 7 broker)           |
|  - RLS enabled on all 7 tenant tables   |      |  - Queues:                       |
|  - Owner role: leadrelay_owner          |      |      * qualification             |
|  - Runtime role: leadrelay_app          |      |      * dispatch                  |
|    (NOSUPERUSER, NOBYPASSRLS, non-owner)|      |      * maintenance               |
+--------------------+--------------------+      +----------------+-----------------+
                     ^                                          |
                     | (one-shot startup:                       | consume (acks_late=True,
                     |  alembic upgrade head                    | JSON-only, prefetch=1)
                     |  as owner `leadrelay_owner`)             v
+--------------------+--------------------+      +----------------------------------+
| migrate (Alembic one-shot)              |      | worker (Celery, leadrelay_app)   |
+-----------------------------------------+      |  - qualify_lead:                 |
                                                 |     T2 claim -> LLM (no tx open) |
+-----------------------------------------+      |     -> T3 atomic score+outbox tx |
| beat (Celery Beat, single instance)     |      |  - dispatch_outbox_event:        |
|  - Every 15s -> maintenance queue:      |----->|     T4 SKIP LOCKED lease claim   |
|    reconcile_stale_work                 |      |     -> CRM HTTP POST (no tx open)|
|    (SECURITY DEFINER batch discovery -> |      |     -> T5 record attempt+outcome |
|     per-tenant re-enqueue)              |      +--------+----------------+--------+
+-----------------------------------------+               |                |
                                                          v                v
                                                 +----------------------------------+
                                                 | mock_upstreams (port 8001)       |
                                                 |  - POST /mock-llm/qualify        |
                                                 |    (+ /stats, /reset; or OpenAI) |
                                                 |  - POST /mock-crm/leads          |
                                                 |    (+ /stats, /deliveries, /reset|
                                                 |     X-Delivery-ID, X-Correlation)|
                                                 +----------------------------------+
```

---

## 2. Services and Responsibilities

| Service | Runtime / Role | Primary Responsibilities | Isolation & Safety Boundaries |
|---|---|---|---|
| **`api`** | FastAPI + Uvicorn (`leadrelay_app` DB role) | Serves webhook ingestion, tenant-authenticated lead read/replay endpoints, shallow `/health`, and deep `/health/ready`. Enforces raw-body HMAC verification, `ON CONFLICT` idempotency, non-blocking Celery publish after commit, and `X-Correlation-ID` propagation. | Never waits on LLM or CRM. Cannot obtain a tenant DB session without authenticating and setting transaction-local `app.current_tenant_id`. |
| **`worker`** | Celery worker (`leadrelay_app` DB role; async engine with `asyncio.run` + `NullPool` per task) | Executes `qualify_lead` (`qualification` queue), `dispatch_outbox_event` (`dispatch` queue), and `reconcile_stale_work` (`maintenance` queue). Re-establishes transaction-local tenant context per task DB step; performs all LLM and CRM HTTP calls **outside** DB transactions. `dispatch_outbox_event` reads `tenants.crm_webhook_url` live from `tenants`; if `NULL`, marks outbox `FAILED` (`last_error='no_crm_url'`) and lead `DISPATCH_FAILED` without an HTTP call. | `acks_late=True`, `reject_on_worker_lost=True`, `worker_prefetch_multiplier=1`, JSON-only serializer, explicit timeout/lease ordering (`hard_limit < lease_seconds < visibility_timeout`). |
| **`beat`** | Celery Beat (single instance) | Emits periodic `reconcile_stale_work` ticks onto the `maintenance` queue on a configurable interval. Recovers stale `INGESTED` (within `qualify_attempts` cap), due `PENDING`, expired `IN_FLIGHT`, and orphaned `SCORED` leads. | Holds no DB credentials for bypassing RLS; discovery runs inside `worker` via an audited `SECURITY DEFINER` function. |
| **`migrate`** | One-shot container (`leadrelay_owner` DB role) | Runs `alembic upgrade head` against `postgres` before `api`, `worker`, and `beat` start (`depends_on` healthy/completed). | Only runtime component allowed DDL/owner credentials; exits after migrations complete. No `Base.metadata.create_all()` anywhere in app startup. |
| **`postgres`** | PostgreSQL 15 (`postgres:15-alpine`) | System of record for tenants, leads, notes, qualification results, outbox events, delivery attempts, and qualification dead letters. Enforces schema constraints, composite tenant FKs, RLS policies, and narrow `SECURITY DEFINER` cross-tenant functions. | Initialized with two roles (`leadrelay_owner` owner and `leadrelay_app` restricted runtime). |
| **`redis`** | Redis 7 (`redis:7-alpine`) | Celery broker for `qualification`, `dispatch`, and `maintenance` queues and worker ping for `/health/ready`. | `visibility_timeout` configured longer than longest task hard limit + max retry countdown; JSON payloads only (IDs + `tenant_id` + `correlation_id`, never secrets or raw lead bodies). |
| **`mock_upstreams`** | FastAPI mock container (`port 8001`) | Hosts local `/mock-llm/qualify` (deterministic `HOT`/`WARM`/`COLD`/malformed/schema-invalid/`429`/`503` triggers, opt-in `% N` failure, `/mock-llm/stats`, `/mock-llm/reset`) and `/mock-crm/leads` (tracks synced `delivery_id`s and returns `409 duplicate_delivery_detected` on any repeat of an already-synced `X-Delivery-ID`, captures `X-Correlation-ID`, `/mock-crm/stats`, `/mock-crm/deliveries`, `/mock-crm/reset`). | Local Docker network only; deterministic offline default (`LLM_PROVIDER=mock` with empty `OPENAI_API_KEY`). |

---

## 3. Database Schema

All tenant-owned tables carry `tenant_id UUID NOT NULL`. Parent tables expose composite unique `(id, tenant_id)` constraints so child tables enforce composite foreign keys `(lead_id, tenant_id)` or `(outbox_event_id, tenant_id)`, making cross-tenant foreign-key references impossible at the database level.

**`updated_at` Maintenance:** A shared PostgreSQL trigger function `set_updated_at()` (`BEFORE UPDATE FOR EACH ROW`, setting `NEW.updated_at = clock_timestamp()`) is attached via Alembic migration to `tenants`, `leads`, `qualification_results`, and `outbox_events`. Using a DB trigger ensures `updated_at` is always refreshed on SQL `UPDATE` statements (including guarded core updates and Beat lease reclaims) without relying on ORM `onupdate` hooks.

### 3.1 `tenants`
| Column | Type | Nullability / Default | Constraints / Notes |
|---|---|---|---|
| `id` | `UUID` | `NOT NULL`, default `gen_random_uuid()` | `PRIMARY KEY` (`pk_tenants`) |
| `slug` | `VARCHAR(100)` | `NOT NULL` | `UNIQUE` (`uq_tenants_slug`) |
| `name` | `VARCHAR(255)` | `NOT NULL` | Display / organization name |
| `webhook_secret` | `VARCHAR(255)` | `NOT NULL` | Tenant HMAC-SHA256 signing secret (never logged/returned) |
| `crm_webhook_url` | `VARCHAR(500)` | `NULLABLE` | Optional tenant CRM URL (validated/allowlisted before dispatch) |
| `api_key_hash` | `VARCHAR(64)` | `NOT NULL` | `UNIQUE` (`uq_tenants_api_key_hash`), SHA-256 hex digest of `X-API-Key` |
| `is_active` | `BOOLEAN` | `NOT NULL`, default `true` | Inactive tenants rejected at auth edge (`401`) |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL`, default `now()` | Creation timestamp |
| `updated_at` | `TIMESTAMPTZ` | `NOT NULL`, default `now()` | Last update timestamp |

### 3.2 `leads`
| Column | Type | Nullability / Default | Constraints / Notes |
|---|---|---|---|
| `id` | `UUID` | `NOT NULL`, default `gen_random_uuid()` | `PRIMARY KEY` (`pk_leads`) |
| `tenant_id` | `UUID` | `NOT NULL` | `FK -> tenants(id) ON DELETE CASCADE` |
| `external_lead_id` | `VARCHAR(255)` | `NOT NULL` | Canonical payload ID (or fallback from `X-Idempotency-Key` if absent) |
| `idempotency_key` | `VARCHAR(255)` | `NULLABLE` | Stored from `X-Idempotency-Key` header |
| `name` | `VARCHAR(255)` | `NOT NULL` | Lead contact name |
| `company` | `VARCHAR(255)` | `NOT NULL`, default `''` | Lead company |
| `email` | `VARCHAR(255)` | `NOT NULL` | Lead email |
| `message` | `TEXT` | `NOT NULL`, default `''` | Untrusted inbound lead text (length-bounded in prompts) |
| `source_metadata` | `JSONB` | `NOT NULL`, default `'{}'::jsonb` | Inbound source metadata |
| `raw_payload` | `JSONB` | `NOT NULL`, default `'{}'::jsonb` | Bounded raw webhook JSON persisted for durability |
| `status` | `VARCHAR(32)` | `NOT NULL`, default `'INGESTED'` | `CHECK (status IN ('INGESTED', 'SCORED', 'DISPATCH_PENDING', 'DISPATCHED', 'DISPATCH_FAILED', 'FAILED_PERMANENT'))` |
| `qualify_lease_expires_at` | `TIMESTAMPTZ` | `NULLABLE` | Lease deadline while `qualify_lead` is executing or sleeping in scheduled retry |
| `qualify_attempts` | `INTEGER` | `NOT NULL`, default `0` | `CHECK (qualify_attempts >= 0)` — counts `qualify_lead` claims / Beat re-enqueues; capped at `MAX_QUALIFY_ATTEMPTS` |
| `correlation_id` | `VARCHAR(128)` | `NOT NULL` | Request/trace correlation ID |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL`, default `now()` | Creation timestamp |
| `updated_at` | `TIMESTAMPTZ` | `NOT NULL`, default `now()` | Last update timestamp |

- **Constraints & Indexes:** `uq_leads_tenant_external_id`, partial unique `uq_leads_tenant_idempotency_key` (`WHERE idempotency_key IS NOT NULL`), composite `uq_leads_id_tenant`, `ix_leads_tenant_status_created_id`, `ix_leads_tenant_created_id`, and `ix_leads_status_lease_created`.

### 3.3 `qualification_results`
| Column | Type | Nullability / Default | Constraints / Notes |
|---|---|---|---|
| `id` | `UUID` | `NOT NULL`, default `gen_random_uuid()` | `PRIMARY KEY` (`pk_qualification_results`) |
| `tenant_id` | `UUID` | `NOT NULL` | `FK -> tenants(id) ON DELETE CASCADE` |
| `lead_id` | `UUID` | `NOT NULL` | `UNIQUE` (`uq_qualification_results_lead_id`); composite `FK (lead_id, tenant_id) -> leads(id, tenant_id) ON DELETE CASCADE` |
| `score` | `INTEGER` | `NOT NULL` | `CHECK (score >= 0 AND score <= 100)` |
| `tier` | `VARCHAR(16)` | `NOT NULL` | `CHECK (tier IN ('HOT', 'WARM', 'COLD'))` |
| `intent_category` | `VARCHAR(128)` | `NOT NULL` | `CHECK (char_length(btrim(intent_category)) > 0)` |
| `reasoning` | `TEXT` | `NOT NULL` | `CHECK (char_length(reasoning) <= 250)` |
| `attempts_used` | `INTEGER` | `NOT NULL`, default `1` | `CHECK (attempts_used >= 1)` |
| `model_name` | `VARCHAR(128)` | `NOT NULL` | Model identifier used for qualification |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL`, default `now()` | Creation timestamp |
| `updated_at` | `TIMESTAMPTZ` | `NOT NULL`, default `now()` | Last update timestamp |

### 3.4 `outbox_events`
| Column | Type | Nullability / Default | Constraints / Notes |
|---|---|---|---|
| `id` | `UUID` | `NOT NULL`, default `gen_random_uuid()` | `PRIMARY KEY` (`pk_outbox_events`) |
| `tenant_id` | `UUID` | `NOT NULL` | `FK -> tenants(id) ON DELETE CASCADE` |
| `lead_id` | `UUID` | `NOT NULL` | Composite `FK (lead_id, tenant_id) -> leads(id, tenant_id) ON DELETE CASCADE` |
| `event_type` | `VARCHAR(64)` | `NOT NULL`, default `'LEAD_QUALIFIED'` | Event type discriminator |
| `payload` | `JSONB` | `NOT NULL` | Outbound CRM payload snapshot (lead + qualification fields only; `crm_webhook_url` is never stored here) |
| `delivery_id` | `UUID` | `NOT NULL` | `UNIQUE` (`uq_outbox_events_delivery_id`), deterministic UUIDv5 created once and never regenerated |
| `status` | `VARCHAR(32)` | `NOT NULL`, default `'PENDING'` | `CHECK (status IN ('PENDING', 'IN_FLIGHT', 'DELIVERED', 'FAILED'))` |
| `attempt_count` | `INTEGER` | `NOT NULL`, default `0` | `CHECK (attempt_count >= 0)` — monotonic total attempts (never reset on replay) |
| `attempt_floor` | `INTEGER` | `NOT NULL`, default `0` | `CHECK (attempt_floor >= 0 AND attempt_floor <= attempt_count)` — set to `attempt_count` on replay; retry budget = `attempt_count - attempt_floor` |
| `next_attempt_at` | `TIMESTAMPTZ` | `NOT NULL`, default `now()` | Durable DB-stored retry schedule |
| `lease_expires_at` | `TIMESTAMPTZ` | `NULLABLE` | Lease deadline while `status = 'IN_FLIGHT'` |
| `claimed_by` | `VARCHAR(128)` | `NULLABLE` | Fresh per-claim UUID token (`f"{worker_id}:{uuid4()}"`) |
| `last_error` | `TEXT` | `NULLABLE` | Truncated/redacted last error summary |
| `last_http_status` | `INTEGER` | `NULLABLE` | Last HTTP status from CRM |
| `replay_count` | `INTEGER` | `NOT NULL`, default `0` | `CHECK (replay_count >= 0)` |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL`, default `now()` | Creation timestamp |
| `updated_at` | `TIMESTAMPTZ` | `NOT NULL`, default `now()` | Last update timestamp |

### 3.5 `delivery_attempts`
| Column | Type | Nullability / Default | Constraints / Notes |
|---|---|---|---|
| `id` | `UUID` | `NOT NULL`, default `gen_random_uuid()` | `PRIMARY KEY` (`pk_delivery_attempts`) |
| `tenant_id` | `UUID` | `NOT NULL` | `FK -> tenants(id) ON DELETE CASCADE` |
| `outbox_event_id` | `UUID` | `NOT NULL` | Composite `FK (outbox_event_id, tenant_id) -> outbox_events(id, tenant_id) ON DELETE CASCADE` |
| `attempt_number` | `INTEGER` | `NOT NULL` | `CHECK (attempt_number >= 1)`, unique per `(outbox_event_id, attempt_number)` |
| `started_at` | `TIMESTAMPTZ` | `NOT NULL` | Outbound HTTP call start |
| `finished_at` | `TIMESTAMPTZ` | `NOT NULL` | Outbound HTTP call end |
| `http_status` | `INTEGER` | `NULLABLE` | HTTP status if response received |
| `error_class` | `VARCHAR(128)` | `NULLABLE` | Classified exception/error name |
| `error_detail` | `VARCHAR(500)` | `NULLABLE` | Truncated, redacted error detail |
| `latency_ms` | `INTEGER` | `NOT NULL` | `CHECK (latency_ms >= 0)` |
| `correlation_id` | `VARCHAR(128)` | `NOT NULL` | Trace correlation ID sent on the attempt |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL`, default `now()` | Record insertion timestamp |

### 3.6 `qualification_dead_letters`
| Column | Type | Nullability / Default | Constraints / Notes |
|---|---|---|---|
| `id` | `UUID` | `NOT NULL`, default `gen_random_uuid()` | `PRIMARY KEY` (`pk_qualification_dead_letters`) |
| `tenant_id` | `UUID` | `NOT NULL` | `FK -> tenants(id) ON DELETE CASCADE` |
| `lead_id` | `UUID` | `NOT NULL` | Composite `FK (lead_id, tenant_id) -> leads(id, tenant_id) ON DELETE CASCADE` |
| `error_class` | `VARCHAR(128)` | `NOT NULL` | Permanent failure classification (e.g., `SchemaValidationExhausted`, `PermanentProvider4xx`) |
| `attempts` | `INTEGER` | `NOT NULL` | `CHECK (attempts >= 1)` |
| `last_response_excerpt` | `VARCHAR(500)` | `NULLABLE` | Truncated and redacted excerpt of last provider output |
| `task_id` | `VARCHAR(128)` | `NULLABLE` | Celery task ID |
| `correlation_id` | `VARCHAR(128)` | `NOT NULL` | Trace correlation ID |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL`, default `now()` | Record creation timestamp |

### 3.7 `lead_notes`
| Column | Type | Nullability / Default | Constraints / Notes |
|---|---|---|---|
| `id` | `UUID` | `NOT NULL`, default `gen_random_uuid()` | `PRIMARY KEY` (`pk_lead_notes`) |
| `tenant_id` | `UUID` | `NOT NULL` | `FK -> tenants(id) ON DELETE CASCADE` |
| `lead_id` | `UUID` | `NOT NULL` | Composite `FK (lead_id, tenant_id) -> leads(id, tenant_id) ON DELETE CASCADE` |
| `content` | `TEXT` | `NOT NULL` | Note text |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL`, default `now()` | Creation timestamp |

---

## 4. Database Roles and Privileges

### 4.1 Role Separation
| Role | Attributes | Purpose | Used By |
|---|---|---|---|
| **`leadrelay_owner`** | `SUPERUSER` / DB & table owner (`POSTGRES_USER`) | Owns `leadrelay` database, tables, indexes, sequences, and `SECURITY DEFINER` functions; executes Alembic migrations and test setup/cleanup fixtures. | `migrate` (`DATABASE_OWNER_URL`), explicit CLI seed script (`scripts/seed_tenants.py`), pytest seeding/cleanup fixtures only. |
| **`leadrelay_app`** | `LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOBYPASSRLS` | Least-privilege runtime role. Subject to every RLS policy; cannot alter policies, disable RLS, run DDL, or `TRUNCATE`. | `api`, `worker`, `beat`, and all runtime/RLS assertions in tests (`DATABASE_URL`). |

### 4.2 Exact Privileges for `leadrelay_app`
`leadrelay_app` has `USAGE` on schema `public` (no `CREATE` on schema `public`) and `ALTER DEFAULT PRIVILEGES FOR ROLE leadrelay_owner IN SCHEMA public` so future tables do not silently leak excessive privileges.

| Object | `SELECT` | `INSERT` | `UPDATE` | `DELETE` | `TRUNCATE` / DDL | Notes |
|---|---|---|---|---|---|---|
| `tenants` | Column-level `SELECT (id, slug, name, crm_webhook_url, is_active, created_at, updated_at)` (RLS-filtered) | No | No | No | No | Excludes `webhook_secret` and `api_key_hash`. RLS `id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid`; pre-auth resolution uses narrow `SECURITY DEFINER` functions only. |
| `leads` | Yes (RLS) | Yes (RLS) | Yes (RLS) | No | No | `INSERT`/`UPDATE` required for ingestion and state transitions. |
| `qualification_results` | Yes (RLS) | Yes (RLS) | No | No | No | Write-once qualification record (`ON CONFLICT DO NOTHING`). |
| `outbox_events` | Yes (RLS) | Yes (RLS) | Yes (RLS) | No | No | Dispatcher claims/updates and replay resets status/schedule. |
| `delivery_attempts` | Yes (RLS) | Yes (RLS) | No | No | No | Append-only delivery audit history. |
| `qualification_dead_letters` | Yes (RLS) | Yes (RLS) | No | No | No | Append-only dead-letter diagnostics. |
| `lead_notes` | Yes (RLS) | Yes (RLS) | No | No | No | Tenant-scoped lead notes under RLS. |
| `alembic_version` | No | No | No | No | No | Migration metadata hidden from runtime role. |
| 3 `SECURITY DEFINER` functions | — | — | — | — | — | `REVOKE ALL FROM PUBLIC`; `GRANT EXECUTE TO leadrelay_app`. Pinned `SET search_path = pg_catalog, public`. |

---

## 5. State Machines

All state transitions execute via **guarded `UPDATE ... WHERE id = :id AND status = :expected_status`** inside a tenant-scoped transaction so concurrent workers cannot clobber each other and terminal states are never silently overwritten.

### 5.1 Lead Lifecycle States
`INGESTED`, `SCORED`, `DISPATCH_PENDING`, `DISPATCHED`, `DISPATCH_FAILED`, `FAILED_PERMANENT`.

`qualification_results` insertion, `outbox_events` insertion, and the lead transition `INGESTED -> SCORED -> DISPATCH_PENDING` occur atomically inside one short transaction (T3). Consequently, `SCORED` is transient in normal execution, and the reconciler detects and repairs any anomalous orphaned `SCORED` row lacking an outbox record.

| From | To | Triggered By | Guard Condition |
|---|---|---|---|
| *(new)* | `INGESTED` | `api` webhook edge (T1) | Bare `INSERT INTO leads (...) VALUES (...) ON CONFLICT DO NOTHING RETURNING id` (covers both `uq_leads_tenant_external_id` and `uq_leads_tenant_idempotency_key`); if no row returned, `SELECT id, external_lead_id` under RLS (`409` if `external_lead_id` differs, else `200`) |
| `INGESTED` | `SCORED` -> `DISPATCH_PENDING` | `worker` `qualify_lead` (T3) | `UPDATE leads SET status = 'DISPATCH_PENDING', qualify_lease_expires_at = NULL WHERE id = :lead_id AND status = 'INGESTED'` (in same tx as `qualification_results` + `outbox_events` inserts) |
| `INGESTED` | `FAILED_PERMANENT` | `worker` `qualify_lead` or `reconcile_stale_work` | `UPDATE leads SET status = 'FAILED_PERMANENT', qualify_lease_expires_at = NULL WHERE id = :lead_id AND status = 'INGESTED'` (in same tx as `qualification_dead_letters` insert) |
| `SCORED` | `DISPATCH_PENDING` | `worker` via `beat` `reconcile_stale_work` (`orphaned_scored` recovery) | Logs `CRITICAL`; if `qualification_results` exists, inserts missing `outbox_events` (`ON CONFLICT DO NOTHING`) and runs `UPDATE leads SET status = 'DISPATCH_PENDING' WHERE id = :lead_id AND status = 'SCORED'` |
| `SCORED` | `INGESTED` | `worker` via `beat` `reconcile_stale_work` (`orphaned_scored` rollback) | Logs `CRITICAL`; if no `qualification_results` exists, runs `UPDATE leads SET status = 'INGESTED', qualify_lease_expires_at = NULL WHERE id = :lead_id AND status = 'SCORED'` |
| `DISPATCH_PENDING` | `DISPATCHED` | `worker` `dispatch_outbox_event` (T5) | Outbox confirmed `DELIVERED` (`2xx` or CRM `409 duplicate_delivery_detected`) AND `leads.status = 'DISPATCH_PENDING'` |
| `DISPATCH_PENDING` | `DISPATCH_FAILED` | `worker` `dispatch_outbox_event` (T5) | Outbox moved to `FAILED` AND `leads.status = 'DISPATCH_PENDING'` |
| `DISPATCH_FAILED` | `DISPATCH_PENDING` | `api` `POST /v1/leads/{lead_id}/replay` | Outbox row guarded-reset `FAILED -> PENDING` AND `leads.status = 'DISPATCH_FAILED'` |

### 5.2 Outbox Event Lifecycle States
`PENDING`, `IN_FLIGHT`, `DELIVERED`, `FAILED`.

| From | To | Triggered By | Guard Condition |
|---|---|---|---|
| *(new)* | `PENDING` | `worker` `qualify_lead` (T3) | Created atomically with `qualification_results` using deterministic `delivery_id` |
| `PENDING` | `IN_FLIGHT` | `worker` `dispatch_outbox_event` (T4) | `SELECT ... FOR UPDATE SKIP LOCKED WHERE status = 'PENDING' AND next_attempt_at <= now()`; sets `claimed_by`, `lease_expires_at`, `attempt_count += 1` |
| `IN_FLIGHT` | `DELIVERED` | `worker` `dispatch_outbox_event` (T5) | CRM returned `2xx` or `409 duplicate_delivery_detected`; `WHERE id = :id AND status = 'IN_FLIGHT' AND claimed_by = :token` |
| `IN_FLIGHT` | `PENDING` (retry) | `worker` `dispatch_outbox_event` (T5) | Transient CRM failure (`408/429/5xx`/timeout/connect error) and `(attempt_count - attempt_floor) < max_attempts`; sets DB `next_attempt_at` (exp backoff + jitter), clears `claimed_by` and `lease_expires_at`; `WHERE id = :id AND status = 'IN_FLIGHT' AND claimed_by = :token` |
| `IN_FLIGHT` | `PENDING` (reclaim) | `worker` via `beat` `reconcile_stale_work` | `status = 'IN_FLIGHT' AND lease_expires_at < now()`; resets expired lease to `PENDING` (`next_attempt_at = now()`, clears `claimed_by` and `lease_expires_at`) with guarded `WHERE id = :id AND status = 'IN_FLIGHT' AND lease_expires_at < now()` (preserving `delivery_id`, `attempt_count`, and `attempt_floor`) |
| `IN_FLIGHT` | `FAILED` | `worker` `dispatch_outbox_event` (T5) | `tenants.crm_webhook_url IS NULL` (`last_error='no_crm_url'`) OR SSRF check failure OR permanent CRM `4xx` (other than `429` or `409 duplicate_delivery_detected`) OR `(attempt_count - attempt_floor) >= max_attempts`; `WHERE id = :id AND status = 'IN_FLIGHT' AND claimed_by = :token` |
| `FAILED` | `PENDING` | `api` `POST /v1/leads/{lead_id}/replay` | `WHERE id = :id AND status = 'FAILED'`; keeps same `delivery_id` and monotonic `attempt_count` (so `delivery_attempts(outbox_event_id, attempt_number)` never collides), sets `attempt_floor = attempt_count`, increments `replay_count`, resets `next_attempt_at = now()`, clears `claimed_by`/`lease_expires_at` |

---

## 6. Row-Level Security, Tenant-Context Propagation & Controlled Exceptions

### 6.1 RLS Policies and `FORCE ROW LEVEL SECURITY`
- **RLS enabled on all 7 tables:** `ALTER TABLE <table_name> ENABLE ROW LEVEL SECURITY;` on `tenants`, `leads`, `qualification_results`, `outbox_events`, `delivery_attempts`, `qualification_dead_letters`, and `lead_notes`.
- **Fail-closed policy expression (`USING` and `WITH CHECK`):**
  - On `tenants`: `id = NULLIF(pg_catalog.current_setting('app.current_tenant_id', true), '')::uuid`
  - On all 6 tenant-owned tables: `tenant_id = NULLIF(pg_catalog.current_setting('app.current_tenant_id', true), '')::uuid`
  - Using `current_setting(..., true)` + `NULLIF(..., '')` guarantees an unset or empty setting evaluates to `NULL`, so `tenant_id = NULL` evaluates to `UNKNOWN` (0 rows visible on `SELECT`, write rejected by `WITH CHECK` on `INSERT`/`UPDATE`).
- **`FORCE ROW LEVEL SECURITY` decision:** Not enabled (`NO FORCE ROW LEVEL SECURITY`). Runtime services (`api`, `worker`, `beat`) connect exclusively as `leadrelay_app` (`NOSUPERUSER`, `NOBYPASSRLS`, non-owner), so `ENABLE ROW LEVEL SECURITY` enforces every policy with zero bypass paths while allowing `leadrelay_owner`-owned `SECURITY DEFINER` lookups and owner maintenance/test fixtures to operate cleanly.

### 6.2 Tenant-Context Propagation (`tenant_session`)
1. Validates `tenant_id` as a `UUID`.
2. Opens a non-autocommit `AsyncSession` transaction (`async with session.begin():`; explicitly asserts `session.in_transaction()` and forbids `AUTOCOMMIT` isolation so `is_local = true` cannot expire prematurely).
3. Executes `SELECT set_config('app.current_tenant_id', :tenant_id_str, true)` (parameterized, transaction-local equivalent of `SET LOCAL`).
4. Yields the session and commits or rolls back. Because `is_local = true`, PostgreSQL clears `app.current_tenant_id` automatically when the transaction ends, preventing connection-pool bleed.

### 6.3 Controlled Cross-Tenant Exceptions (`SECURITY DEFINER` Functions)
All three functions are owned by `leadrelay_owner`, declared `SECURITY DEFINER SET search_path = pg_catalog, public`, have `REVOKE ALL ON FUNCTION ... FROM PUBLIC`, and grant `EXECUTE` only to `leadrelay_app`.

| Function Signature | Purpose & Justification | Exact Columns Returned | What It Cannot Reveal |
|---|---|---|---|
| `fn_resolve_tenant_for_webhook(p_slug TEXT)` | Pre-auth webhook lookup by URL `tenant_slug` before `app.current_tenant_id` is known. | `tenant_id UUID, webhook_secret VARCHAR(255), is_active BOOLEAN` (at most 1 row) | Never returns `api_key_hash`, `crm_webhook_url`, other tenants, or any lead data. |
| `fn_resolve_tenant_by_api_key_hash(p_api_key_hash TEXT)` | Pre-auth API lookup by SHA-256 hash of `X-API-Key` before RLS context can be set. | `tenant_id UUID, is_active BOOLEAN` (at most 1 row) | Never returns `webhook_secret`, `api_key_hash`, `crm_webhook_url`, or other tenants. |
| `fn_discover_stale_work(p_ingested_before TIMESTAMPTZ, p_pending_before TIMESTAMPTZ, p_now TIMESTAMPTZ, p_batch_limit INTEGER)` | Beat reconciler cross-tenant discovery of stuck work in bounded batches (`ORDER BY sort_ts ASC LIMIT p_batch_limit`, oldest-first). | `tenant_id UUID, entity_id UUID, kind TEXT` (`'stale_ingested' \| 'due_pending' \| 'expired_in_flight' \| 'orphaned_scored'`) | Returns zero PII, payloads, secrets, or statuses beyond `kind`; actual processing re-opens a normal per-tenant `set_config` transaction. |

Because `fn_discover_stale_work` orders oldest-first and every returned item immediately exits the eligible set when handled (new future lease, future `next_attempt_at`, or terminal `FAILED_PERMANENT`), stuck items cannot starve later work across sweeps.

---

## 7. Idempotency, Locking & Transaction Boundaries

### 7.1 Timeout, Lease & Broker Visibility Hierarchy

| Parameter | Default | Applies To |
|---|---|---|
| `LLM_CLIENT_TOTAL_TIMEOUT_SECONDS` | `10.0s` | Single LLM HTTP call (connect 2s, read 8s) |
| `QUALIFY_SOFT_TIME_LIMIT_SECONDS` | `30s` | `qualify_lead` Celery soft limit (allows 2 LLM attempts + DB) |
| `QUALIFY_HARD_TIME_LIMIT_SECONDS` | `40s` | `qualify_lead` Celery hard limit |
| `QUALIFY_LEASE_SECONDS` | `50s` | `leads.qualify_lease_expires_at` per attempt |
| `STALE_INGESTED_SECONDS` | `30s` | Age threshold before Beat checks expired/null `qualify_lease_expires_at` |
| `MAX_QUALIFY_ATTEMPTS` | `5` | Cap on `leads.qualify_attempts` (task claims + Beat sweeps) |
| `CRM_CLIENT_TOTAL_TIMEOUT_SECONDS` | `8.0s` | Single CRM HTTP call (connect 2s, read 5s) |
| `DISPATCH_SOFT_TIME_LIMIT_SECONDS` | `15s` | `dispatch_outbox_event` Celery soft limit |
| `DISPATCH_HARD_TIME_LIMIT_SECONDS` | `25s` | `dispatch_outbox_event` Celery hard limit |
| `CRM_LEASE_SECONDS` | `30s` | `outbox_events.lease_expires_at` |
| `PENDING_SLA_SECONDS` | `30s` | Past-`next_attempt_at` SLA before Beat re-enqueues `due_pending` |
| `RECONCILE_INTERVAL_SECONDS` | `15s` | Beat periodic sweep cadence (`reconcile_stale_work`) |
| `RECONCILE_BATCH_SIZE` | `100` | `p_batch_limit` for `fn_discover_stale_work` |
| `CELERY_BROKER_VISIBILITY_TIMEOUT` | `3600s` | Redis broker unacked/ETA visibility window |

Mandatory invariants enforced by `AppSettings._enforce_timeout_hierarchy`:
- `CRM_CLIENT_TOTAL_TIMEOUT < DISPATCH_SOFT < DISPATCH_HARD < CRM_LEASE < CELERY_BROKER_VISIBILITY_TIMEOUT`
- `2 * LLM_CLIENT_TOTAL_TIMEOUT < QUALIFY_SOFT < QUALIFY_HARD < QUALIFY_LEASE < CELERY_BROKER_VISIBILITY_TIMEOUT`

### 7.2 Transaction Boundaries (T1–T5)
1. **T1 (`api` webhook):** Validate HMAC over raw bytes -> parse JSON -> open tenant-scoped tx (`set_config`) -> bare `INSERT ... ON CONFLICT DO NOTHING RETURNING id` (or fallback `SELECT` under RLS -> `409` if `external_lead_id` mismatch) -> `COMMIT` -> *(after commit)* non-blocking Celery enqueue for insert winner only.
2. **T2 (`worker` `qualify_lead` claim):** Open tenant-scoped tx -> guarded `UPDATE leads SET qualify_lease_expires_at = ..., qualify_attempts += 1 WHERE id = :id AND status = 'INGESTED' AND (qualify_lease_expires_at IS NULL OR qualify_lease_expires_at < now()) AND qualify_attempts < :cap`; if at cap move `FAILED_PERMANENT` + DLQ -> `COMMIT`/`CLOSE`.
3. **LLM call (`worker` `qualify_lead`):** Call LLM (`mock_upstreams` or OpenAI-compatible) with **no database transaction open**.
4. **T3 (`worker` `qualify_lead` persist):** Open one short tenant-scoped tx -> insert `qualification_results` (`ON CONFLICT DO NOTHING`) + insert `outbox_events` (`ON CONFLICT DO NOTHING`, deterministic `delivery_id`, `payload` without `crm_webhook_url`) + guarded `UPDATE leads` (`INGESTED -> DISPATCH_PENDING`), or on permanent failure insert `qualification_dead_letters` + `FAILED_PERMANENT` -> `COMMIT` -> *(after commit)* enqueue `dispatch_outbox_event`.
5. **T4 (`worker` `dispatch_outbox_event` claim):** Open short tenant-scoped tx -> `SELECT ... FOR UPDATE SKIP LOCKED` claim (`PENDING -> IN_FLIGHT`, fresh UUID `claimed_by`, `lease_expires_at`, `attempt_count += 1`) and read live `tenants.crm_webhook_url` -> `COMMIT`.
6. **CRM HTTP call (`worker` `dispatch_outbox_event`):** Validate live `crm_webhook_url` (if `NULL`, go straight to T5 marking `FAILED` with `last_error='no_crm_url'`; else SSRF allowlist check) -> HTTP `POST` with `X-Delivery-ID`, `Idempotency-Key`, and `X-Correlation-ID` with **no database transaction open**.
7. **T5 (`worker` `dispatch_outbox_event` record):** Open short tenant-scoped tx -> guarded `UPDATE outbox_events ... WHERE id = :id AND status = 'IN_FLIGHT' AND claimed_by = :claim_token`; if 0 rows affected (reclaimed by Beat), discard result and exit (`stale_claim_discarded`) -> else insert `delivery_attempts` + update `outbox_events` and `leads` -> `COMMIT`.

### 7.3 LLM Qualification Error Taxonomy
- **Transient (`429`, `500`, `502`, `503`, `504`, connection errors, timeouts):** Exponential backoff with full jitter (honouring clamped `Retry-After`), bounded to `LLM_MAX_RETRIES = 4`, retrying the same Celery task after extending `leads.qualify_lease_expires_at`.
- **Malformed JSON / Pydantic schema failure:** Bounded self-correction re-prompt including the concise validation error, max `LLM_MAX_CORRECTION_ATTEMPTS = 2` attempts total.
- **Permanent (`400`/`401`/`403` provider 4xx, exhausted schema correction, `MaxRetriesExceededError`, `SoftTimeLimitExceeded`, or `qualify_attempts >= MAX_QUALIFY_ATTEMPTS`):** Transitions `leads.status` to `FAILED_PERMANENT` with a `qualification_dead_letters` record.

---

## 8. Security Boundaries & Crash-Point Recovery

### 8.1 Trust Boundaries
- **Internet -> `api`:** Bounded raw-body reads (`WEBHOOK_MAX_BODY_BYTES`), constant-time HMAC-SHA256 verification before JSON parsing, identical `401` across invalid signatures / unknown slugs / inactive tenants (after dummy HMAC compare), and SHA-256 `X-API-Key` auth for `/v1/leads*`.
- **`api` / `worker` -> `postgres`:** Connects strictly as `leadrelay_app` (`NOSUPERUSER NOBYPASSRLS`); transaction-local `set_config` prevents cross-tenant access and pool bleed.
- **`worker` -> LLM:** `lead.message` and lead fields are delimited and length-truncated; strict Pydantic validation (`score` strict `int` `0..100`, `tier` enum, `reasoning <= 250`, `extra="forbid"`) enforces structural boundaries.
- **`worker` -> CRM:** `crm_webhook_url` is validated against `http`/`https`, zero embedded credentials, and `CRM_ALLOWED_HOSTS` with `follow_redirects=False`.

### 8.2 Crash-Point Matrix

| ID | Failure Scenario | Persisted State at Crash | Recovery Mechanism | Max Delay |
|---|---|---|---|---|
| **P1** | Broker down during T1 post-commit enqueue | `leads` row in `INGESTED`, null lease | `beat` `reconcile_stale_work` discovers `stale_ingested` and re-enqueues `qualify_lead` | `STALE_INGESTED_SECONDS + RECONCILE_INTERVAL_SECONDS` (`45s`) |
| **P2** | `worker` dies mid-LLM call | `leads` in `INGESTED` with `qualify_lease_expires_at` | `acks_late` redelivery or Beat `stale_ingested` sweep after lease expiry | `QUALIFY_LEASE_SECONDS + RECONCILE_INTERVAL_SECONDS` (`65s`) |
| **P3** | Crash after T3 commit before `dispatch_outbox_event` enqueue | `qualification_results` + `outbox_events` (`PENDING`) + `leads` (`DISPATCH_PENDING`) | `beat` finds `due_pending` past `PENDING_SLA_SECONDS` and enqueues `dispatch_outbox_event` | `PENDING_SLA_SECONDS + RECONCILE_INTERVAL_SECONDS` (`45s`) |
| **P4** | `worker` dies mid-CRM HTTP call | `outbox_events` in `IN_FLIGHT` with expiring lease | `beat` reclaims `expired_in_flight` -> `PENDING` and re-enqueues; stalled worker hits `claimed_by` mismatch in T5 | `CRM_LEASE_SECONDS + RECONCILE_INTERVAL_SECONDS` (`45s`) |
| **P5** | CRM returned `200`, `worker` dies before T5 commit | CRM holds `X-Delivery-ID`; DB still `IN_FLIGHT` | Beat reclaims lease -> worker resends same `X-Delivery-ID` -> CRM `409 duplicate_delivery_detected` treated as `DELIVERED` | `CRM_LEASE_SECONDS + RECONCILE_INTERVAL_SECONDS` (`45s`) |
| **P6** | `redis` restarts / loses volatile queue messages | All state durable in `postgres` | `beat` rediscovers all eligible work oldest-first from PostgreSQL once Redis returns | `65s` after Redis recovery |
| **P7** | Concurrent workers claim same `outbox_events` row | Single `PENDING` row | `FOR UPDATE SKIP LOCKED` allows one winner; guarded T5 `WHERE status = 'IN_FLIGHT' AND claimed_by = :token` prevents overwrite | `0s` |

---

## 9. Observability, Structured Logging & Readiness

All runtime processes (`api`, `worker`, and `beat`) share `app/core/logging.py` (`configure_logging()`), writing one single-line JSON object per record to `stdout`.

- **Context propagation:** `CorrelationAndAccessLogMiddleware` resolves/validates `X-Correlation-ID` (or generates UUID4), binds it into `contextvars`, ensures `X-Correlation-ID` on every HTTP response, and clears `contextvars` in `finally:`. Celery `@task_prerun` / `@task_postrun` bind and clear `correlation_id`, `tenant_id`, and `lead_id`, and `CRMClient.deliver` forwards `X-Correlation-ID` to the downstream CRM.
- **Defensive redaction (`RedactingFilter`):** Recursively scrubs sensitive extra keys (`secret`, `webhook_secret`, `api_key`, `x_api_key`, `signature`, `x_leadrelay_signature`, `authorization`, `raw_body`, `raw_response`, `llm_response`, `email`, `lead_message`, etc.) and masks regex-matched credentials (`Bearer`/`Basic`/`sk-`/`whsec_` tokens, header/KV secrets, DB DSN passwords, email addresses, 64-hex digests), caps error messages at `<= 300` chars, and strips stack traces (`record.exc_info = None`).
- **Deep readiness (`GET /health/ready`):** Concurrently probes PostgreSQL (`SELECT 1` as `leadrelay_app`), Redis (`PING`), and Celery worker (`control.inspect` ping + `active_queues()` inside a bounded thread executor so blocking broadcasts never stall the FastAPI event loop) under `READINESS_OVERALL_TIMEOUT_SECONDS = 3.0`. Returns `200` only when all three pass, or `503` with component error class names only (zero secrets or URLs).

---

## 10. Known Limitations

1. **Plaintext `tenants.webhook_secret`:** Stored in PostgreSQL so `api` can verify inbound HMAC-SHA256 digests over raw request bodies; production deployments should encrypt secrets at rest with KMS envelope encryption or an external secrets manager.
2. **Shared runtime DB role (`leadrelay_app`) for `api` and `worker`:** Both `api` and `worker` connect as `leadrelay_app`, meaning `api` technically holds `EXECUTE` on `fn_discover_stale_work`. Production deployments should split API and worker database roles.
3. **Reclaimed leases count against `max_attempts`:** Because T4 increments `outbox_events.attempt_count` before the outbound CRM HTTP call, repeated worker crashes mid-delivery consume the per-cycle retry budget (`attempt_count - attempt_floor < max_attempts`) until `FAILED` / `DISPATCH_FAILED`, requiring operator replay.
4. **Test-only owner URL in `api` container:** `migrate` receives `DATABASE_OWNER_URL` directly; `worker` and `beat` receive zero owner credentials. `api` receives `TEST_DATABASE_OWNER_URL` in Compose solely so `docker compose exec -T api pytest -v` can seed and clean up integration test fixtures.
5. **In-memory `mock_upstreams` state:** `mock_upstreams` stores counters and delivery logs in process memory; restarting the container clears telemetry.
6. **Chunked webhook bodies without `Content-Length`:** Requests with oversized `Content-Length` fail fast (`413`) before buffering, while `Transfer-Encoding: chunked` payloads without `Content-Length` are buffered up to `request.body()` before `len(raw_body) > WEBHOOK_MAX_BODY_BYTES` returns `413`; pair with a reverse-proxy body limit in production.
7. **`openai_compatible` LLM provider tested against mock transports:** Unit tests exercise `LLM_PROVIDER=openai_compatible` against `httpx.MockTransport` fakes, while Docker integration tests exercise `LLM_PROVIDER=mock` against `mock_upstreams`.
8. **Stdout-only logs & pattern-based redaction:** Services emit JSON to `stdout` without a bundled log collector, and `RedactingFilter` relies on key-name and regex rules rather than semantic secret detection.
