# Blinkut — Final Production Architecture & Specification

> **Guiding Principle:** Availability shown to the customer can be eventually consistent, but **inventory reservation and order confirmation must be strongly consistent**.

---

## 1. Problem & Scale Target

- **Domain:** 500 dark stores dropping 50,000 units of 20 hot products at 8 PM on festival night (plus regular catalog SKUs).
- **Previous Failure Baseline:** 9% oversell, checkout failure at 3,000 RPS, minute-scale catalog stock lag.
- **Target:** `0` oversell under extreme single-SKU contention, graceful load shedding (`429 Retry-After`) and flash waiting room at 3,000+ RPS, sub-few-second CQRS catalog freshness, full saga compensation, grounded observability + AI Ops MCP.
- **Budget Constraint:** `$0` (Docker Compose + Traefik + Cloudflare Tunnel / free-tier VM, Mailpit local SMTP, mock payment provider with `whsec_aiopen_r2_test`).
- **Repository Requirement:** Public GitHub repository created after the brief unlocks.

---

## 2. Frozen Technology Stack

| Layer | Technology |
| :--- | :--- |
| API Gateway | Traefik |
| Backend Services & Workers | Go (`go1.27+`) + Chi |
| Database Access | `pgx/v5` + `sqlc` |
| Primary Database | PostgreSQL (4 logical DBs initially: `catalog_db`, `inventory_db`, `order_db`, `notification_db`) |
| Connection Pooling | PgBouncer (transaction mode; `pgx` prepared statement cache configured safely) |
| Caching & Admission | Redis (CQRS cache, token-bucket rate limits, flash waiting room) |
| Event Streaming | Redpanda (Kafka-compatible) + Transactional Outbox + DLQ |
| Auth | Internal JWT (`JWT_SECRET`) |
| Notifications | Mailpit (SMTP + Web UI) + local Push/SMS adapter |
| Frontend | Next.js + TypeScript (Shopper `/` priority #1, Ops `/ops` priority #2) |
| Observability | Prometheus, Grafana, Loki, OpenTelemetry + Tempo |
| AI Ops | Read-only MCP server (`cmd/ops-mcp`) + grounded telemetry analyzer |
| Load & Integration Testing | `k6`, Testcontainers, `go test -race` |
| Packaging & Deploy | Docker, Docker Compose, Kubernetes, Helm, GitHub Actions |
| Contracts | OpenAPI 3.1 + JSON Schema / AsyncAPI |

---

## 3. Service Boundaries & Database Ownership

Each service owns its business logic and database; no service directly writes to another service's database.

1. **Catalog Service (`cmd/catalog` + `cmd/projection-worker`)** — `catalog_db` (`products`, `stores` with `lat`/`lng`, `store_products`, `outbox_events`, `processed_events`). Serves CQRS read models with Redis cache-aside, request coalescing, SSE live stock deltas, and bounded DB fallback if Redis is down.
2. **Inventory Service (`cmd/inventory` + `cmd/expiry-worker`)** — `inventory_db` (`inventory`, `reservations`, `reservation_items`, `inventory_movements`, `outbox_events`, `processed_events`). Enforces atomic stock transitions, TTL expiry via `FOR UPDATE SKIP LOCKED`, `COMMITTING` lock arbitration, and reconciliation checks.
3. **Order / Checkout Service (`cmd/order`)** — `order_db` (`orders`, `order_items`, `payments`, `payment_events`, `idempotency_keys`, `saga_steps`, `outbox_events`). Orchestrates idempotent checkout saga, mock payment provider integration, HMAC-SHA256 webhook verification, and compensation/refunds.
4. **Auth & Eval Setup (`cmd/auth` + `internal/evaluation`)** — Issues/validates JWTs; exposes env-gated `POST /api/eval/setup` for deterministic test seeding across Inventory + Catalog + Redis + JWT generation.
5. **Outbox Publisher (`cmd/outbox-publisher`)** — Polls `outbox_events` with aggregate-partitioned ordering (`store_id:product_id`) and publishes to Redpanda with at-least-once guarantees.
6. **Notification Worker (`cmd/notification-worker`)** — `notification_db` (`notification_jobs`, `delivery_attempts`, `processed_events`). Consumes order events, deduplicates (`order:{id}:confirmed:email`), retries with exponential backoff, routes permanent failures to DLQ.
7. **AI Ops MCP (`cmd/ops-mcp`)** — Read-only MCP server querying Prometheus, Loki, Tempo, and operational views (`get_service_health`, `get_request_rate`, `get_error_rate`, `get_latency_percentiles`, `get_consumer_lag`, `get_outbox_backlog`, `get_inventory_invariants`, `get_failed_sagas`, `get_dlq_summary`, `get_recent_errors`).

---

## 4. Exact API & Automated Eval Contracts

- **External ID format:** All API and DB identifiers (`store_id`, `product_id`, `user_id`, `reservation_id`, `order_id`) accept `TEXT` / `VARCHAR(128)` so both UUIDs and arbitrary eval strings (`store_12`, `product_45`, `user_1`) work cleanly.

| Method | Path | Auth | Behavior & Contract |
| :--- | :--- | :--- | :--- |
| `POST` | `/api/eval/setup` | Env flag (`ENABLE_EVAL_ENDPOINTS=true`) | Input `{"store_id", "product_id", "stock", "users"}` -> resets/seeds stock in Inventory & Catalog, clears Redis cache, returns `{"users": [{"id", "token"}]}` |
| `GET` | `/api/stores/:storeId/products` | Public / Optional JWT | CQRS product listing with price, `availability`, `stock_version`, `available_stock` |
| `GET` | `/api/stores/nearest-available` | Public / Optional JWT | Bonus #1: Returns nearest dark store(s) with available stock for `product_id`, `lat`, `lng` |
| `POST` | `/api/cart/reserve` | Bearer JWT | Input `{"store_id", "product_id", "qty"}` -> `201 {"reservation_id", "status", "expires_at"}`; `409` sold out; `429` + `Retry-After` on shed/waiting-room |
| `DELETE` / `GET` | `/api/cart/reservations/:id` | Bearer JWT | Release or inspect reservation owned by caller |
| `POST` | `/api/checkout` | Bearer JWT + `Idempotency-Key` | Input `{"reservation_id"}` -> `{"id", "status"}`; validates ownership, computes server-side amount, runs saga |
| `POST` | `/api/payments/webhook` | `X-Signature` HMAC | Verifies `X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw>")>` with `whsec_aiopen_r2_test`; constant-time check + replay tolerance + dedup |
| `GET` | `/api/orders/:id` | Bearer JWT | Returns order with `status` (`CONFIRMED` once paid) |
| `POST` | `/api/admin/inventory/restock` | Admin Auth | Restock units, update inventory, emit `InventoryRestocked` |
| `GET` | `/docs`, `/health/live`, `/health/ready`, `/metrics` | Ops / Public Docs | OpenAPI UI, health probes, Prometheus metrics |

---

## 5. Core Invariants, Saga & Event Contracts

### Inventory Invariant & Atomic Reservation
- `CHECK (available_stock >= 0 AND reserved_stock >= 0 AND sold_stock >= 0 AND total_stock = available_stock + reserved_stock + sold_stock)`
- Single transaction: conditional `UPDATE inventory SET available_stock = available_stock - $1, reserved_stock = reserved_stock + $1, version = version + 1 WHERE store_id = $2 AND product_id = $3 AND available_stock >= $1 RETURNING ...` + `INSERT INTO reservations` + `INSERT INTO outbox_events`. Zero rows updated -> `409 Conflict`.
- Expiry worker uses `SELECT ... FROM reservations WHERE status = 'ACTIVE' AND expires_at <= NOW() ORDER BY expires_at LIMIT 100 FOR UPDATE SKIP LOCKED` and checks row state inside the transaction so checkout (`ACTIVE -> COMMITTING`) and expiry never race.

### Checkout Saga State Machine & Idempotency
- Order states: `PENDING -> RESERVATION_CLAIMED -> PAYMENT_PENDING -> PAYMENT_SUCCEEDED -> INVENTORY_CONFIRMED -> CONFIRMED`, or compensation paths `PAYMENT_FAILED -> RELEASE_RESERVATION -> CANCELLED` and `PAYMENT_SUCCEEDED -> INVENTORY_CONFIRMATION_FAILED -> RETRY / REFUND_PAYMENT -> CANCELLED`.
- `idempotency_keys(user_id, operation, key)` stores `request_hash`, `state`, `response_status`, `response_body`:
  - Same key + same hash -> return saved response (or in-progress status).
  - Same key + different hash -> `409 Conflict`.
- Mock payment provider triggers delayed, signed, configurable-failure webhooks in normal/load mode, with deterministic/manual mode available so external evaluator calls to `/api/payments/webhook` never collide with synthetic failures.

### Event Topics & Envelope
- Topics: `inventory.events.v1`, `order.events.v1`, `payment.events.v1`, `catalog.events.v1`, `notification.events.v1`, and `*.dlq`.
- Envelope fields: `event_id`, `event_type`, `schema_version`, `aggregate_type`, `aggregate_id`, `aggregate_version`, `correlation_id`, `causation_id`, `occurred_at`, `payload`.
- Partition key for inventory: `store_id + ":" + product_id`.
- Retry schedule before DLQ: `1s -> 5s -> 30s -> 2m -> 10m` (5 attempts), preserving original `event_id` for replay.

---

## 6. Locked Bonus & UX Features

1. **Nearest-Store Fulfillment Fallback:** `GET /api/stores/nearest-available` using Haversine distance across 500 seeded stores (`POST /api/cart/reserve` strictly preserves `409` on sold out).
2. **Sales-Velocity Restock Engine:** Rolling burn-rate calculation (`units/min` + estimated time to stockout) surfaced in `/ops` with one-click restock (`POST /api/admin/inventory/restock`).
3. **Automated Reconciliation & Invariant Auditor:** Cross-checks inventory balances vs active/committing reservations and confirmed orders; publishes `inventory_invariant_violations_total`.
4. **SSE Live Catalog Stock Stream:** Lightweight Server-Sent Events pushed from `catalog` when projections update, preventing client polling storms.
5. **Pre-Drop Countdown & Per-User Flash Caps:** Configurable `drop_starts_at` and `max_qty_per_user` (cleanly overridden/bypassed during `/api/eval/setup` runs).
6. **Interactive `/docs` (OpenAPI) + Automated `make benchmark`:** Runs `k6` and writes verified RPS, p50/p95/p99, error breakdown, and DB-verified `oversell = 0` to `docs/benchmarks/`.
7. **Frontend Direction (Shopper `/` first, `/ops` second):**
   - Modern, energetic, clean, premium Indian quick-commerce (`₹`, `tabular-nums`, sticky nav + sticky desktop summary / mobile checkout bar with live TTL timer, `overflow-x: clip`, waiting-room UI on `429 Retry-After`).
   - Dark-Store Dispatch Ticket driven purely by real saga events (no fake live GPS driver map or invented metrics).
   - Validated via `.agents/skills/hallmark/scripts/sloplint.mjs` and `.agents/skills/design-taste-frontend/scripts/look.mjs`.

---

## 7. Strict Phase 1 → Phase 6 Execution Plan

Each phase requires passing verification before advancing:

1. **Phase 1 — Core Correctness:** Repo layout, SQL migrations (`catalog_db`, `inventory_db`, `order_db`), `pgx` + `sqlc`, Traefik routing, `Catalog`, `Inventory` (atomic reserve/confirm/release + TTL expiry worker), `Order/Checkout` saga + HMAC webhook + mock provider, `Auth`, `POST /api/eval/setup`, deterministic seed (500 stores, 20 hot products), unit + `10,000`-goroutine concurrency test (`0` oversell).
2. **Phase 2 — Distributed Reliability:** Redpanda broker, order-preserving `outbox-publisher`, idempotent `projection-worker` & `notification-worker` (Mailpit + local adapters), `processed_events`, exponential backoff retries + DLQ + CLI/API replay tool, Testcontainers integration tests, reconciliation auditor.
3. **Phase 3 — High Traffic & Load Verification:** PgBouncer, Redis CQRS cache-aside + jitter + singleflight + invalidation, Redis token-bucket rate limiter (`429 Retry-After`), flash waiting room, `k6` test suite (`catalog.js`, `reservation.js`, `checkout.js`, `flash-sale.js`) + `make benchmark`.
4. **Phase 4 — Observability & Shopper Frontend:** Prometheus RED + business metrics, Loki structured logs, OTel + Tempo traces, Grafana dashboards, Next.js Shopper Storefront (`/`) with sticky cart/TTL bar, waiting room, SSE stock deltas, and interactive `/docs` OpenAPI UI.
5. **Phase 5 — Ops UI, CI/CD & Public Deployment:** Next.js Operations Dashboard (`/ops`: invariants, DLQ replay, restock actions, spike simulator), GitHub Actions CI, Dockerfiles, zero-budget public deployment config (Docker Compose + Traefik + Cloudflare Tunnel), Kubernetes & Helm manifests.
6. **Phase 6 — AI Ops MCP, Chaos & Final Bonuses:** Read-only `ops-mcp` server + grounded AI Ops UI panel answering `"why did checkout errors spike at 20:03?"` from Prometheus/Loki, chaos test suite (`G1`: stop Redis, stop Redpanda, kill workers, kill order mid-saga, delay webhook), nearest-store fallback UI/API, sales-velocity restock engine, pre-drop countdown & caps, final `k6` verification + benchmark docs (and inventory buckets only if `k6` shows single-row lock saturation).
