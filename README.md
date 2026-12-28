<div align="center">

# Blinkut — Zero-Oversell Quick-Commerce Core

**Distributed quick-commerce inventory, checkout saga, and CQRS platform for 500 regional dark stores.**


[![Go Version](https://img.shields.io/badge/Go-1.27+-00ADD8?style=flat-square&logo=go&logoColor=white)](go.mod)
[![Next.js](https://img.shields.io/badge/Next.js-15.2.8-000000?style=flat-square&logo=nextdotjs&logoColor=white)](frontend/package.json)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-17-4169E1?style=flat-square&logo=postgresql&logoColor=white)](docker-compose.yml)
[![PgBouncer](https://img.shields.io/badge/PgBouncer-Tx%20Pool-336791?style=flat-square&logo=postgresql&logoColor=white)](docker-compose.yml)
[![Redis](https://img.shields.io/badge/Redis-7%20Cache%20%2B%20Lua-DC382D?style=flat-square&logo=redis&logoColor=white)](pkg/cache/waiting_room.go)
[![Redpanda](https://img.shields.io/badge/Redpanda-v24.3-E24329?style=flat-square&logo=apachekafka&logoColor=white)](contracts/events/asyncapi.yaml)
[![Traefik](https://img.shields.io/badge/Traefik-v3.3%20Gateway-24A1C1?style=flat-square&logo=traefikproxy&logoColor=white)](deploy/traefik/traefik.yml)

[![Prometheus](https://img.shields.io/badge/Prometheus-v3.2-E6522C?style=flat-square&logo=prometheus&logoColor=white)](observability/prometheus/prometheus.yml)
[![Grafana](https://img.shields.io/badge/Grafana-11.6-F46800?style=flat-square&logo=grafana&logoColor=white)](observability/grafana/dashboards)
[![Loki & Tempo](https://img.shields.io/badge/Loki%203.4%20%2B%20Tempo%202.7-OTel-F5A800?style=flat-square&logo=opentelemetry&logoColor=white)](observability/tempo/tempo-config.yaml)
[![AI Ops MCP](https://img.shields.io/badge/AI%20Ops-Read--Only%20MCP-7C3AED?style=flat-square)](internal/ops/mcp/server.go)
[![k6](https://img.shields.io/badge/k6-2%2C965%2B%20RPS-7D64FF?style=flat-square&logo=k6&logoColor=white)](docs/benchmarks/phase3-k6-report.md)
[![Mailpit](https://img.shields.io/badge/Mailpit-SMTP%20Catcher-0EA5E9?style=flat-square)](docker-compose.yml)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=flat-square&logo=docker&logoColor=white)](docker-compose.yml)
[![Kubernetes & Helm](https://img.shields.io/badge/Kubernetes%20%2B-Helm%20Chart-326CE5?style=flat-square&logo=kubernetes&logoColor=white)](deploy/helm/blinkut)



*Availability shown to shoppers is eventually consistent; **inventory reservations and order confirmations are strictly linearizable inside PostgreSQL (`0` oversell)**.*

[Architecture & Trade-Offs](ARCHITECTURE.md) · [Quick Start](#quick-start-1-command-stack) · [Test Logins](#test-logins--demo-access) · [API & MCP Contracts](#required-contracts--mcp-tools) · [Benchmarks & Tests](#tests--measured-results) · [Feature Matrix](#feature-status)

</div>

---

## 🚀 Live Demo: https://85-211-199-242.sslip.io

| Highlight | Measured locally (k6) |
| :--- | :--- |
| Catalog reads | ~3,000 req/s, p95 4.28 ms |
| One hot product | ~1,000 req/s, **0 oversells** |
| Post-load reconciliation | **0 invariant violations** |

Deployed on an Azure VM (Ubuntu, Docker Compose, Caddy HTTPS).

## Table of Contents

1. [High-Level Topology](#high-level-topology)
2. [Quick Start (1-Command Stack)](#quick-start-1-command-stack)
3. [Environment Configuration (`.env.example`)](#environment-configuration-envexample)
4. [Test Logins & Demo Access](#test-logins--demo-access)
5. [Required Contracts & MCP Tools](#required-contracts--mcp-tools)
6. [Feature Status](#feature-status)
7. [Tests & Measured Results](#tests--measured-results)
8. [Zero-Budget Public Deployment & Security](#zero-budget-public-deployment--security)
9. [AI Usage Log](#ai-usage-log)

---

## High-Level Topology

```mermaid
flowchart LR
    Client["Shopper / Ops / k6 / Eval"] --> Traefik["Traefik Gateway (:8080)"]
    Traefik -->|"/ , /ops"| Next["Next.js 15 UI (:3000)"]
    Traefik -->|"/api/auth , /api/eval/setup"| Auth["auth (:8084)"]
    Traefik -->|"/api/stores , /docs"| Cat["catalog (:8081)"]
    Traefik -->|"/api/cart , /api/admin/inventory"| Inv["inventory (:8082)"]
    Traefik -->|"/api/checkout , /api/orders , /api/payments/webhook"| Ord["order (:8083)"]
    Traefik -->|"/api/admin/ops/*"| Ops["ops (:8085)"]

    Cat --> Redis[(Redis 7 Cache + Waiting Room + Rate Limits)]
    Inv --> Redis
    Auth --> Redis
    Ops --> Redis

    Auth --> PGB["PgBouncer (:6432 tx pool)"]
    Cat --> PGB
    Inv --> PGB
    Ord --> PGB
    Ops --> PGB
    PGB --> PG[(PostgreSQL 17: auth_db, catalog_db, inventory_db, order_db, notification_db)]

    Outbox["outbox-publisher"] -->|"reads outbox_events"| PG
    Outbox -->|"partition store_id:product_id"| RP[(Redpanda Event Broker)]
    RP --> Proj["projection-worker -> catalog_db + Redis"]
    RP --> Notif["notification-worker -> Mailpit + Push/SMS + *.dlq"]
    Exp["expiry-worker (SKIP LOCKED)"] --> PG
    Obs["Prometheus + Loki + Tempo + Grafana"] -.->|"scraped telemetry"| MCP["ops-mcp (read-only AI Ops)"]
```

See **[ARCHITECTURE.md](ARCHITECTURE.md)** for full ER schemas, state machines, Redpanda topics, Redis keys, and architectural trade-offs.

---

## Quick Start (1-Command Stack)

### Prerequisites
- Docker Desktop / Docker Engine with Docker Compose v2
- Go `1.27+` and Node.js `20+` (only needed to run host unit/integration tests or regenerate frontend assets)

### 1. Boot the Full Stack (Infrastructure + 13 Go Binaries + Next.js + Observability)

```powershell
# Optional: create a local .env override file if customizing secrets or ports
cp .env.example .env

# Optional: rebuild storefront WebP product & hero images (already committed under frontend/public/images)
node frontend/scripts/prepare-images.mjs

# Start PostgreSQL, PgBouncer, Redis, Redpanda, Mailpit, Traefik, Go services/workers, Next.js, and Observability
docker compose up -d --build --wait
```

> **Note:** On boot, `seed` idempotently populates **500 dark stores** (`store_001`..`store_500`), **20 festival hot SKUs** (`hot_01`..`hot_20`) + regular catalog items across PostgreSQL, and `auth` ensures the admin operator account exists from `ADMIN_EMAIL` / `ADMIN_PASSWORD`.

### 2. Service URLs & Host Ports

| Surface | URL | Purpose | Exposed via Cloudflare `:8080`? |
| :--- | :--- | :--- | :--- |
| **Shopper Storefront** | <http://localhost:8080/> | Primary festival drop UI, SSE live stock, multi-item holds, My Orders | **Yes** |
| **Operations Desk** | <http://localhost:8080/ops> | Stock conservation monitor, atomic restock, burst & DLQ simulator, AI analyzer | **Yes (JWT admin)** |
| **OpenAPI & AsyncAPI Docs** | <http://localhost:8080/docs> | Live API & event schema portal | **Yes** |
| **Frontend Direct** | <http://localhost:53000/> | Direct Next.js server port | Local host only |
| **Grafana Dashboards** | <http://localhost:3001/> | Pre-provisioned RED, stock, lag, and DB pool dashboards (anonymous Viewer) | Local host only |
| **Mailpit Web UI** | <http://localhost:8025/> | Zero-budget SMTP notification catcher (`:1025` SMTP) | Local host only |
| **Prometheus / Loki / Tempo** | `:59090` / `:53100` / `:53200` | Metrics, structured log aggregation, OTLP traces | Local host only |
| **PostgreSQL / PgBouncer** | `:55432` / `:56432` | `auth_db`, `catalog_db`, `inventory_db`, `order_db`, `notification_db` | Local host only |
| **Redis / Redpanda Kafka** | `:56379` / `:19092` | Cache/rate limits/waiting room & external Kafka listener | Local host only |
| **Adminer DB UI** | <http://127.0.0.1:8088/> | Loopback-only database browser (`127.0.0.1`) | Loopback only |

---

## Environment Configuration (`.env.example`)

All default settings live in [.env.example](.env.example). **Docker Compose** uses service hostnames (`pgbouncer:6432`, `redis:6379`, `redpanda:9092`, `prometheus:9090`) internally; `.env.example` provides local-host defaults for direct `go run` / `cmd/*` processes.

| Category | Variable | Default (`.env.example`) | Description |
| :--- | :--- | :--- | :--- |
| **Eval & Mode** | `APP_ENV`, `LOG_LEVEL` | `local`, `info` | Runtime mode and JSON `slog` verbosity |
| | `ENABLE_EVAL_ENDPOINTS` | `true` | Enables `POST /api/eval/setup` and `GET /api/auth/demo-credentials` (`/ops` demo login card). Set `false` outside grading! |
| **Service Ports** | `GATEWAY_PORT`, `FRONTEND_PORT` | `8080`, `53000` | Traefik entrypoint (`:8080`) and Next.js port (`:53000` host -> `:3000` container) |
| | `CATALOG_PORT`, `INVENTORY_PORT`, `ORDER_PORT`, `AUTH_PORT`, `OPS_PORT` | `8081`, `8082`, `8083`, `8084`, `8085` | Internal Go HTTP ports behind Traefik |
| **PostgreSQL & PgBouncer** | `POSTGRES_HOST`, `POSTGRES_PORT`, `PGBOUNCER_PORT` | `localhost`, `55432`, `56432` | DB cluster and PgBouncer transaction pool (`pool_mode=transaction`, `max_connections=250` on PG) |
| | `AUTH_DB_DSN`, `CATALOG_DB_DSN`, `INVENTORY_DB_DSN`, `ORDER_DB_DSN`, `NOTIFICATION_DB_DSN` | `postgres://blinkut:...@localhost:55432/<db>?sslmode=disable` | Database-per-service DSNs (`pgx/v5`) |
| | `DB_MAX_CONNS`, `DB_MIN_CONNS`, `DB_DISABLE_PREPARED_CACHE` | `25`, `4`, `false` | Pool bounds & prepared statement compatibility (`MAX_PREPARED_STATEMENTS=250` in PgBouncer) |
| **Auth & Security** | `JWT_SECRET`, `JWT_TTL_SECONDS` | `blinkut_jwt_dev_secret_change_in_prod`, `86400` | HS256 signing secret & token TTL |
| | `INTERNAL_SERVICE_TOKEN` | `blinkut_internal_dev_token` | Shared token for `order -> inventory/catalog` and `ops -> inventory/catalog` internal calls |
| | `PAYMENT_WEBHOOK_SECRET`, `WEBHOOK_TOLERANCE_SECONDS` | `whsec_aiopen_r2_test`, `300` | HMAC-SHA256 webhook verification secret & `±300s` replay window |
| | `ADMIN_EMAIL`, `ADMIN_PASSWORD` | `ops@blinkut.local`, `blinkut-ops-dev` | Bootstrap operator credentials on `/ops` |
| **Mock Payment** | `MOCK_PAYMENT_AUTO_CALLBACK`, `MOCK_PAYMENT_DELAY_MS`, `MOCK_PAYMENT_FAILURE_RATE` | `false`, `250`, `0.0` | Set `false` for deterministic evaluator `/api/payments/webhook` calls; `true` triggers auto delayed callback |
| **Inventory & Expiry** | `RESERVATION_TTL_SECONDS`, `COMMITTING_DEADLINE_SECONDS` | `300`, `900` | 5-min active hold TTL; 15-min stuck-commit reconciliation window |
| | `EXPIRY_POLL_INTERVAL_MS`, `EXPIRY_BATCH_SIZE` | `1000`, `100` | `expiry-worker` sweep cadence & `FOR UPDATE SKIP LOCKED` batch size |
| | `DROP_START_AT`, `PER_USER_RESERVE_CAP` | `""`, `0` | Optional Phase 6 drop launch timestamp & per-user active SKU unit cap (`0` = disabled) |
| **Redpanda & Outbox** | `REDPANDA_BROKERS`, `OUTBOX_POLL_INTERVAL_MS`, `OUTBOX_BATCH_SIZE` | `localhost:19092`, `150`, `100` | Broker addrs and outbox batch polling |
| | `OUTBOX_WORKER_INDEX`, `OUTBOX_WORKER_COUNT`, `CONSUMER_MAX_ATTEMPTS` | `0`, `1`, `5` | Hash-partitioned outbox workers + retry ceiling before `*.dlq` |
| **Notifications** | `MAILPIT_SMTP_HOST`, `MAILPIT_SMTP_PORT`, `NOTIFICATION_FROM_EMAIL`, `NOTIFICATION_POLL_MS` | `localhost`, `1025`, `orders@blinkut.local`, `250` | Local SMTP delivery + async outbox polling interval |
| **Redis & Admission** | `REDIS_ADDR`, `REDIS_PASSWORD`, `REDIS_POOL_SIZE` | `localhost:56379`, `""`, `64` | Redis client settings |
| | `CATALOG_CACHE_TTL_SECONDS`, `CATALOG_FALLBACK_MAX_CONCURRENT` | `30`, `64` | Cache-aside TTL (`+0..5s` jitter) & coalesced DB fallback bulkhead |
| | `RATE_CATALOG_CAPACITY` / `_REFILL_PER_SEC` | `5000` / `3500` | Catalog rate bucket |
| | `RATE_RESERVE_CAPACITY` / `_REFILL_PER_SEC` | `15` / `1.0` | Per-user reservation rate limit |
| | `RATE_CHECKOUT_CAPACITY` / `_REFILL_PER_SEC` | `15` / `0.5` | Per-user checkout rate limit |
| | `WAITING_ROOM_MAX_INFLIGHT`, `INVENTORY_LOCAL_BULKHEAD`, `WAITING_ROOM_LEASE_MS`, `WAITING_ROOM_QUEUE_TTL_MS`, `WAITING_ROOM_DRAIN_PER_SEC` | `24`, `32`, `5000`, `30000`, `100` | Flash waiting-room concurrency caps & `Retry-After` queueing |
| | `CHECKOUT_MAX_CONCURRENT` | `150` | Order checkout service bulkhead |
| **Observability** | `GRAFANA_PORT`, `PROMETHEUS_PORT`, `LOKI_PORT`, `TEMPO_PORT` | `3001`, `59090`, `53100`, `53200` | Host observability ports & `ops-mcp` query targets (`PROMETHEUS_URL`, `LOKI_URL`, `TEMPO_URL`) |

<details>
<summary><strong>Click to expand: complete <code>.env.example</code> file (106 lines)</strong></summary>

```dotenv
# Environment
APP_ENV=local
LOG_LEVEL=info
ENABLE_EVAL_ENDPOINTS=true

# Service Ports (internal)
AUTH_PORT=8084
CATALOG_PORT=8081
INVENTORY_PORT=8082
ORDER_PORT=8083
GATEWAY_PORT=8080

# PostgreSQL (database-per-service on local Postgres instance)
POSTGRES_HOST=localhost
POSTGRES_PORT=55432
POSTGRES_USER=blinkut
POSTGRES_PASSWORD=blinkut_dev_password
POSTGRES_SSLMODE=disable

AUTH_DB_DSN=postgres://blinkut:blinkut_dev_password@localhost:55432/auth_db?sslmode=disable
CATALOG_DB_DSN=postgres://blinkut:blinkut_dev_password@localhost:55432/catalog_db?sslmode=disable
INVENTORY_DB_DSN=postgres://blinkut:blinkut_dev_password@localhost:55432/inventory_db?sslmode=disable
ORDER_DB_DSN=postgres://blinkut:blinkut_dev_password@localhost:55432/order_db?sslmode=disable
NOTIFICATION_DB_DSN=postgres://blinkut:blinkut_dev_password@localhost:55432/notification_db?sslmode=disable

# Pool & PgBouncer compatibility
DB_MAX_CONNS=25
DB_MIN_CONNS=4
DB_DISABLE_PREPARED_CACHE=false

# Internal Service URLs & Auth
CATALOG_SERVICE_URL=http://localhost:8081
INVENTORY_SERVICE_URL=http://localhost:8082
ORDER_SERVICE_URL=http://localhost:8083
AUTH_SERVICE_URL=http://localhost:8084
INTERNAL_SERVICE_TOKEN=blinkut_internal_dev_token

# Security & Payments
JWT_SECRET=blinkut_jwt_dev_secret_change_in_prod
JWT_TTL_SECONDS=86400
PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test
WEBHOOK_TOLERANCE_SECONDS=300
ORDER_SELF_URL=http://localhost:8083

# Mock Payment Provider
MOCK_PAYMENT_AUTO_CALLBACK=false
MOCK_PAYMENT_DELAY_MS=250
MOCK_PAYMENT_FAILURE_RATE=0.0

# Inventory & Expiry Worker
RESERVATION_TTL_SECONDS=300
COMMITTING_DEADLINE_SECONDS=900
EXPIRY_POLL_INTERVAL_MS=1000
EXPIRY_BATCH_SIZE=100

# Event Streaming (Redpanda) & Outbox
REDPANDA_BROKERS=localhost:19092
OUTBOX_POLL_INTERVAL_MS=150
OUTBOX_BATCH_SIZE=100
OUTBOX_WORKER_INDEX=0
OUTBOX_WORKER_COUNT=1
CONSUMER_MAX_ATTEMPTS=5

# Notifications (Mailpit + Local Push/SMS)
MAILPIT_SMTP_HOST=localhost
MAILPIT_SMTP_PORT=1025
NOTIFICATION_FROM_EMAIL=orders@blinkut.local
NOTIFICATION_POLL_MS=250

# Phase 3: Redis, PgBouncer, Rate Limiting & Flash Waiting Room
REDIS_ADDR=localhost:56379
REDIS_PASSWORD=
REDIS_POOL_SIZE=64
PGBOUNCER_PORT=56432
CATALOG_CACHE_TTL_SECONDS=30
CATALOG_FALLBACK_MAX_CONCURRENT=64
RATE_CATALOG_CAPACITY=5000
RATE_CATALOG_REFILL_PER_SEC=3500
RATE_RESERVE_CAPACITY=15
RATE_RESERVE_REFILL_PER_SEC=1.0
RATE_CHECKOUT_CAPACITY=15
RATE_CHECKOUT_REFILL_PER_SEC=0.5
WAITING_ROOM_MAX_INFLIGHT=24
INVENTORY_LOCAL_BULKHEAD=32
WAITING_ROOM_LEASE_MS=5000
WAITING_ROOM_QUEUE_TTL_MS=30000
WAITING_ROOM_DRAIN_PER_SEC=100
CHECKOUT_MAX_CONCURRENT=150

# Phase 4-5: Observability, Admin Ops & Frontend Ports
OPS_PORT=8085
FRONTEND_PORT=53000
GRAFANA_PORT=3001
PROMETHEUS_PORT=59090
LOKI_PORT=53100
TEMPO_PORT=53200
ADMIN_EMAIL=ops@blinkut.local
ADMIN_PASSWORD=blinkut-ops-dev

# Phase 6: AI Ops Telemetry, Drop Window & Per-User Cap
PROMETHEUS_URL=http://localhost:59090
LOKI_URL=http://localhost:53100
TEMPO_URL=http://localhost:53200
DROP_START_AT=
PER_USER_RESERVE_CAP=0
```

</details>

---

## Test Logins & Demo Access

| Role / Surface | Where | Credentials / Flow | Notes & Active Guardrails |
| :--- | :--- | :--- | :--- |
| **Admin Operator** | `/ops` (`POST /api/auth/login`) | Email: `ops@blinkut.local`<br>Password: `blinkut-ops-dev` | **Auto-filled directly inside `#ops-password`** + displayed on the **Evaluation Demo Mode Active** card **only when `ENABLE_EVAL_ENDPOINTS=true`** (`GET /api/auth/demo-credentials`). Protected by IP rate limit (`15/min`), restock cap (`<= 10,000`/call), single-flight burst lock (`20s` timeout), and `2s` DLQ cooldown. |
| **Shopper Guest** | `/` (`POST /api/auth/guest`) | 1-click auto-minted guest JWT in browser session | Rate-limited (`20` burst, `1/sec` refill per IP). Supports registration (`POST /api/auth/register`) & email login too. |
| **Eval Harness Users** | `POST /api/eval/setup` | Input: `{"store_id", "product_id", "stock", "users"}`<br>Output: `{"users": [{"id", "token"}]}` | Active only when `ENABLE_EVAL_ENDPOINTS=true`. Atomically seeds `inventory_db` + `catalog_db`, clears Redis caches & waiting-room state, and mints valid customer JWTs. |
| **Grafana Dashboard** | `http://localhost:3001` | No login needed (anonymous `Viewer`) | Local-only Docker port (`3001`); not routed via Traefik `:8080`. |

<details>
<summary><strong>Try the end-to-end eval & signed payment webhook flow manually (PowerShell / Bash)</strong></summary>

1. Seed `5` units and mint `2` shopper tokens:
   ```bash
   curl -s -X POST http://localhost:8080/api/eval/setup \
     -H "Content-Type: application/json" \
     -d '{"store_id":"store_12","product_id":"product_45","stock":5,"users":2}'
   ```
2. Read catalog:
   ```bash
   curl -s http://localhost:8080/api/stores/store_12/products
   ```
3. Reserve (`201 Created`, or `409` on stockout, or `429` + `Retry-After`):
   ```bash
   curl -s -X POST http://localhost:8080/api/cart/reserve \
     -H "Authorization: Bearer <TOKEN_1>" \
     -H "Content-Type: application/json" \
     -d '{"store_id":"store_12","product_id":"product_45","qty":1}'
   ```
4. Checkout with `Idempotency-Key`:
   ```bash
   curl -s -X POST http://localhost:8080/api/checkout \
     -H "Authorization: Bearer <TOKEN_1>" \
     -H "Idempotency-Key: chk-demo-001" \
     -H "Content-Type: application/json" \
     -d '{"reservation_id":"<RESERVATION_ID>"}'
   ```
5. Send signed payment webhook (`secret = whsec_aiopen_r2_test`) and verify `CONFIRMED`:
   ```bash
   TS=$(date +%s)
   BODY='{"event_id":"evt_pay_1","event_type":"payment.succeeded","order_id":"<ORDER_ID>","payment_id":"pay_1","status":"SUCCEEDED"}'
   SIG=$(printf '%s.%s' "$TS" "$BODY" | openssl dgst -sha256 -hmac "whsec_aiopen_r2_test" | awk '{print $2}')
   curl -s -X POST http://localhost:8080/api/payments/webhook \
     -H "Content-Type: application/json" \
     -H "X-Signature: t=$TS,v1=$SIG" \
     -d "$BODY"
   curl -s http://localhost:8080/api/orders/<ORDER_ID> -H "Authorization: Bearer <TOKEN_1>"
   ```

</details>

---

## Required Contracts & MCP Tools

### Exact HTTP API Endpoints (OpenAPI v3.1 served at `/docs`)

| Method & Endpoint | Auth | Role / Contract Behavior |
| :--- | :--- | :--- |
| `POST /api/eval/setup` | Env-gated (`ENABLE_EVAL_ENDPOINTS=true`) | Accepts `{"store_id", "product_id", "stock", "users"}`; resets pair atomically across Inventory, Catalog, and Redis; returns `{"users": [{"id", "token"}]}`. |
| `GET /api/stores/:storeId/products` | Public | CQRS read model with jittered Redis cache-aside (`30s + 0..5s`), singleflight coalescing, and bounded DB fallback (`CATALOG_FALLBACK_MAX_CONCURRENT=64`). |
| `POST /api/cart/reserve` | Shopper JWT | Accepts `{"store_id", "product_id", "qty"}` (plus optional multi-item `items` array sorted to prevent deadlocks). Returns `201` with `{"reservation_id", "status", "expires_at"}`, `409` when sold out, `429` + integer `Retry-After` under rate/waiting-room shedding. |
| `POST /api/checkout` | Shopper JWT + `Idempotency-Key` | Accepts `{"reservation_id"}`, validates ownership (`reservation.user_id == jwt.user_id`), claims `ACTIVE -> COMMITTING`, prices server-side, returns `{"id", "status", ...}`. |
| `POST /api/payments/webhook` | `X-Signature` HMAC | Verifies constant-time `X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>` (`whsec_aiopen_r2_test`), replay window, and duplicate `event_id` before confirming order & stock. |
| `GET /api/orders/:id` | Shopper JWT | Returns order details including `status` (`CONFIRMED` once paid, `CANCELLED` on failed/compensated flow), `items`, and `saga_steps`. |
| `GET /api/auth/demo-credentials` | Public | Returns `{"demo_mode": false}` when eval disabled; returns configured demo operator login & limits (`Cache-Control: no-store`) when `ENABLE_EVAL_ENDPOINTS=true`. |
| `GET /api/stores/nearest-available` | Public | Bonus: returns nearest active dark stores carrying stock for `product_id`, `lat`, `lng`. |
| `GET /api/stores/:storeId/events` | Public (SSE) | Real-time catalog stock delta stream pushed on projection updates. |
| `GET` / `DELETE /api/cart/reservations/:id` | Shopper JWT | Inspect or release an `ACTIVE` hold cleanly back to `available_stock`. |
| `GET /api/cart/waiting-room` | Shopper JWT | Inspect flash waiting-room queue position & depth (`admission:queue:store:{id}:product:{id}`). |
| `GET /api/orders` | Shopper JWT | Returns authenticated shopper's recent order history (`limit <= 50`). |
| `POST /api/admin/inventory/restock` | Admin JWT | Atomically adds `1..10,000` units to `(store_id, product_id)` and emits `InventoryRestocked`. |
| `GET`/`POST /api/admin/ops/*` | Admin JWT | `overview`, `reconcile`, `inventory`, `restock-suggestions`, `analyze`, `notifications`, `simulate/burst`, `simulate/dlq`, `dlq`, `dlq/replay`. |

### Exact `ops-mcp` Read-Only Tools (`cmd/ops-mcp`)

All 12 tools registered in [internal/ops/mcp/server.go](internal/ops/mcp/server.go) operate strictly read-only over JSON-RPC 2.0 (`stdio` & `POST /mcp`):

| MCP Tool Name | Data Source | Grounded Telemetry Purpose |
| :--- | :--- | :--- |
| `get_service_health` | Prometheus `up` | Up/down health across all Go APIs, workers, and Redpanda |
| `get_request_rate` | Prometheus | Measured HTTP requests/sec (RPS) per service over `window` |
| `get_error_rate` | Prometheus | Measured `409`, `429`, and `5xx` error/rejection rates over `window` |
| `get_latency_percentiles` | Prometheus | `p50`, `p95`, `p99` HTTP latency (ms) by service |
| `get_consumer_lag` | Prometheus | `consumer_dlq_total` + `pgx` DB pool utilization |
| `get_outbox_backlog` | Postgres `outbox_events` | Pending count & oldest unpublished event age per service DB |
| `get_inventory_invariants` | `inventory_db`, `order_db`, `catalog_db` | Proves `total_stock = available + reserved + sold` & zero cross-DB drift |
| `get_failed_sagas` | `order_db` | Recent `CANCELLED`, `INVENTORY_CONFIRMATION_FAILED`, or stalled `COMMITTING` sagas |
| `get_dlq_summary` | Redpanda `*.dlq` | Pending message counts & JSON previews across DLQ topics |
| `get_recent_errors` | Loki | Structured JSON `WARN`/`ERROR` logs with `correlation_id` & `trace_id` |
| `get_restock_suggestions` | `inventory_db` (`inventory_movements`) | Velocity-based burn rate, ETA to stockout, and restock recommendations |
| `analyze_incident` | Prometheus + Loki + Tempo + DB | Answers operator incident questions (e.g. *"why did checkout errors spike?"*) strictly from observed signals |

---

## Feature Status

| Req | Requirement | Status | Implementation & Verification Anchor |
| :--- | :--- | :--- | :--- |
| **M1** | Services, OpenAPI + AsyncAPI/JSON Schemas, JWT auth | **Done** | [contracts/openapi/blinkut-v1.yaml](contracts/openapi/blinkut-v1.yaml), [contracts/events/asyncapi.yaml](contracts/events/asyncapi.yaml), `/docs`, `contracts/contracts_test.go` |
| **M2** | Reserve, confirm & release with TTL, `0` oversell | **Done** | `CHECK (total_stock = available_stock + reserved_stock + sold_stock)`, `ReserveInventoryStock` conditional SQL, `expiry-worker` `FOR UPDATE SKIP LOCKED` |
| **M3** | Checkout saga, signed HMAC webhooks, idempotency & compensation | **Done** | [internal/order/application/service.go](internal/order/application/service.go), `idempotency_keys`, `saga_steps`, constant-time `whsec_aiopen_r2_test` verification, late-webhook refund compensation |
| **M4** | Outbox (no dual writes), idempotent consumers, per-SKU order, replay | **Done** | `outbox_events` per service DB, hash-partitioned `cmd/outbox-publisher` (`store_id:product_id` key), `processed_events` tx dedup, `cmd/replay` |
| **M5** | Spike protection: rate limiting, waiting room, coalesced cache fallback | **Done** | [pkg/cache/ratelimit.go](pkg/cache/ratelimit.go), [pkg/cache/waiting_room.go](pkg/cache/waiting_room.go), [internal/catalog/cachestore/redis_cache.go](internal/catalog/cachestore/redis_cache.go) (`CATALOG_FALLBACK_MAX_CONCURRENT=64`) |
| **M6** | Load test script (`k6`) run on stack reporting `0` oversell | **Done** | `tests/load/{catalog,reservation,checkout,flash-sale}.js` + recorded numbers in [docs/benchmarks/phase3-k6-report.md](docs/benchmarks/phase3-k6-report.md) |
| **M7** | Observability + AI Ops MCP (`correlation_id`, RED metrics, logs, traces) | **Done** | Prometheus + Loki + Promtail + OTel/Tempo + Grafana dashboards (`:3001`) + [internal/ops/mcp/server.go](internal/ops/mcp/server.go) |
| **G1** | Chaos tests (kill consumer mid-flow, stop Redis, stop broker) | **Done** | [tests/chaos/chaos_test.go](tests/chaos/chaos_test.go) (`TestChaos_KillConsumerMidFlowAndRecover`, `TestChaos_StopRedisCatalogDegradesGracefully`, `TestChaos_BrokerOutageOutboxAccumulatesAndDrains`) |
| **G2** | Dead-letter queues (`*.dlq`) + CLI & `/ops` replay UI | **Done** | `*.dlq` topics (`1s -> 5s -> 30s -> 2m -> 10m` 5-attempt backoff), [cmd/replay](cmd/replay), interactive replay & synthetic injector on `/ops` |
| **Bonus 1** | Fulfill from nearest dark store with stock | **Done** | `GET /api/stores/nearest-available` + Storefront `Switch to nearest dark store` banner on stockout |
| **Bonus 2** | Restock suggestions from sales velocity | **Done** | `GET /api/admin/ops/restock-suggestions` (`inventory_movements` burn rate + ETA to stockout + `/ops` 1-click restock) |
| **Bonus 3** | Kubernetes & Helm manifests | **Done** | [deploy/kubernetes/blinkut-base.yaml](deploy/kubernetes/blinkut-base.yaml) & Helm chart [deploy/helm/blinkut](deploy/helm/blinkut) (`values-prod.yaml`, HPA, PDB, NetworkPolicy) |
| **UI / Ops** | Shopper UX (`/`), multi-SKU holds, My Orders, Alerts, `/ops` Demo Card & Caps | **Done** | Next.js `/` (mobile responsive, SSE + 4s poll fallback, multi-item `reservation_items`, Web Notification API pop-ups) & `/ops` (pre-filled gated credentials + burst/restock safety limits) |
| **Scale Note** | Bucketed inventory (`store_id, product_id, bucket_id`) / multi-DB sharding | **Documented** | Redis Waiting Room reduced single-SKU `p95` from `586.56ms` to `51.98ms` (`< 250ms` target), so single-row conditional SQL stayed optimal; see [ARCHITECTURE.md](ARCHITECTURE.md#engineering-trade-offs) for bucket sharding trigger |

---

## Tests & Measured Results

### A. Verified Unit, Build & Contract Suite (Executed Directly After Final Edits)

| Verification Command | Scope Covered | Result |
| :--- | :--- | :--- |
| `gofmt -s -l cmd pkg internal contracts` | All Go packages & OpenAPI contract tests | **Clean (0 formatting diffs)** |
| `go vet ./cmd/... ./pkg/... ./internal/... ./contracts/...` | Static analysis across all services & domains | **Passed (exit `0`)** |
| `go build ./cmd/...` | Compiles all **13** service, worker, and CLI binaries | **Passed (exit `0`)** |
| `go test -count=1 ./pkg/... ./internal/... ./contracts/...` | Non-cached unit, state-machine, MCP, analyzer, simulator, demo-credentials gating, restock cap, and schema contract tests | **Passed (`26` tested packages `ok`, `0` failures; remaining interface/repo/sqlcdb packages `[no test files]`*)** |
| `npm --prefix frontend run typecheck` (`tsc --noEmit`) | TypeScript strict typecheck across `/` & `/ops` | **Passed (exit `0`)** |
| `npm --prefix frontend run build` (`next build`) | Optimized Next.js `15.2.8` production bundle (`/`, `/_not-found`, `/ops`) | **Passed (exit `0`)** |

*\*Note: On Windows host shells without CGO/`gcc`, `-race` is skipped locally and runs in Linux CI (`.github/workflows/ci.yml`) via `go test -race ./...`.*

### B. Recorded Phase 3 `k6` Load Benchmarks (Windows Docker Desktop, PgBouncer + Redis)

> All metrics below are exact measured outputs recorded in [docs/benchmarks/phase3-k6-report.md](docs/benchmarks/phase3-k6-report.md) (`scripts/benchmark.ps1` running `grafana/k6:latest` against Traefik `http://traefik:8080`, followed immediately by `go run ./cmd/reconcile`). Raw summary JSONs live alongside the report in `docs/benchmarks/`.

| Scenario | Traffic Profile | Requests | Achieved RPS | `p50` | `p90` | `p95` | Business Outcomes & Target | Unexpected Error Rate |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | :--- | ---: |
| [`catalog.js`](tests/load/catalog.js) | `3,000` RPS constant arrival (`20s`) | `60,003` | **`2,995.42/s`** | `1.90ms` | `3.26ms` | **`4.28ms`** | `p(95) < 100ms` **PASS** (`60,001` `200 OK`) | **`0.00%`** |
| [`reservation.js`](tests/load/reservation.js) | `1,000` RPS on **1 hot SKU**, `1,000` stock (`15s`) | `15,002` | **`997.60/s`** | `3.42ms` | `5.86ms` | **`51.98ms`** | `p(95) < 250ms` **PASS** · `1,000` holds, `8,970` `409`, `5,031` `429 Retry-After`, **`0` oversell** | **`0.00%`** |
| [`checkout.js`](tests/load/checkout.js) | `10 -> 120` VUs end-to-end saga (`20s`) | `54,767` | **`2,730.38/s`** | `7.70ms` | `18.61ms` | **`41.08ms`** | **`1,120` `CONFIRMED`**, `50,286` expected `409`/`429` | **`0.00%`** |
| [`flash-sale.js`](tests/load/flash-sale.js) | `2,400` catalog/s + `600` buyer/s (`20s`) | `60,795` | **`2,965.22/s`** | `9.93ms` | `41.85ms` | **`89.46ms`** *(catalog `46.48ms`)* | Catalog `p(95) < 100ms` **PASS** · `952` confirmed, `11,049` `429` shed | **`0.00%`** |

**Post-Load Reconciliation (`go run ./cmd/reconcile` 3s after `flash-sale.js`):**
- `total_inventory_rows`: **`15,007`** | `invariant_violations`: **`0`** | `reservation_drifts`: **`0`** | `sold_order_drifts`: **`0`** | `catalog_lagging_rows`: **`0`**

### C. Integration, Concurrency & Chaos Suites (`make test-integration`, Requires Docker)

| Suite File | Key Scenarios Covered |
| :--- | :--- |
| [concurrency_test.go](tests/concurrency/concurrency_test.go), [release_test.go](tests/concurrency/release_test.go) | `TestConcurrencyZeroOversell10000For1000` (`10,000` concurrent requests competing for `1,000` stock), `TestExpiryVsClaimRace`, `TestUserCannotReleaseDuringPayment` |
| [chaos_test.go](tests/chaos/chaos_test.go) | `TestChaos_StopRedisCatalogDegradesGracefully`, `TestChaos_KillConsumerMidFlowAndRecover` (`G1`), `TestChaos_BrokerOutageOutboxAccumulatesAndDrains` |
| `tests/integration/*.go` | `TestEvalSetupReserveCheckoutWebhookOrderConfirmed`, `TestOutboxToRedpandaProjectionSyncAndDedup`, `TestConsumerDLQAndReplay` (`G2`), `TestNotificationDedupAndReconciliation`, `TestRedisCacheAsideInvalidationAndFallback`, `TestRateLimiterWaitingRoomAndBreakerBehavior`, `TestOrderCheckoutBulkheadShedsExcessWith429`, `TestPhase4_GuestAuthDocsMetricsAndSSE`, `TestPhase5_AdminEnsureRestockAndOpsAuthGuard`, `TestPhase6_NearestStoreVelocityRestockCapDropAndMCP` |

---

## Zero-Budget Public Deployment & Security

1. **Expose only Traefik (`:8080`) publicly with Cloudflare Quick Tunnel (`$0`):**
   ```powershell
   docker compose up -d --build --wait
   cloudflared tunnel --url http://localhost:8080
   ```
   All storefront pages (`/`), ops console (`/ops`), API docs (`/docs`), SSE streams, and webhook callbacks work over **one HTTPS domain with zero CORS headers needed**. Postgres, PgBouncer, Redis, Redpanda, Mailpit, Prometheus, Loki, Tempo, and Grafana remain off the public tunnel URL.
2. **Active Host & Container Abuse Protections:**
   - Auth endpoints (`login`, `register`, `guest`) enforce Redis IP token-bucket limits (`429 Retry-After`).
   - Admin ops mutations (`reconcile`, `dlq/replay`, `simulate/burst`, `simulate/dlq`) require admin JWT + Redis per-admin/IP throttling.
   - `RunFlashDropBurst` holds an `atomic.Bool` single-flight mutex (`429 SIMULATOR_BUSY`, `20s` timeout); `InjectDLQPoison` has a `2s` cooldown; `Restock` rejects `> 10,000` units/request.
3. **Post-Eval Hardening:** Stop `cloudflared`, set `ENABLE_EVAL_ENDPOINTS=false` (immediately disables `/api/eval/setup` and strips credentials from `/api/auth/demo-credentials`), and rotate `JWT_SECRET` + `ADMIN_PASSWORD` for permanent deployments (detailed in [docs/runbooks/zero-budget-deployment.md](docs/runbooks/zero-budget-deployment.md)).

---

## AI Usage Log

> Transparent record of how AI coding/image assistants were used in building Blinkut and how every output was verified.

| Area / Artifact | Tool / Agent Used | What Was Assisted | Human & Mechanical Verification Applied |
| :--- | :--- | :--- | :--- |
| **Go Backend & Distributed Core** | Antigravity (Gemini) | Implemented Go Chi services/workers, transactional outbox publisher, `pgx` repositories, `ops-mcp` tools, & rate/waiting-room limiters | Verified via `gofmt`, `go vet`, `go build ./cmd/...`, unit tests (`go test -count=1`), `contracts_test.go`, Testcontainers tests, and live `k6` + `cmd/reconcile` runs |
| **Frontend UI & Network Resilience** | Antigravity (Gemini) + design skills | Built Next.js 15 Storefront (`/`), `/ops` control plane, responsive layout, SSE + 4s fallback polling, session rehydration, and gated demo-login card | Audited with `tsc --noEmit`, `next build`, Playwright/manual visual checks, and `sloplint.mjs` |
| **Product Photography & Visual Assets** | Image-generator subagents | Generated contact-sheet studio packshots & ops illustrations sliced into local `.webp` assets under `frontend/public/images/` (`prepare-images.mjs`) | Visually inspected output frames and verified fixed aspect ratios via `next/image` |
| **Load Tests, Benchmarks & Docs** | Antigravity (Gemini) | Authored `tests/load/*.js`, benchmark automation (`scripts/benchmark.ps1`), OpenAPI/AsyncAPI specs, and Markdown docs (`README.md`, `ARCHITECTURE.md`) | Cross-checked every recorded benchmark number directly against `docs/benchmarks/*-summary.json` and live source files |
