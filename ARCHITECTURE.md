# Blinkut — System Architecture, Data Model & Engineering Trade-Offs

> **Core Invariant:** Availability displayed to shoppers may be **eventually consistent**, but **inventory reservations, checkout claims, expiry sweeps, and order confirmations are strictly atomic and linearizable in PostgreSQL**:
> $$\text{total\_stock} = \text{available\_stock} + \text{reserved\_stock} + \text{sold\_stock} \quad (\text{all columns } \ge 0,\; 0\text{ oversell})$$

Companion specs: [docs/architecture/architecture-spec.md](docs/architecture/architecture-spec.md) · [contracts/openapi/blinkut-v1.yaml](contracts/openapi/blinkut-v1.yaml) · [contracts/events/asyncapi.yaml](contracts/events/asyncapi.yaml) · [docs/benchmarks/phase3-k6-report.md](docs/benchmarks/phase3-k6-report.md)

---

## Table of Contents

1. [End-to-End Service Topology](#end-to-end-service-topology)
2. [Critical Request & Consistency Flows](#critical-request--consistency-flows)
3. [Data Model (PostgreSQL, Redis, Redpanda)](#data-model-postgresql-redis-redpanda)
4. [Required Endpoints & `ops-mcp` Tools](#required-endpoints--ops-mcp-tools)
5. [Engineering Trade-Offs](#engineering-trade-offs)
6. [Verified Test & Load-Test Numbers](#verified-test--load-test-numbers)

---

## End-to-End Service Topology

```mermaid
flowchart LR
    subgraph Ingress["Single Entrypoint (:8080 / Cloudflare Tunnel)"]
        Client["Web / Mobile / Eval / k6"] --> Traefik["Traefik Gateway (:8080)"]
    end

    subgraph AppLayer["Frontend & Go Stateless APIs"]
        Traefik -->|"/ , /ops"| Next["Next.js 15 Frontend (:3000)"]
        Traefik -->|"/api/auth/* , /api/eval/setup"| Auth["cmd/auth (:8084)"]
        Traefik -->|"/api/stores/* , /docs"| Catalog["cmd/catalog (:8081)"]
        Traefik -->|"/api/cart/* , /api/admin/inventory/*"| Inventory["cmd/inventory (:8082)"]
        Traefik -->|"/api/checkout , /api/orders/* , /api/payments/webhook"| Order["cmd/order (:8083)"]
        Traefik -->|"/api/admin/ops/*"| Ops["cmd/ops (:8085)"]
    end

    subgraph FastLayer["Redis 7 & PgBouncer"]
        Redis[("Redis 7 (:6379) Cache + Rate Limits + Waiting Room")]
        PGB["PgBouncer (:6432 transaction pool)"]
    end

    Auth --> Redis
    Catalog --> Redis
    Inventory --> Redis
    Ops --> Redis

    Auth --> PGB
    Catalog --> PGB
    Inventory --> PGB
    Order --> PGB
    Ops --> PGB

    subgraph Storage["PostgreSQL 17 (Database-per-Service)"]
        AuthDB[("auth_db")]
        CatDB[("catalog_db")]
        InvDB[("inventory_db")]
        OrdDB[("order_db")]
        NotDB[("notification_db")]
    end

    PGB --> AuthDB
    PGB --> CatDB
    PGB --> InvDB
    PGB --> OrdDB
    PGB --> NotDB

    subgraph AsyncWorkers["Async Reliability & Reconciliation"]
        Outbox["cmd/outbox-publisher"]
        Redpanda[("Redpanda v24.3 (:9092)")]
        Proj["cmd/projection-worker"]
        Notif["cmd/notification-worker"]
        Exp["cmd/expiry-worker"]
        Mailpit["Mailpit SMTP (:1025)"]
    end

    CatDB --> Outbox
    InvDB --> Outbox
    OrdDB --> Outbox
    Outbox -->|"aggregate-ordered publish"| Redpanda
    Redpanda -->|"inventory.events.v1"| Proj
    Proj --> CatDB
    Proj -->|"invalidate version & SSE"| Redis
    Redpanda -->|"order.events.v1"| Notif
    Notif --> NotDB
    Notif --> Mailpit
    Exp -->|"FOR UPDATE SKIP LOCKED"| InvDB

    subgraph Telemetry["Observability & Read-Only AI Ops"]
        Prom["Prometheus (:9090)"]
        Loki["Loki (:3100)"]
        Tempo["Tempo (:3200)"]
        Grafana["Grafana (:3001)"]
        MCP["cmd/ops-mcp (Read-Only MCP)"]
    end

    Prom --> Grafana
    Loki --> Grafana
    Tempo --> Grafana
    Prom --> MCP
    Loki --> MCP
    Tempo --> MCP
    PGB --> MCP
```

---

## Critical Request & Consistency Flows

### 1. Atomic Reservation & Expiry vs. Checkout Race Resolution

```mermaid
sequenceDiagram
    autonumber
    participant U as Shopper / Eval
    participant R as Redis Gate (Token Bucket + Waiting Room)
    participant I as Inventory Service
    participant DB as inventory_db (PostgreSQL)
    participant E as expiry-worker

    U->>R: POST /api/cart/reserve {store_id, product_id, qty}
    alt Rate limit or Waiting Room saturated
        R-->>U: 429 Too Many Requests (Retry-After: N)
    else Admitted with bounded lease
        R->>I: Forward within local bulkhead (32)
        I->>DB: BEGIN TX (sort multi-item SKUs asc to prevent deadlocks)
        DB->>DB: Optional idempotency check (reservation_idempotency)
        DB->>DB: UPDATE inventory SET available = available - q, reserved = reserved + q WHERE available >= q
        alt Zero rows updated
            DB-->>I: 0 rows
            I->>DB: ROLLBACK
            I-->>U: 409 Conflict (INSUFFICIENT_STOCK)
        else Rows updated cleanly
            DB->>DB: INSERT reservations ('ACTIVE'), reservation_items, inventory_movements, outbox_events
            I->>DB: COMMIT
            I-->>U: 201 Created {reservation_id, status: ACTIVE, expires_at}
        end
    end

    Note over DB,E: Critical Concurrency Boundary at TTL = 5 min
    par Checkout claims before expiry
        I->>DB: SELECT ... FROM reservations WHERE id = $1 FOR UPDATE
        DB-->>I: status = 'ACTIVE' -> UPDATE status = 'COMMITTING' (+ deadline)
    and Expiry sweep scans expired holds
        E->>DB: SELECT id FROM reservations WHERE status='ACTIVE' AND expires_at<=NOW() LIMIT 100 FOR UPDATE SKIP LOCKED
        Note right of E: Committed ACTIVE -> COMMITTING rows are skipped/re-verified inside TX; never double-sold
    end
```

### 2. Checkout Saga & Compensation State Machine

```mermaid
stateDiagram-v2
    [*] --> PENDING: POST /api/checkout + Idempotency-Key
    PENDING --> RESERVATION_CLAIMED: Claim ACTIVE -> COMMITTING on inventory_db
    PENDING --> CANCELLED: Reservation missing / expired / not owned
    RESERVATION_CLAIMED --> PAYMENT_PENDING: Price from catalog_db + create payment record
    PAYMENT_PENDING --> PAYMENT_SUCCEEDED: Signed webhook verified (HMAC-SHA256)
    PAYMENT_PENDING --> PAYMENT_FAILED: Signed failure webhook or gateway decline
    PAYMENT_SUCCEEDED --> INVENTORY_CONFIRMED: Confirm COMMITTING -> CONFIRMED + sold_stock += q
    INVENTORY_CONFIRMED --> CONFIRMED: Persist OrderConfirmed in order_db outbox_events
    PAYMENT_FAILED --> CANCELLED: Compensate -> release reservation back to available_stock
    PAYMENT_SUCCEEDED --> INVENTORY_CONFIRMATION_FAILED: Transient error or hold already expired
    INVENTORY_CONFIRMATION_FAILED --> INVENTORY_CONFIRMED: Idempotent retry succeeds
    INVENTORY_CONFIRMATION_FAILED --> CANCELLED: Permanent failure / late webhook -> REFUND_REQUIRED + Release
    CONFIRMED --> [*]
    CANCELLED --> [*]
```

### 3. Transactional Outbox, Ordered Projections & Dead-Letter Replay

```mermaid
flowchart LR
    DB[(Service DB TX)] -->|"Same DB commit"| OutboxTbl["outbox_events (published_at IS NULL)"]
    OutboxTbl -->|"Partitioned worker poll (aggregate_id)"| Pub["cmd/outbox-publisher"]
    Pub -->|"Key = store_id:product_id or order_id"| Broker[("Redpanda v24.3 (4 partitions)")]

    Broker -->|"inventory.events.v1"| Proj["projection-worker"]
    Proj -->|"Single TX: processed_events + conditional version update"| CatDB[("catalog_db.store_products")]
    Proj -->|"INCR catalog:store:{id}:ver + PUBLISH sse"| Redis[(Redis 7)]

    Broker -->|"order.events.v1"| Notif["notification-worker"]
    Notif -->|"Backoff: 1s -> 5s -> 30s -> 2m -> 10m (5 max)"| Providers["Mailpit SMTP / Push / SMS"]
    Notif -->|"Attempts exhausted"| DLQ[("*.dlq Topic")]
    DLQ -->|"cmd/replay or /ops DLQ Replay"| Broker
```

---

## Data Model (PostgreSQL, Redis, Redpanda)

### Database-per-Service Entity Relationships (`migrations/*/`)

```mermaid
erDiagram
    AUTH_USERS {
        text id PK
        text email UK
        text role "customer | admin"
    }

    CAT_STORES {
        text id PK
        text name
        text city
        double lat
        double lng
        boolean active
    }
    CAT_PRODUCTS {
        text id PK
        text name
        text category
        bigint price_paise "CHECK > 0"
        boolean is_hot
    }
    CAT_STORE_PRODUCTS {
        text store_id PK,FK
        text product_id PK,FK
        bigint available_stock "CHECK >= 0"
        text availability "IN_STOCK | LOW_STOCK | SOLD_OUT"
        bigint stock_version
    }

    INV_INVENTORY {
        text store_id PK
        text product_id PK
        bigint total_stock
        bigint available_stock
        bigint reserved_stock
        bigint sold_stock
        bigint version
    }
    INV_RESERVATIONS {
        text id PK
        text user_id
        text store_id
        text product_id
        bigint quantity "CHECK > 0"
        varchar status "ACTIVE | COMMITTING | CONFIRMED | EXPIRED | RELEASED"
        text order_id
        timestamptz expires_at
        timestamptz committing_deadline
    }
    INV_RESERVATION_ITEMS {
        text reservation_id PK,FK
        text product_id PK
        bigint quantity "CHECK > 0"
    }
    INV_MOVEMENTS {
        text id PK
        text store_id
        text product_id
        varchar movement_type "SEED | RESERVE | CONFIRM | RELEASE | EXPIRE | RESTOCK | EVAL_RESET"
        bigint quantity
    }

    ORD_ORDERS {
        text id PK
        text user_id
        text store_id
        text reservation_id UK
        varchar status
        bigint total_amount_paise
    }
    ORD_ORDER_ITEMS {
        text order_id PK,FK
        text product_id PK
        bigint quantity
        bigint unit_price_paise
    }
    ORD_PAYMENTS {
        text id PK
        text order_id UK,FK
        varchar status "PENDING | SUCCEEDED | FAILED | REFUND_REQUIRED | REFUNDED"
        bigint amount_paise
    }
    ORD_PAYMENT_EVENTS {
        text event_id PK
        text order_id
        text event_type
        jsonb raw_payload
    }
    ORD_IDEMPOTENCY_KEYS {
        text user_id PK
        varchar operation PK
        varchar key PK
        text request_hash
        varchar state "IN_PROGRESS | COMPLETED | FAILED"
    }

    NOTIF_JOBS {
        text id PK
        text order_id
        varchar channel "email | push | sms"
        text dedup_key UK
        varchar status "PENDING | RETRYING | DELIVERED | DEAD_LETTERED"
        int attempts
    }

    CAT_STORES ||--o{ CAT_STORE_PRODUCTS : stocks
    CAT_PRODUCTS ||--o{ CAT_STORE_PRODUCTS : listed_in
    INV_RESERVATIONS ||--o{ INV_RESERVATION_ITEMS : holds
    ORD_ORDERS ||--o{ ORD_ORDER_ITEMS : contains
    ORD_ORDERS ||--|| ORD_PAYMENTS : paid_by
```

### Authoritative Database Schemas & Invariants

<details>
<summary><strong>Click to expand exact table inventory & invariants across all 5 PostgreSQL databases</strong></summary>

| Logical DB | Migration File | Tables & Key Constraints / Indexes |
| :--- | :--- | :--- |
| **`auth_db`** | [`migrations/auth/001_init.sql`](migrations/auth/001_init.sql) | `users(id, email UNIQUE, name, password_hash, role CHECK IN ('customer','admin'), created_at)` |
| **`catalog_db`** | [`migrations/catalog/001_init.sql`](migrations/catalog/001_init.sql) | `stores(id, name, city, zone, lat, lng, active)`, `products(id, name, category, unit, price_paise CHECK > 0, is_hot, image_url)`, `store_products(store_id, product_id, available_stock >= 0, availability IN ('IN_STOCK','LOW_STOCK','SOLD_OUT'), stock_version)`, `outbox_events`, `processed_events` |
| **`inventory_db`** | [`migrations/inventory/001_init.sql`](migrations/inventory/001_init.sql) & [`002_idempotency.sql`](migrations/inventory/002_idempotency.sql) | `inventory(PRIMARY KEY (store_id, product_id), CHECK (total_stock = available_stock + reserved_stock + sold_stock), CHECK all >= 0)`, `reservations`, partial index `idx_reservation_expiry (WHERE status = 'ACTIVE')`, `idx_reservation_committing_deadline`, `reservation_items`, `reservation_idempotency`, `inventory_movements`, `outbox_events`, `processed_events` |
| **`order_db`** | [`migrations/order/001_init.sql`](migrations/order/001_init.sql) | `orders(id, reservation_id UNIQUE, status CHECK 8 states)`, `order_items`, `payments(order_id UNIQUE)`, `payment_events(event_id PK)`, `idempotency_keys(PRIMARY KEY (user_id, operation, key))`, `saga_steps`, `outbox_events`, `processed_events` |
| **`notification_db`** | [`migrations/notification/001_init.sql`](migrations/notification/001_init.sql) | `notification_jobs(id, channel IN ('email','push','sms'), dedup_key UNIQUE, status IN ('PENDING','RETRYING','DELIVERED','DEAD_LETTERED'), attempts, max_attempts=5)`, `idx_notification_jobs_due`, `delivery_attempts`, `processed_events` |

</details>

### Core SQL Atomic Stock Guard ([`sql/inventory/queries.sql`](sql/inventory/queries.sql))

```sql
-- Reserve: executed inside TX alongside reservations, reservation_items, and outbox_events INSERTs
UPDATE inventory
SET available_stock = available_stock - $1,
    reserved_stock  = reserved_stock  + $1,
    version         = version + 1,
    updated_at      = NOW()
WHERE store_id = $2
  AND product_id = $3
  AND available_stock >= $1
RETURNING store_id, product_id, total_stock, available_stock, reserved_stock, sold_stock, version, updated_at;
```

Zero updated rows never cause silent partial reserves: the service inspects existence (`404 INVENTORY_NOT_FOUND` vs `409 INSUFFICIENT_STOCK`) and rolls back the entire transaction (so multi-SKU `ReserveBasket` calls are all-or-nothing, sorted ascending by `product_id` to prevent lock-order deadlocks).

### Redis Keyspace ([`pkg/cache/`](pkg/cache/) & [`internal/catalog/cachestore/redis_cache.go`](internal/catalog/cachestore/redis_cache.go))

| Key Pattern / Channel | Purpose | Mechanism |
| :--- | :--- | :--- |
| `catalog:store:{storeId}:ver` | Store generation counter | Incremented on projection commit -> instant O(1) list cache invalidation |
| `catalog:store:{storeId}:page:{page}:l{limit}:o{offset}:v{ver}` | Cached paginated store catalog | Cache-aside JSON with `30s + 0..5s` jittered TTL & singleflight coalescing |
| `catalog:product:{storeId}:{productId}` | Product lookup / version cache | Version-guarded updates reject out-of-order writes |
| `catalog:sse:{storeId}` | Redis Pub/Sub channel | Pushes stock delta notifications to SSE clients cleanly across replicas |
| `admission:store:{storeId}:product:{productId}` | Active in-flight waiting room counter | Bounded concurrency gate (`WAITING_ROOM_MAX_INFLIGHT=24`) |
| `admission:queue:store:{storeId}:product:{productId}` | Waiting room queue sorted set | Orders excess burst callers FIFO (`Retry-After` guidance) without holding PG conns |
| `rate:user:{userId}:{op}` & `rate:ip:{ip}:{op}` | Atomic token buckets | Lua token-bucket check on Catalog, Reserve, Checkout, Auth IP, and Ops admin actions |

### Redpanda Topics ([`contracts/events/asyncapi.yaml`](contracts/events/asyncapi.yaml))

| Topic | Partitions | Partition Key | Events / Consumers |
| :--- | :---: | :--- | :--- |
| `inventory.events.v1` | 4 | `store_id:product_id` | `InventoryReserved`, `InventoryReleased`, `InventoryConfirmed`, `InventoryRestocked` -> `projection-worker` |
| `order.events.v1` | 4 | `order_id` | `OrderCreated`, `OrderConfirmed`, `OrderCancelled` -> `notification-worker` |
| `payment.events.v1` | 4 | `order_id` | `PaymentSucceeded`, `PaymentFailed`, `PaymentRefunded` |
| `catalog.events.v1` | 4 | `store_id:product_id` | `ProductUpdated`, `StoreProductUpdated` |
| `notification.events.v1` | 4 | `order_id` | `NotificationRequested`, `NotificationDelivered`, `NotificationFailed` |
| `inventory.events.v1.dlq`, `order.events.v1.dlq`, `notification.events.v1.dlq` | 4 | Original partition key | Wrapped in `DLQEnvelope` (`original_event_id`, `original_topic`, `consumer`, `attempts`, `error_code`, `original_payload`) |

---

## Required Endpoints & `ops-mcp` Tools

All external route names and MCP tool names are contract-verified in [`contracts/contracts_test.go`](contracts/contracts_test.go) and [`internal/ops/mcp/`](internal/ops/mcp/):

- **Evaluation & Auth:** `POST /api/eval/setup` *(env-gated via `ENABLE_EVAL_ENDPOINTS=true`)*, `GET /api/auth/demo-credentials`, `POST /api/auth/guest`, `POST /api/auth/login`, `POST /api/auth/register`
- **Shopper Core Contracts:**
  - `GET /api/stores/:storeId/products`
  - `POST /api/cart/reserve`
  - `POST /api/checkout` *(requires `Idempotency-Key`)*
  - `POST /api/payments/webhook` *(`X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`, `whsec_aiopen_r2_test`)*
  - `GET /api/orders/:id`
- **Bonus & Operations Endpoints:** `GET /api/stores/nearest-available`, `GET /api/stores/:storeId/events`, `GET`/`DELETE /api/cart/reservations/:id`, `GET /api/cart/waiting-room`, `GET /api/orders`, `POST /api/admin/inventory/restock`, `GET /api/admin/ops/overview`, `POST /api/admin/ops/reconcile`, `GET /api/admin/ops/inventory`, `GET /api/admin/ops/restock-suggestions`, `POST /api/admin/ops/analyze`, `GET /api/admin/ops/notifications`, `POST /api/admin/ops/simulate/burst`, `POST /api/admin/ops/simulate/dlq`, `GET /api/admin/ops/dlq`, `POST /api/admin/ops/dlq/replay`, `/docs`, `/health/live`, `/health/ready`, `/metrics`
- **Exact `ops-mcp` Tools (12 Read-Only JSON-RPC Tools in [`server.go`](internal/ops/mcp/server.go#L75-L120)):**
  - `get_service_health`, `get_request_rate`, `get_error_rate`, `get_latency_percentiles`, `get_consumer_lag`, `get_outbox_backlog`, `get_inventory_invariants`, `get_failed_sagas`, `get_dlq_summary`, `get_recent_errors`, `get_restock_suggestions`, `analyze_incident`

---

## Engineering Trade-Offs

| Decision Area | Chosen Approach | Alternative Considered | Rationale & Measured Outcome |
| :--- | :--- | :--- | :--- |
| **Inventory Lock Control** | Single-row conditional PostgreSQL `UPDATE ... WHERE available_stock >= $1` gated upfront by Redis Lua waiting room (`WAITING_ROOM_MAX_INFLIGHT=24`) + local bulkhead (`32`) | Unbounded direct PostgreSQL concurrency or multi-bucket SKU sharding (`bucket_id`) upfront | Direct `128`-slot concurrency caused a row-lock convoy in `k6` (`p95 = 586.56ms`). Tightening waiting-room admission to `24` cut single-SKU `p95` **`11.3x` to `51.98ms`** with **`0` oversell**. Bucket sharding remains straightforward if per-store contention ever exceeds Postgres single-row throughput. |
| **Database Topology** | Single PostgreSQL 17 cluster with **5 strictly isolated logical databases** (`auth_db`, `catalog_db`, `inventory_db`, `order_db`, `notification_db`) behind **PgBouncer (`transaction` mode)** | 5 separate Postgres instances on day one vs shared tables in one schema | Enforces strict schema boundaries (`no cross-DB joins` in app transactions) at `$0` / low RAM while isolating connection churn (`DEFAULT_POOL_SIZE=40`, `MAX_DB_CONNECTIONS=120`). Splitting a hot DB (e.g. `inventory_db`) onto dedicated hosts only requires changing `INVENTORY_DB_DSN`. |
| **Catalog Consistency** | Redis cache-aside (`30s` TTL + `0..5s` jitter) keyed by monotonically bumped `catalog:store:{id}:ver` + O(1) Redpanda `projection-worker` invalidation + coalesced `64`-slot DB fallback | Dual-write Redis from `inventory` TX or uncached direct Postgres reads | Dual writes drift on network faults. Store-versioned keys let `projection-worker` invalidate every paginated list page atomically (`INCR`) with zero `SCAN`/`DEL` storms, while keeping Catalog `p95 = 4.28ms` at `2,995.42 RPS` and returning `200 OK` if Redis is stopped. |
| **Event Delivery** | Transactional `outbox_events` inside each service DB TX + aggregate-partitioned `cmd/outbox-publisher` + idempotent `processed_events` tx table | Direct Kafka publish after DB commit, or Debezium Kafka Connect cluster | Eliminates dual-write divergence and avoids running JVM/Kafka Connect inside the `$0` RAM budget while guaranteeing partition ordering (`store_id:product_id`) and exact replay semantics (`cmd/replay`). |
| **Multi-Item Baskets** | Unified `ReserveBasket` locking sorted unique `product_id`s inside 1 transaction + `reservation_items` | Separate independent reservations per cart item | Sorting SKUs prevents AB/BA PostgreSQL deadlocks when two shoppers reserve intersecting festival items concurrently, guaranteeing all-or-nothing basket atomicity. |
| **Rate-Limit Failure Mode** | Fail-open on Redis network failure for rate limiters (logged), **fail-closed on PostgreSQL** for stock writes & checkout idempotency | Fail-closed everywhere on Redis outage | If Redis blips, `inventory_db` conditional `UPDATE` + `INVENTORY_LOCAL_BULKHEAD` still strictly preserve `0` oversell and Catalog falls back to bounded DB queries (`TestChaos_StopRedisCatalogDegradesGracefully`). |
| **Demo Exposure vs. Host Safety** | Dynamic `GET /api/auth/demo-credentials` gated strictly by `ENABLE_EVAL_ENDPOINTS=true` + Redis IP limits + single-flight `20s` burst lock + `10,000` restock cap | Hardcoded UI secrets or unauthenticated admin endpoints | Evaluators can open `/` and `/ops` cleanly without hunting `.env` files when demo mode is active, while flipping `ENABLE_EVAL_ENDPOINTS=false` removes every password from HTTP responses without rebuilding Next.js. |

---

## Verified Test & Load-Test Numbers

1. **Unit, Domain, Handler & Contract Verification (Executed Directly on Repo After Final Edits):**
   - `gofmt -s -l cmd pkg internal contracts`: **clean (`0` unformatted files)**
   - `go vet ./cmd/... ./pkg/... ./internal/... ./contracts/...`: **passed (`0` issues)**
   - `go build ./cmd/...`: **all 13 binaries compiled (`auth`, `catalog`, `expiry-worker`, `inventory`, `notification-worker`, `ops`, `ops-mcp`, `order`, `outbox-publisher`, `projection-worker`, `reconcile`, `replay`, `seed`)**
   - `go test -count=1 ./pkg/... ./internal/... ./contracts/...`: **passed across all `26` packages containing tests** (`0` failures; pure interface/repository/sqlcdb subpackages reported `[no test files]`; `-race` runs in Linux CI where CGO/`gcc` is present).
   - `npm --prefix frontend run typecheck` + `npm --prefix frontend run build`: **passed** (`/`, `/_not-found`, `/ops`, exit `0`).
2. **Recorded Phase 3 `k6` Benchmarks & Cross-DB Reconciliation ([docs/benchmarks/phase3-k6-report.md](docs/benchmarks/phase3-k6-report.md)):**
   - **Catalog Read (`3,000` RPS target):** **`2,995.42 req/s`**, `p50 = 1.90ms`, `p95 = 4.28ms`, `0.00%` unexpected errors.
   - **Hot-SKU Reservation (`1,000` RPS on `1,000` stock):** **`997.60 req/s`**, `p50 = 3.42ms`, `p95 = 51.98ms`, `1,000` created / `8,970` `409` / `5,031` `429 Retry-After` / **`0` oversell**.
   - **Full Checkout Saga (`reserve -> checkout -> HMAC webhook -> GET order`):** **`2,730.38 req/s`**, `p50 = 7.70ms`, `p95 = 41.08ms`, **`1,120` `CONFIRMED`**, `0.00%` unexpected errors.
   - **Mixed Flash-Sale Drop (`2,400` catalog/s + `600` buyer/s):** **`2,965.22 req/s`**, overall `p95 = 89.46ms` (`46.48ms` catalog), `952` confirmed orders, `11,049` `429` shed, `0.00%` unexpected errors.
   - **Post-Load Reconciliation (`go run ./cmd/reconcile`):** `15,007` audited rows -> **`0` invariant violations, `0` reservation drifts, `0` sold/order drifts, `0` lagging catalog rows**.
