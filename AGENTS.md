# Blinkut — Project Memory & Engineering Standards

These rules are persistent for the `Blinkut` workspace. Never write code outside `C:\Users\ASUS\OneDrive\Desktop\Blinkut`.

## 1. Core Architectural Principle

Availability shown to customers may be **eventually consistent**, but **inventory reservation and order confirmation must be strongly consistent**.
Always prove: `total_stock = available_stock + reserved_stock + sold_stock` (all `>= 0`) with **0 oversell**.

## 2. Frozen Tech Stack (`$0` Budget)

- **API Gateway:** Traefik (single entrypoint serving Next.js `/` and Go `/api/*`)
- **Backend Services & Workers:** Go (`go1.27+`) + Chi, `pgx/v5` + `sqlc`
- **Database & Pooling:** PostgreSQL (database-per-service: `catalog_db`, `inventory_db`, `order_db`, `notification_db`) + PgBouncer (transaction mode: disable implicit `pgx` prepared statement cache or enable PgBouncer prepared statements)
- **Cache & Rate Limiting:** Redis (cache-aside with jittered TTL, singleflight coalescing, atomic token-bucket rate limits, flash waiting room)
- **Event Streaming:** Redpanda (Kafka-compatible), transactional outbox per service DB, partition key `store_id:product_id`, `processed_events` deduplication
- **Notifications & Payments:** Mailpit + local Push/SMS provider (no paid keys); mock payment provider using `PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test`
- **Frontend:** Next.js + TypeScript (Shopper UI `/` first, Operations UI `/ops` second; must adhere to `.agents/skills/hallmark`, `.agents/skills/design-taste-frontend`, and `.agents/skills/taste-copywriting`)
- **Observability & AI Ops:** Prometheus (RED + business metrics), Loki (structured JSON logs with `correlation_id` + `trace_id`), OpenTelemetry + Tempo, Grafana, and read-only `ops-mcp` server + deterministic telemetry analyzer
- **Testing & Deploy:** `go test -race`, Testcontainers, `k6`, Docker Compose, Kubernetes + Helm, GitHub Actions, OpenAPI + AsyncAPI/JSON Schema

## 3. Non-Negotiable API & Eval Contracts

- **ID types:** Use `TEXT` / `VARCHAR(128)` for `store_id`, `product_id`, `user_id`, `reservation_id`, and `order_id` so non-UUID test IDs (e.g. `store_12`, `product_45`) work everywhere.
- `POST /api/eval/setup` *(env-flagged via `ENABLE_EVAL_ENDPOINTS=true`)*:
  - Body: `{"store_id", "product_id", "stock", "users"}` -> returns `{"users": [{"id", "token"}]}` with valid JWTs.
  - Must atomically reset/upsert `(store_id, product_id)` stock, clear stale active reservations for that pair, sync/seed `catalog_db`, and invalidate/warm Redis immediately.
- `GET /api/stores/:storeId/products`: CQRS catalog read; stays available (with bounded DB fallback) even when inventory/Redis degrades.
- `POST /api/cart/reserve` *(JWT auth)*:
  - Body: `{"store_id", "product_id", "qty"}` -> returns `{"reservation_id"}` (plus `status`, `expires_at`).
  - Returns `409 Conflict` when sold out; `429 Too Many Requests` with integer `Retry-After` header when shedding load.
- `POST /api/checkout` *(JWT auth + `Idempotency-Key` header)*:
  - Body: `{"reservation_id"}` -> returns order with `id` and `status`.
  - Validates ownership (`reservation.user_id == jwt.user_id`), claims reservation (`ACTIVE -> COMMITTING`), computes price server-side.
- `POST /api/payments/webhook` *(no user JWT)*:
  - Header: `X-Signature: t=<unix_seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw_body>")>` (constant-time compare, timestamp window check, duplicate event deduplication).
  - Deployment secret: `whsec_aiopen_r2_test`.
- `GET /api/orders/:id` *(JWT auth)*: Returns order including `status` (`CONFIRMED` once paid).

## 4. Senior Engineering Bar (Evaluated by AI & Senior Reviewers)

Write **zero** dead, no-op, or placeholder code. Every file, type, and dependency must carry real behavior.

- **SOLID & Correctness First:** Design around clear domain boundaries before abstracting. Prefer simple, explicit Go structs and narrow consumer-defined interfaces over premature frameworks. Keep `pkg/` strictly for infrastructure/contracts—never centralize domain logic there.
- **Naming:** Use crisp, unambiguous names (`ReserveStock`, `ClaimForCommit`, `ExpiryWorker`, `IdempotencyStore`). Avoid vague names (`Manager`, `Helper`, `Util`, `Data`) and noisy abbreviations.
- **Go Principles:** Propagate `context.Context` with explicit timeouts; wrap errors with context (`fmt.Errorf("reserve stock: %w", err)`); map typed domain errors cleanly to HTTP status codes; handle graceful shutdown via `signal.NotifyContext`; avoid goroutine leaks and data races (`go test -race ./...`).
- **Database Engineering Principles:** Database-per-service isolation; schema `CHECK` invariants; atomic conditional updates (never read-modify-write for stock); `FOR UPDATE SKIP LOCKED` for worker batches; **never hold a DB transaction across HTTP/network calls**; tune connection pools and handle PgBouncer transaction pooling properly; expand-and-contract migrations.
- **Distributed Systems Principles:** Transactional outbox (no dual writes); partition outbox polling per `aggregate_id` so multi-replica publishers preserve `aggregate_version` order; idempotent consumers (`processed_events` in same tx as state mutation, commit Kafka/Redpanda offset after tx); bounded retries with jittered exponential backoff + DLQ + replay; circuit breakers and load shedding (`429 Retry-After`); propagate `correlation_id` and `trace_id` end-to-end.
- **Testing Principles:** Table-driven unit tests for domain/state machines; Testcontainers integration tests; mandatory concurrency hammer test (`10,000` requests for `1,000` units -> `0` oversell); saga timeout/late-webhook/expiry race tests; chaos tests; real `k6` runs reporting only measured numbers.

## 5. Frontend Design Rules

- **Visual identity:** Modern, energetic, clean, premium Indian quick-commerce (`₹`, `tabular-nums`, crisp light paper canvas + dark ink + one energetic accent).
- **Sticky UI:** Priority #1 is Shopper UX (`/`): sticky top store/utility bar (`--z-sticky-nav: 300`, `overflow-x: clip`), secondary sticky elements offset by `top: var(--nav-height)` (`--z-sticky: 200`), sticky desktop reservation rail + sticky mobile checkout bar with live 5-min TTL countdown and proper bottom clearance.
- **No AI slop / No fake data:** Do not invent metrics, testimonials, or fake GPS driver maps. Show real Dark-Store Dispatch Tickets driven by `GET /api/orders/:id` events. Lint and visual-check frontend builds using `.agents/skills/hallmark/scripts/sloplint.mjs` and `.agents/skills/design-taste-frontend/scripts/look.mjs`.

## 6. Strict Phased Delivery (Verify Each Phase Before Advancing)

1. **Phase 1 — Core Correctness:** Go monorepo, Postgres schemas & migrations, `Catalog`, `Inventory`, `Order/Checkout`, `Auth`, `POST /api/eval/setup`, Traefik routing, atomic reservations, TTL expiry, checkout saga + webhook HMAC, concurrency `0`-oversell tests.
2. **Phase 2 — Distributed Reliability:** Redpanda, transactional outbox publisher (order-preserving), idempotent `projection-worker` & `notification-worker` (Mailpit + local providers), retry + DLQ + replay tool, reconciliation.
3. **Phase 3 — High Traffic:** PgBouncer, Redis CQRS cache-aside + jitter + singleflight, Redis token-bucket rate limiting (`429 Retry-After`), flash waiting room, `k6` flash-sale suite (`3,000` RPS target test & benchmark report).
4. **Phase 4 — Observability & Shopper Frontend:** Prometheus RED + business metrics, Loki structured logs, OTel + Tempo traces, Grafana dashboards, Next.js Shopper Storefront (`/`) + SSE live stock deltas + OpenAPI/AsyncAPI `/docs`.
5. **Phase 5 — Ops UI, Deployment & CI/CD:** Next.js Operations Dashboard (`/ops` with invariant monitor, DLQ replay, restock actions), GitHub Actions (`fmt`, `vet`, `golangci-lint`, `go test -race`, integration, contracts, Docker build), Docker Compose + zero-budget public deployment guide (Cloudflare Tunnel), Kubernetes & Helm manifests.
6. **Phase 6 — AI Ops, Chaos & Bonuses:** Read-only `ops-mcp` server + grounded AI Ops telemetry analyzer, automated chaos experiments (`G1`), nearest-store fallback (`GET /api/stores/nearest-available`), sales-velocity restock engine, pre-drop countdown & per-user caps, optional inventory buckets if `k6` proves single-row bottleneck.

Full specification lives in [architecture-spec.md](file:///C:/Users/ASUS/OneDrive/Desktop/Blinkut/docs/architecture/architecture-spec.md).
