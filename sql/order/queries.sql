-- name: InsertIdempotencyKey :execrows
INSERT INTO idempotency_keys (user_id, operation, key, request_hash, state, expires_at)
VALUES ($1, $2, $3, $4, 'IN_PROGRESS', $5)
ON CONFLICT (user_id, operation, key) DO NOTHING;

-- name: GetIdempotencyKeyForUpdate :one
SELECT user_id, operation, key, request_hash, response_status, response_body, state, created_at, expires_at
FROM idempotency_keys
WHERE user_id = $1 AND operation = $2 AND key = $3
FOR UPDATE;

-- name: CompleteIdempotencyKey :exec
UPDATE idempotency_keys
SET state = 'COMPLETED',
    response_status = $4,
    response_body = $5
WHERE user_id = $1 AND operation = $2 AND key = $3;

-- name: DeleteIdempotencyKey :exec
DELETE FROM idempotency_keys
WHERE user_id = $1 AND operation = $2 AND key = $3;

-- name: CreateOrder :one
INSERT INTO orders (id, user_id, store_id, reservation_id, status, total_amount_paise, failure_reason)
VALUES ($1, $2, $3, $4, $5, $6, $7)
RETURNING id, user_id, store_id, reservation_id, status, total_amount_paise, failure_reason, created_at, updated_at;

-- name: CreateOrderItem :exec
INSERT INTO order_items (order_id, product_id, quantity, unit_price_paise)
VALUES ($1, $2, $3, $4);

-- name: GetOrder :one
SELECT id, user_id, store_id, reservation_id, status, total_amount_paise, failure_reason, created_at, updated_at
FROM orders
WHERE id = $1;

-- name: GetOrderForUpdate :one
SELECT id, user_id, store_id, reservation_id, status, total_amount_paise, failure_reason, created_at, updated_at
FROM orders
WHERE id = $1
FOR UPDATE;

-- name: GetOrderItems :many
SELECT order_id, product_id, quantity, unit_price_paise
FROM order_items
WHERE order_id = $1;

-- name: UpdateOrderStatus :one
UPDATE orders
SET status = $2,
    failure_reason = $3,
    updated_at = NOW()
WHERE id = $1
RETURNING id, user_id, store_id, reservation_id, status, total_amount_paise, failure_reason, created_at, updated_at;

-- name: CreatePayment :one
INSERT INTO payments (id, order_id, provider, status, amount_paise, external_ref)
VALUES ($1, $2, $3, $4, $5, $6)
RETURNING id, order_id, provider, status, amount_paise, external_ref, created_at, updated_at;

-- name: GetPaymentByOrderIDForUpdate :one
SELECT id, order_id, provider, status, amount_paise, external_ref, created_at, updated_at
FROM payments
WHERE order_id = $1
FOR UPDATE;

-- name: UpdatePaymentStatus :one
UPDATE payments
SET status = $2,
    external_ref = CASE WHEN sqlc.arg(external_ref)::TEXT <> '' THEN sqlc.arg(external_ref)::TEXT ELSE external_ref END,
    updated_at = NOW()
WHERE order_id = $1
RETURNING id, order_id, provider, status, amount_paise, external_ref, created_at, updated_at;

-- name: InsertPaymentEvent :execrows
INSERT INTO payment_events (event_id, order_id, payment_id, event_type, raw_payload)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (event_id) DO NOTHING;

-- name: InsertSagaStep :exec
INSERT INTO saga_steps (id, order_id, step_name, status, detail)
VALUES ($1, $2, $3, $4, $5);

-- name: ListSagaStepsByOrderID :many
SELECT id, order_id, step_name, status, detail, created_at
FROM saga_steps
WHERE order_id = $1
ORDER BY created_at ASC;

-- name: NextOrderOutboxVersion :one
SELECT (COALESCE(MAX(aggregate_version), 0) + 1)::BIGINT AS next_version
FROM outbox_events
WHERE aggregate_type = 'order' AND aggregate_id = $1;

-- name: InsertOrderOutbox :exec
INSERT INTO outbox_events (
    id, aggregate_type, aggregate_id, aggregate_version, event_type, schema_version, payload
) VALUES ($1, $2, $3, $4, $5, $6, $7);
