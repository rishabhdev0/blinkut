-- name: ForceResetInventory :one
INSERT INTO inventory (
    store_id, product_id, total_stock, available_stock, reserved_stock, sold_stock, version, updated_at
) VALUES ($1, $2, $3, $3, 0, 0, 1, NOW())
ON CONFLICT (store_id, product_id) DO UPDATE SET
    total_stock = EXCLUDED.total_stock,
    available_stock = EXCLUDED.available_stock,
    reserved_stock = 0,
    sold_stock = 0,
    version = inventory.version + 1,
    updated_at = NOW()
RETURNING store_id, product_id, total_stock, available_stock, reserved_stock, sold_stock, version, updated_at;

-- name: SeedInventoryIfMissing :exec
INSERT INTO inventory (
    store_id, product_id, total_stock, available_stock, reserved_stock, sold_stock, version, updated_at
) VALUES ($1, $2, $3, $3, 0, 0, 1, NOW())
ON CONFLICT (store_id, product_id) DO NOTHING;

-- name: ReleaseActiveReservationsForPair :exec
UPDATE reservations
SET status = 'RELEASED',
    updated_at = NOW()
WHERE store_id = $1
  AND product_id = $2
  AND status IN ('ACTIVE', 'COMMITTING');

-- name: GetInventory :one
SELECT store_id, product_id, total_stock, available_stock, reserved_stock, sold_stock, version, updated_at
FROM inventory
WHERE store_id = $1 AND product_id = $2;

-- name: ReserveInventoryStock :one
UPDATE inventory
SET available_stock = available_stock - $1,
    reserved_stock = reserved_stock + $1,
    version = version + 1,
    updated_at = NOW()
WHERE store_id = $2
  AND product_id = $3
  AND available_stock >= $1
RETURNING store_id, product_id, total_stock, available_stock, reserved_stock, sold_stock, version, updated_at;

-- name: ConfirmInventoryStock :one
UPDATE inventory
SET reserved_stock = reserved_stock - $1,
    sold_stock = sold_stock + $1,
    version = version + 1,
    updated_at = NOW()
WHERE store_id = $2
  AND product_id = $3
  AND reserved_stock >= $1
RETURNING store_id, product_id, total_stock, available_stock, reserved_stock, sold_stock, version, updated_at;

-- name: ReleaseInventoryStock :one
UPDATE inventory
SET available_stock = available_stock + $1,
    reserved_stock = reserved_stock - $1,
    version = version + 1,
    updated_at = NOW()
WHERE store_id = $2
  AND product_id = $3
  AND reserved_stock >= $1
RETURNING store_id, product_id, total_stock, available_stock, reserved_stock, sold_stock, version, updated_at;

-- name: AddInventoryStock :one
UPDATE inventory
SET total_stock = total_stock + $1,
    available_stock = available_stock + $1,
    version = version + 1,
    updated_at = NOW()
WHERE store_id = $2 AND product_id = $3
RETURNING store_id, product_id, total_stock, available_stock, reserved_stock, sold_stock, version, updated_at;

-- name: InsertReservation :one
INSERT INTO reservations (
    id, user_id, store_id, product_id, quantity, status, expires_at
) VALUES ($1, $2, $3, $4, $5, $6, NOW() + (sqlc.arg(ttl_ms)::BIGINT * INTERVAL '1 millisecond'))
RETURNING id, user_id, store_id, product_id, quantity, status, order_id, expires_at, committing_deadline, created_at, updated_at;

-- name: InsertReservationItem :exec
INSERT INTO reservation_items (reservation_id, product_id, quantity)
VALUES ($1, $2, $3);

-- name: GetReservation :one
SELECT id, user_id, store_id, product_id, quantity, status, order_id, expires_at, committing_deadline, created_at, updated_at
FROM reservations
WHERE id = $1;

-- name: GetReservationForUpdate :one
SELECT id, user_id, store_id, product_id, quantity, status, order_id, expires_at, committing_deadline, created_at, updated_at, NOW()::TIMESTAMPTZ AS db_now
FROM reservations
WHERE id = $1
FOR UPDATE;

-- name: ClaimReservationForCommit :one
UPDATE reservations
SET status = 'COMMITTING',
    order_id = $2,
    committing_deadline = NOW() + (sqlc.arg(committing_ttl_ms)::BIGINT * INTERVAL '1 millisecond'),
    updated_at = NOW()
WHERE id = $1
RETURNING id, user_id, store_id, product_id, quantity, status, order_id, expires_at, committing_deadline, created_at, updated_at;

-- name: UpdateReservationStatus :one
UPDATE reservations
SET status = $2,
    updated_at = NOW()
WHERE id = $1
RETURNING id, user_id, store_id, product_id, quantity, status, order_id, expires_at, committing_deadline, created_at, updated_at;

-- name: FindExpiredActiveReservationsForUpdate :many
SELECT id, user_id, store_id, product_id, quantity, status, order_id, expires_at, committing_deadline, created_at, updated_at
FROM reservations
WHERE status = 'ACTIVE'
  AND expires_at <= NOW()
ORDER BY expires_at ASC
LIMIT $1
FOR UPDATE SKIP LOCKED;

-- name: FindTimedOutCommittingReservationsForUpdate :many
SELECT id, user_id, store_id, product_id, quantity, status, order_id, expires_at, committing_deadline, created_at, updated_at
FROM reservations
WHERE status = 'COMMITTING'
  AND committing_deadline IS NOT NULL
  AND committing_deadline <= NOW()
ORDER BY committing_deadline ASC
LIMIT $1
FOR UPDATE SKIP LOCKED;

-- name: InsertMovement :exec
INSERT INTO inventory_movements (id, store_id, product_id, reservation_id, movement_type, quantity)
VALUES ($1, $2, $3, $4, $5, $6);

-- name: InsertInventoryOutbox :exec
INSERT INTO outbox_events (
    id, aggregate_type, aggregate_id, aggregate_version, event_type, schema_version, payload
) VALUES ($1, $2, $3, $4, $5, $6, $7);

-- name: ListInvariantViolations :many
SELECT store_id, product_id, total_stock, available_stock, reserved_stock, sold_stock
FROM inventory
WHERE available_stock < 0
   OR reserved_stock < 0
   OR sold_stock < 0
   OR total_stock <> (available_stock + reserved_stock + sold_stock);
