CREATE TABLE IF NOT EXISTS inventory (
    store_id TEXT NOT NULL,
    product_id TEXT NOT NULL,
    total_stock BIGINT NOT NULL CHECK (total_stock >= 0),
    available_stock BIGINT NOT NULL CHECK (available_stock >= 0),
    reserved_stock BIGINT NOT NULL DEFAULT 0 CHECK (reserved_stock >= 0),
    sold_stock BIGINT NOT NULL DEFAULT 0 CHECK (sold_stock >= 0),
    version BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (store_id, product_id),
    CHECK (total_stock = available_stock + reserved_stock + sold_stock)
);

CREATE TABLE IF NOT EXISTS reservations (
    id TEXT PRIMARY KEY,
    user_id TEXT NOT NULL,
    store_id TEXT NOT NULL,
    product_id TEXT NOT NULL,
    quantity BIGINT NOT NULL CHECK (quantity > 0),
    status VARCHAR(30) NOT NULL CHECK (
        status IN ('ACTIVE', 'COMMITTING', 'CONFIRMED', 'EXPIRED', 'RELEASED')
    ),
    order_id TEXT,
    expires_at TIMESTAMPTZ NOT NULL,
    committing_deadline TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_reservation_expiry
ON reservations(expires_at)
WHERE status = 'ACTIVE';

CREATE INDEX IF NOT EXISTS idx_reservation_committing_deadline
ON reservations(committing_deadline)
WHERE status = 'COMMITTING';

CREATE INDEX IF NOT EXISTS idx_reservation_user
ON reservations(user_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_reservation_active_pair
ON reservations(store_id, product_id)
WHERE status IN ('ACTIVE', 'COMMITTING');

CREATE TABLE IF NOT EXISTS reservation_items (
    reservation_id TEXT NOT NULL REFERENCES reservations(id) ON DELETE CASCADE,
    product_id TEXT NOT NULL,
    quantity BIGINT NOT NULL CHECK (quantity > 0),
    PRIMARY KEY (reservation_id, product_id)
);

CREATE TABLE IF NOT EXISTS inventory_movements (
    id TEXT PRIMARY KEY,
    store_id TEXT NOT NULL,
    product_id TEXT NOT NULL,
    reservation_id TEXT,
    movement_type VARCHAR(30) NOT NULL CHECK (
        movement_type IN ('SEED', 'RESERVE', 'CONFIRM', 'RELEASE', 'EXPIRE', 'RESTOCK', 'EVAL_RESET')
    ),
    quantity BIGINT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_inventory_movements_pair
ON inventory_movements(store_id, product_id, created_at DESC);

CREATE TABLE IF NOT EXISTS outbox_events (
    id TEXT PRIMARY KEY,
    aggregate_type VARCHAR(100) NOT NULL,
    aggregate_id TEXT NOT NULL,
    aggregate_version BIGINT NOT NULL,
    event_type VARCHAR(100) NOT NULL,
    schema_version INT NOT NULL DEFAULT 1,
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at TIMESTAMPTZ,
    attempts INT NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_inventory_outbox_pending
ON outbox_events(created_at)
WHERE published_at IS NULL;

CREATE TABLE IF NOT EXISTS processed_events (
    consumer_name TEXT NOT NULL,
    event_id TEXT NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (consumer_name, event_id)
);
