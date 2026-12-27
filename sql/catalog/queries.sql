-- name: UpsertStore :one
INSERT INTO stores (id, name, city, zone, lat, lng, active)
VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (id) DO UPDATE SET
    name = EXCLUDED.name,
    city = EXCLUDED.city,
    zone = EXCLUDED.zone,
    lat = EXCLUDED.lat,
    lng = EXCLUDED.lng,
    active = EXCLUDED.active
RETURNING id, name, city, zone, lat, lng, active, created_at;

-- name: EnsureStore :exec
INSERT INTO stores (id, name, city, zone, lat, lng, active)
VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (id) DO NOTHING;

-- name: GetStore :one
SELECT id, name, city, zone, lat, lng, active, created_at
FROM stores
WHERE id = $1;

-- name: ListStores :many
SELECT id, name, city, zone, lat, lng, active, created_at
FROM stores
WHERE active = TRUE
ORDER BY id ASC
LIMIT $1 OFFSET $2;

-- name: UpsertProduct :one
INSERT INTO products (id, name, category, unit, price_paise, is_hot, image_url)
VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (id) DO UPDATE SET
    name = EXCLUDED.name,
    category = EXCLUDED.category,
    unit = EXCLUDED.unit,
    price_paise = EXCLUDED.price_paise,
    is_hot = EXCLUDED.is_hot,
    image_url = EXCLUDED.image_url
RETURNING id, name, category, unit, price_paise, is_hot, image_url, created_at;

-- name: EnsureProduct :exec
INSERT INTO products (id, name, category, unit, price_paise, is_hot, image_url)
VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (id) DO NOTHING;

-- name: ForceUpsertStoreProduct :one
INSERT INTO store_products (store_id, product_id, available_stock, availability, stock_version, updated_at)
VALUES ($1, $2, $3, $4, $5, NOW())
ON CONFLICT (store_id, product_id) DO UPDATE SET
    available_stock = EXCLUDED.available_stock,
    availability = EXCLUDED.availability,
    stock_version = EXCLUDED.stock_version,
    updated_at = NOW()
RETURNING store_id, product_id, available_stock, availability, stock_version, updated_at;

-- name: ProjectStoreProductStock :exec
INSERT INTO store_products (store_id, product_id, available_stock, availability, stock_version, updated_at)
VALUES ($1, $2, $3, $4, $5, NOW())
ON CONFLICT (store_id, product_id) DO UPDATE SET
    available_stock = EXCLUDED.available_stock,
    availability = EXCLUDED.availability,
    stock_version = EXCLUDED.stock_version,
    updated_at = NOW()
WHERE store_products.stock_version < EXCLUDED.stock_version;

-- name: ListStoreProducts :many
SELECT
    p.id AS product_id,
    p.name,
    p.category,
    p.unit,
    p.price_paise,
    p.is_hot,
    p.image_url,
    sp.available_stock,
    sp.availability,
    sp.stock_version,
    sp.updated_at
FROM store_products sp
JOIN products p ON p.id = sp.product_id
WHERE sp.store_id = $1
ORDER BY p.is_hot DESC, p.id ASC
LIMIT $2 OFFSET $3;

-- name: GetStoreProduct :one
SELECT
    p.id AS product_id,
    p.name,
    p.category,
    p.unit,
    p.price_paise,
    p.is_hot,
    p.image_url,
    sp.store_id,
    sp.available_stock,
    sp.availability,
    sp.stock_version,
    sp.updated_at
FROM store_products sp
JOIN products p ON p.id = sp.product_id
WHERE sp.store_id = $1 AND sp.product_id = $2;

-- name: InsertCatalogOutbox :exec
INSERT INTO outbox_events (
    id, aggregate_type, aggregate_id, aggregate_version, event_type, schema_version, payload
) VALUES ($1, $2, $3, $4, $5, $6, $7);

-- name: InsertCatalogProcessedEvent :execrows
INSERT INTO processed_events (consumer_name, event_id)
VALUES ($1, $2)
ON CONFLICT (consumer_name, event_id) DO NOTHING;
