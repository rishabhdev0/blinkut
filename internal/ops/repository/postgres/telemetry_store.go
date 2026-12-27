// Package postgres implements bounded read-only telemetry queries for the ops control plane.
package postgres

import (
	"context"
	"fmt"
	"math"

	"github.com/blinkut/blinkut/internal/ops/application"
	"github.com/jackc/pgx/v5/pgxpool"
)

// TelemetryStore queries operational state without mutating any service database.
type TelemetryStore struct {
	invPool *pgxpool.Pool
	ordPool *pgxpool.Pool
	catPool *pgxpool.Pool
	notPool *pgxpool.Pool
}

// NewTelemetryStore constructs a read-only TelemetryStore across service pools.
func NewTelemetryStore(invPool, ordPool, catPool, notPool *pgxpool.Pool) *TelemetryStore {
	return &TelemetryStore{
		invPool: invPool,
		ordPool: ordPool,
		catPool: catPool,
		notPool: notPool,
	}
}

// ListOutboxBacklog inspects unpublished outbox counts and oldest event ages across service databases.
func (s *TelemetryStore) ListOutboxBacklog(ctx context.Context) ([]application.OutboxBacklog, error) {
	sources := []struct {
		name string
		pool *pgxpool.Pool
	}{
		{name: "inventory", pool: s.invPool},
		{name: "order", pool: s.ordPool},
		{name: "catalog", pool: s.catPool},
	}

	out := make([]application.OutboxBacklog, 0, len(sources))
	const query = `
		SELECT
			COUNT(*) FILTER (WHERE published_at IS NULL)::BIGINT,
			COALESCE(EXTRACT(EPOCH FROM (NOW() - MIN(created_at) FILTER (WHERE published_at IS NULL)))::BIGINT, 0),
			COALESCE(MAX(attempts) FILTER (WHERE published_at IS NULL), 0)::INT
		FROM outbox_events`

	for _, src := range sources {
		if src.pool == nil {
			continue
		}
		var item application.OutboxBacklog
		item.Source = src.name
		if err := src.pool.QueryRow(ctx, query).Scan(&item.PendingCount, &item.OldestAgeSeconds, &item.MaxAttempts); err != nil {
			return nil, fmt.Errorf("query %s outbox backlog: %w", src.name, err)
		}
		out = append(out, item)
	}
	return out, nil
}

// ListRecentFailedSagas returns recent cancelled, failed-commit, or stalled pending orders.
func (s *TelemetryStore) ListRecentFailedSagas(ctx context.Context, limit int32) ([]application.FailedSaga, error) {
	if s.ordPool == nil {
		return nil, nil
	}
	rows, err := s.ordPool.Query(ctx, `
		SELECT id, user_id, store_id, status, failure_reason, total_amount_paise, updated_at
		FROM orders
		WHERE status IN ('CANCELLED', 'INVENTORY_CONFIRMATION_FAILED', 'PAYMENT_PENDING')
		ORDER BY updated_at DESC
		LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("query recent failed sagas: %w", err)
	}
	defer rows.Close()

	out := make([]application.FailedSaga, 0)
	for rows.Next() {
		var item application.FailedSaga
		if err := rows.Scan(
			&item.OrderID,
			&item.UserID,
			&item.StoreID,
			&item.Status,
			&item.FailureReason,
			&item.TotalAmountPaise,
			&item.UpdatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan failed saga: %w", err)
		}
		out = append(out, item)
	}
	return out, rows.Err()
}

// NotificationSummary aggregates delivery statuses from notification_db.
func (s *TelemetryStore) NotificationSummary(ctx context.Context) (application.NotificationSummary, error) {
	var sum application.NotificationSummary
	if s.notPool == nil {
		return sum, nil
	}
	rows, err := s.notPool.Query(ctx, `SELECT status, COUNT(*)::BIGINT FROM notification_jobs GROUP BY status`)
	if err != nil {
		return sum, fmt.Errorf("query notification summary: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var status string
		var cnt int64
		if err := rows.Scan(&status, &cnt); err != nil {
			return sum, fmt.Errorf("scan notification summary: %w", err)
		}
		switch status {
		case "PENDING":
			sum.PendingCount = cnt
		case "RETRYING":
			sum.RetryingCount = cnt
		case "DELIVERED":
			sum.DeliveredCount = cnt
		case "DEAD_LETTERED":
			sum.DeadLetterCount = cnt
		}
	}
	return sum, rows.Err()
}

// ListRecentNotifications returns recent delivery jobs and their latest attempt provider from notification_db.
func (s *TelemetryStore) ListRecentNotifications(ctx context.Context, channel, status string, limit int32) ([]application.NotificationJob, error) {
	if s.notPool == nil {
		return []application.NotificationJob{}, nil
	}
	rows, err := s.notPool.Query(ctx, `
		SELECT
			j.id,
			j.order_id,
			j.user_id,
			j.channel,
			j.dedup_key,
			j.status,
			j.attempts,
			j.max_attempts,
			COALESCE(la.provider, ''),
			COALESCE(j.payload->>'subject', ''),
			COALESCE(j.payload->>'body', ''),
			COALESCE(j.last_error, ''),
			j.updated_at
		FROM notification_jobs j
		LEFT JOIN LATERAL (
			SELECT provider
			FROM delivery_attempts da
			WHERE da.job_id = j.id
			ORDER BY da.attempt_number DESC, da.attempted_at DESC
			LIMIT 1
		) la ON TRUE
		WHERE ($1 = '' OR j.channel = $1)
		  AND ($2 = '' OR j.status = $2)
		ORDER BY j.updated_at DESC, j.created_at DESC
		LIMIT $3`, channel, status, limit)
	if err != nil {
		return nil, fmt.Errorf("query recent notifications: %w", err)
	}
	defer rows.Close()

	out := make([]application.NotificationJob, 0)
	for rows.Next() {
		var job application.NotificationJob
		if err := rows.Scan(
			&job.ID,
			&job.OrderID,
			&job.UserID,
			&job.Channel,
			&job.DedupKey,
			&job.Status,
			&job.Attempts,
			&job.MaxAttempts,
			&job.LastProvider,
			&job.Subject,
			&job.Body,
			&job.LastError,
			&job.UpdatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan recent notification: %w", err)
		}
		out = append(out, job)
	}
	return out, rows.Err()
}

// GetInventoryRow reads a single authoritative stock row from inventory_db.
func (s *TelemetryStore) GetInventoryRow(ctx context.Context, storeID, productID string) (application.InventoryRow, error) {
	var item application.InventoryRow
	err := s.invPool.QueryRow(ctx, `
		SELECT store_id, product_id, total_stock, available_stock, reserved_stock, sold_stock, version, updated_at
		FROM inventory
		WHERE store_id = $1 AND product_id = $2`, storeID, productID).Scan(
		&item.StoreID,
		&item.ProductID,
		&item.TotalStock,
		&item.AvailableStock,
		&item.ReservedStock,
		&item.SoldStock,
		&item.Version,
		&item.UpdatedAt,
	)
	if err != nil {
		return application.InventoryRow{}, fmt.Errorf("get inventory row (%s, %s): %w", storeID, productID, err)
	}
	return item, nil
}

// ListStoreInventory returns authoritative stock rows for storeID sorted lowest-available first.
func (s *TelemetryStore) ListStoreInventory(ctx context.Context, storeID string, limit int32) ([]application.InventoryRow, error) {
	rows, err := s.invPool.Query(ctx, `
		SELECT store_id, product_id, total_stock, available_stock, reserved_stock, sold_stock, version, updated_at
		FROM inventory
		WHERE store_id = $1
		ORDER BY available_stock ASC, product_id ASC
		LIMIT $2`, storeID, limit)
	if err != nil {
		return nil, fmt.Errorf("query store inventory: %w", err)
	}
	defer rows.Close()

	out := make([]application.InventoryRow, 0)
	for rows.Next() {
		var item application.InventoryRow
		if err := rows.Scan(
			&item.StoreID,
			&item.ProductID,
			&item.TotalStock,
			&item.AvailableStock,
			&item.ReservedStock,
			&item.SoldStock,
			&item.Version,
			&item.UpdatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan store inventory: %w", err)
		}
		out = append(out, item)
	}
	return out, rows.Err()
}

// ListRestockSuggestions ranks inventory pairs by movement burn velocity and low safety buffer.
func (s *TelemetryStore) ListRestockSuggestions(ctx context.Context, storeID string, windowMinutes int, limit int32) ([]application.RestockSuggestion, error) {
	rows, err := s.invPool.Query(ctx, `
		WITH demand AS (
			SELECT
				store_id,
				product_id,
				COALESCE(SUM(ABS(quantity)), 0)::BIGINT AS units
			FROM inventory_movements
			WHERE movement_type IN ('RESERVE', 'CONFIRM')
			  AND created_at >= NOW() - ($1::INT * INTERVAL '1 minute')
			GROUP BY store_id, product_id
		)
		SELECT
			i.store_id,
			i.product_id,
			i.available_stock,
			i.reserved_stock,
			i.total_stock,
			COALESCE(d.units, 0)::BIGINT AS demand_units
		FROM inventory i
		LEFT JOIN demand d
		  ON d.store_id = i.store_id
		 AND d.product_id = i.product_id
		WHERE ($2 = '' OR i.store_id = $2)
		  AND (COALESCE(d.units, 0) > 0 OR i.available_stock <= 10)
		ORDER BY
			CASE WHEN i.available_stock = 0 THEN 0 ELSE 1 END ASC,
			COALESCE(d.units, 0) DESC,
			i.available_stock ASC,
			i.store_id ASC,
			i.product_id ASC
		LIMIT $3`, windowMinutes, storeID, limit)
	if err != nil {
		return nil, fmt.Errorf("query restock suggestions: %w", err)
	}
	defer rows.Close()

	out := make([]application.RestockSuggestion, 0)
	for rows.Next() {
		var item application.RestockSuggestion
		item.WindowMinutes = windowMinutes
		if err := rows.Scan(
			&item.StoreID,
			&item.ProductID,
			&item.AvailableStock,
			&item.ReservedStock,
			&item.TotalStock,
			&item.DemandUnitsInWindow,
		); err != nil {
			return nil, fmt.Errorf("scan restock suggestion: %w", err)
		}

		velocity := float64(item.DemandUnitsInWindow) / float64(windowMinutes)
		item.VelocityPerMinute = math.Round(velocity*100) / 100
		if velocity > 0 {
			item.MinutesToStockout = math.Round((float64(item.AvailableStock)/velocity)*10) / 10
		} else {
			item.MinutesToStockout = -1
		}

		// Target a 120-minute velocity buffer or a 25-unit floor for depleted/low stock SKUs.
		targetBuffer := int64(math.Ceil(velocity * 120.0))
		if targetBuffer < 25 {
			targetBuffer = 25
		}
		if item.AvailableStock < targetBuffer {
			item.RecommendedRestockQty = targetBuffer - item.AvailableStock
		} else {
			item.RecommendedRestockQty = 15
		}

		switch {
		case item.AvailableStock == 0:
			item.Reason = "DEPLETED_STOCKOUT"
		case velocity >= 0.5 && item.MinutesToStockout >= 0 && item.MinutesToStockout <= 60:
			item.Reason = "HIGH_VELOCITY_BURN"
		default:
			item.Reason = "LOW_SAFETY_STOCK"
		}
		out = append(out, item)
	}
	return out, rows.Err()
}
