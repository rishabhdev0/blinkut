// Package postgres implements order_db checkout, idempotency, and saga persistence.
package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/blinkut/blinkut/internal/order/application"
	"github.com/blinkut/blinkut/internal/order/domain"
	"github.com/blinkut/blinkut/internal/order/repository/postgres/sqlcdb"
	"github.com/blinkut/blinkut/pkg/database"
	apperr "github.com/blinkut/blinkut/pkg/errors"
	"github.com/blinkut/blinkut/pkg/outbox"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Store persists orders, payments, saga steps, idempotency keys, and outbox events in order_db.
type Store struct {
	pool *pgxpool.Pool
	q    *sqlcdb.Queries
}

// NewStore constructs a PostgreSQL-backed order Store.
func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{
		pool: pool,
		q:    sqlcdb.New(pool),
	}
}

// AcquireIdempotency atomically claims an idempotency key or returns its recorded state.
func (s *Store) AcquireIdempotency(ctx context.Context, userID, operation, key, reqHash string, ttl time.Duration) (application.IdempotencyDecision, error) {
	var decision application.IdempotencyDecision
	err := database.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		q := s.q.WithTx(tx)

		inserted, err := q.InsertIdempotencyKey(ctx, sqlcdb.InsertIdempotencyKeyParams{
			UserID:      userID,
			Operation:   operation,
			Key:         key,
			RequestHash: reqHash,
			ExpiresAt:   time.Now().UTC().Add(ttl),
		})
		if err != nil {
			return fmt.Errorf("insert idempotency key: %w", err)
		}
		if inserted == 1 {
			decision = application.IdempotencyDecision{State: "ACQUIRED"}
			return nil
		}

		existing, err := q.GetIdempotencyKeyForUpdate(ctx, sqlcdb.GetIdempotencyKeyForUpdateParams{
			UserID:    userID,
			Operation: operation,
			Key:       key,
		})
		if err != nil {
			return fmt.Errorf("lock idempotency key: %w", err)
		}

		if existing.RequestHash != reqHash {
			decision = application.IdempotencyDecision{State: "MISMATCH"}
			return nil
		}
		if existing.State == "COMPLETED" {
			decision = application.IdempotencyDecision{
				State:          "COMPLETED",
				ResponseStatus: int(existing.ResponseStatus.Int32),
				ResponseBody:   existing.ResponseBody,
			}
			return nil
		}
		if existing.State == "IN_PROGRESS" && existing.CreatedAt.Add(30*time.Second).After(time.Now().UTC()) {
			decision = application.IdempotencyDecision{State: "IN_PROGRESS"}
			return nil
		}

		// Reclaim expired IN_PROGRESS or FAILED record.
		if err := q.DeleteIdempotencyKey(ctx, sqlcdb.DeleteIdempotencyKeyParams{
			UserID:    userID,
			Operation: operation,
			Key:       key,
		}); err != nil {
			return fmt.Errorf("delete stale idempotency key: %w", err)
		}
		if _, err := q.InsertIdempotencyKey(ctx, sqlcdb.InsertIdempotencyKeyParams{
			UserID:      userID,
			Operation:   operation,
			Key:         key,
			RequestHash: reqHash,
			ExpiresAt:   time.Now().UTC().Add(ttl),
		}); err != nil {
			return fmt.Errorf("reinsert idempotency key: %w", err)
		}
		decision = application.IdempotencyDecision{State: "ACQUIRED"}
		return nil
	})
	if err != nil {
		return application.IdempotencyDecision{}, err
	}
	return decision, nil
}

// SaveIdempotencyResult records a deterministic response against an in-progress idempotency key.
func (s *Store) SaveIdempotencyResult(ctx context.Context, userID, operation, key string, status int, body json.RawMessage) error {
	return s.q.CompleteIdempotencyKey(ctx, sqlcdb.CompleteIdempotencyKeyParams{
		UserID:         userID,
		Operation:      operation,
		Key:            key,
		ResponseStatus: pgtype.Int4{Int32: int32(status), Valid: true},
		ResponseBody:   body,
	})
}

// DeleteIdempotency removes an uncommitted idempotency record after a transient failure.
func (s *Store) DeleteIdempotency(ctx context.Context, userID, operation, key string) error {
	return s.q.DeleteIdempotencyKey(ctx, sqlcdb.DeleteIdempotencyKeyParams{
		UserID:    userID,
		Operation: operation,
		Key:       key,
	})
}

// CreateOrderWithIdempotency atomically persists the order, items, payment, saga steps, outbox, and idempotency result.
func (s *Store) CreateOrderWithIdempotency(ctx context.Context, params application.CreateOrderParams) (domain.Order, error) {
	var created domain.Order

	items := params.Items
	if len(items) == 0 && params.ProductID != "" && params.Quantity > 0 {
		items = []application.CreateOrderItemParams{{
			ProductID:      params.ProductID,
			Quantity:       params.Quantity,
			UnitPricePaise: params.UnitPricePaise,
		}}
	}

	err := database.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		q := s.q.WithTx(tx)

		orderRow, err := q.CreateOrder(ctx, sqlcdb.CreateOrderParams{
			ID:               params.OrderID,
			UserID:           params.UserID,
			StoreID:          params.StoreID,
			ReservationID:    params.ReservationID,
			Status:           domain.OrderPaymentPending,
			TotalAmountPaise: params.TotalAmountPaise,
			FailureReason:    "",
		})
		if err != nil {
			return fmt.Errorf("create order: %w", err)
		}

		domainItems := make([]domain.OrderItem, 0, len(items))
		for _, it := range items {
			if err := q.CreateOrderItem(ctx, sqlcdb.CreateOrderItemParams{
				OrderID:        orderRow.ID,
				ProductID:      it.ProductID,
				Quantity:       it.Quantity,
				UnitPricePaise: it.UnitPricePaise,
			}); err != nil {
				return fmt.Errorf("create order item %s: %w", it.ProductID, err)
			}
			domainItems = append(domainItems, domain.OrderItem{
				OrderID:        orderRow.ID,
				ProductID:      it.ProductID,
				Quantity:       it.Quantity,
				UnitPricePaise: it.UnitPricePaise,
			})
		}

		if _, err := q.CreatePayment(ctx, sqlcdb.CreatePaymentParams{
			ID:          params.PaymentID,
			OrderID:     orderRow.ID,
			Provider:    "mockpay",
			Status:      domain.PaymentPending,
			AmountPaise: params.TotalAmountPaise,
			ExternalRef: params.ExternalRef,
		}); err != nil {
			return fmt.Errorf("create payment: %w", err)
		}

		steps := []struct {
			name   string
			status string
			detail string
		}{
			{"RESERVATION_CLAIMED", domain.SagaStepSucceeded, params.ReservationID},
			{"PAYMENT_PENDING", domain.SagaStepStarted, params.PaymentID},
		}
		for _, st := range steps {
			if err := q.InsertSagaStep(ctx, sqlcdb.InsertSagaStepParams{
				ID:       "step_" + uuid.NewString(),
				OrderID:  orderRow.ID,
				StepName: st.name,
				Status:   st.status,
				Detail:   st.detail,
			}); err != nil {
				return fmt.Errorf("insert saga step %s: %w", st.name, err)
			}
		}

		if err := insertOrderOutbox(ctx, q, orderRow, "OrderCreated", params.CorrelationID); err != nil {
			return err
		}

		created = domain.Order{
			ID:               orderRow.ID,
			UserID:           orderRow.UserID,
			StoreID:          orderRow.StoreID,
			ReservationID:    orderRow.ReservationID,
			Status:           orderRow.Status,
			TotalAmountPaise: orderRow.TotalAmountPaise,
			Items:            domainItems,
			CreatedAt:        orderRow.CreatedAt,
			UpdatedAt:        orderRow.UpdatedAt,
		}

		respBytes, err := json.Marshal(created)
		if err != nil {
			return fmt.Errorf("marshal order for idempotency: %w", err)
		}
		if err := q.CompleteIdempotencyKey(ctx, sqlcdb.CompleteIdempotencyKeyParams{
			UserID:         params.UserID,
			Operation:      "checkout",
			Key:            params.IdempotencyKey,
			ResponseStatus: pgtype.Int4{Int32: 201, Valid: true},
			ResponseBody:   respBytes,
		}); err != nil {
			return fmt.Errorf("complete idempotency key: %w", err)
		}

		return nil
	})
	if err != nil {
		return domain.Order{}, err
	}
	return created, nil
}

// GetOrder loads an order along with its line items and saga audit steps.
func (s *Store) GetOrder(ctx context.Context, orderID string) (domain.Order, error) {
	row, err := s.q.GetOrder(ctx, orderID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.Order{}, apperr.NotFound("ORDER_NOT_FOUND", "Order not found.")
		}
		return domain.Order{}, fmt.Errorf("get order: %w", err)
	}
	items, err := s.q.GetOrderItems(ctx, orderID)
	if err != nil {
		return domain.Order{}, fmt.Errorf("get order items: %w", err)
	}
	steps, err := s.q.ListSagaStepsByOrderID(ctx, orderID)
	if err != nil {
		return domain.Order{}, fmt.Errorf("get saga steps: %w", err)
	}

	out := domain.Order{
		ID:               row.ID,
		UserID:           row.UserID,
		StoreID:          row.StoreID,
		ReservationID:    row.ReservationID,
		Status:           row.Status,
		TotalAmountPaise: row.TotalAmountPaise,
		FailureReason:    row.FailureReason,
		Items:            make([]domain.OrderItem, 0, len(items)),
		SagaSteps:        make([]domain.SagaStep, 0, len(steps)),
		CreatedAt:        row.CreatedAt,
		UpdatedAt:        row.UpdatedAt,
	}
	for _, it := range items {
		out.Items = append(out.Items, domain.OrderItem{
			OrderID:        it.OrderID,
			ProductID:      it.ProductID,
			Quantity:       it.Quantity,
			UnitPricePaise: it.UnitPricePaise,
		})
	}
	for _, st := range steps {
		out.SagaSteps = append(out.SagaSteps, domain.SagaStep{
			ID:        st.ID,
			OrderID:   st.OrderID,
			StepName:  st.StepName,
			Status:    st.Status,
			Detail:    st.Detail,
			CreatedAt: st.CreatedAt,
		})
	}
	return out, nil
}

// ListOrdersByUser loads recent orders for userID along with batched line items and saga steps.
func (s *Store) ListOrdersByUser(ctx context.Context, userID string, limit int32) ([]domain.Order, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, user_id, store_id, reservation_id, status, total_amount_paise, failure_reason, created_at, updated_at
		FROM orders
		WHERE user_id = $1
		ORDER BY created_at DESC
		LIMIT $2`, userID, limit)
	if err != nil {
		return nil, fmt.Errorf("list user orders: %w", err)
	}
	defer rows.Close()

	orders := make([]domain.Order, 0)
	orderIDs := make([]string, 0)
	idxByID := make(map[string]int)

	for rows.Next() {
		var ord domain.Order
		if err := rows.Scan(
			&ord.ID,
			&ord.UserID,
			&ord.StoreID,
			&ord.ReservationID,
			&ord.Status,
			&ord.TotalAmountPaise,
			&ord.FailureReason,
			&ord.CreatedAt,
			&ord.UpdatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan user order: %w", err)
		}
		ord.Items = []domain.OrderItem{}
		ord.SagaSteps = []domain.SagaStep{}
		idxByID[ord.ID] = len(orders)
		orderIDs = append(orderIDs, ord.ID)
		orders = append(orders, ord)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate user orders: %w", err)
	}
	if len(orderIDs) == 0 {
		return orders, nil
	}

	itemRows, err := s.pool.Query(ctx, `
		SELECT order_id, product_id, quantity, unit_price_paise
		FROM order_items
		WHERE order_id = ANY($1::text[])
		ORDER BY product_id ASC`, orderIDs)
	if err != nil {
		return nil, fmt.Errorf("list user order items: %w", err)
	}
	defer itemRows.Close()
	for itemRows.Next() {
		var it domain.OrderItem
		if err := itemRows.Scan(&it.OrderID, &it.ProductID, &it.Quantity, &it.UnitPricePaise); err != nil {
			return nil, fmt.Errorf("scan user order item: %w", err)
		}
		if idx, ok := idxByID[it.OrderID]; ok {
			orders[idx].Items = append(orders[idx].Items, it)
		}
	}
	if err := itemRows.Err(); err != nil {
		return nil, fmt.Errorf("iterate user order items: %w", err)
	}

	stepRows, err := s.pool.Query(ctx, `
		SELECT id, order_id, step_name, status, detail, created_at
		FROM saga_steps
		WHERE order_id = ANY($1::text[])
		ORDER BY created_at ASC`, orderIDs)
	if err != nil {
		return nil, fmt.Errorf("list user saga steps: %w", err)
	}
	defer stepRows.Close()
	for stepRows.Next() {
		var st domain.SagaStep
		if err := stepRows.Scan(&st.ID, &st.OrderID, &st.StepName, &st.Status, &st.Detail, &st.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan user saga step: %w", err)
		}
		if idx, ok := idxByID[st.OrderID]; ok {
			orders[idx].SagaSteps = append(orders[idx].SagaSteps, st)
		}
	}
	if err := stepRows.Err(); err != nil {
		return nil, fmt.Errorf("iterate user saga steps: %w", err)
	}

	return orders, nil
}

// AcquirePaymentEvent records the incoming webhook event idempotently and returns the current order.
func (s *Store) AcquirePaymentEvent(ctx context.Context, eventID, orderID, paymentID, eventType string, rawPayload []byte) (application.WebhookAcquireResult, error) {
	var res application.WebhookAcquireResult
	err := database.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		q := s.q.WithTx(tx)

		orderRow, err := q.GetOrderForUpdate(ctx, orderID)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return apperr.NotFound("ORDER_NOT_FOUND", "Order not found for webhook.")
			}
			return fmt.Errorf("lock order for webhook: %w", err)
		}

		inserted, err := q.InsertPaymentEvent(ctx, sqlcdb.InsertPaymentEventParams{
			EventID:    eventID,
			OrderID:    orderID,
			PaymentID:  paymentID,
			EventType:  eventType,
			RawPayload: rawPayload,
		})
		if err != nil {
			return fmt.Errorf("insert payment event: %w", err)
		}
		res.Duplicate = inserted == 0
		res.Order = domain.Order{
			ID:               orderRow.ID,
			UserID:           orderRow.UserID,
			StoreID:          orderRow.StoreID,
			ReservationID:    orderRow.ReservationID,
			Status:           orderRow.Status,
			TotalAmountPaise: orderRow.TotalAmountPaise,
			FailureReason:    orderRow.FailureReason,
			CreatedAt:        orderRow.CreatedAt,
			UpdatedAt:        orderRow.UpdatedAt,
		}
		return nil
	})
	if err != nil {
		return application.WebhookAcquireResult{}, err
	}
	return res, nil
}

// RecordPaymentSucceeded records payment success before confirming inventory over HTTP.
func (s *Store) RecordPaymentSucceeded(ctx context.Context, orderID, externalRef, correlationID string) error {
	return database.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		q := s.q.WithTx(tx)
		orderRow, err := q.GetOrderForUpdate(ctx, orderID)
		if err != nil {
			return fmt.Errorf("lock order: %w", err)
		}
		if orderRow.Status == domain.OrderConfirmed || orderRow.Status == domain.OrderCancelled {
			return nil
		}
		if _, err := q.UpdatePaymentStatus(ctx, sqlcdb.UpdatePaymentStatusParams{
			OrderID:     orderID,
			Status:      domain.PaymentSucceeded,
			ExternalRef: externalRef,
		}); err != nil {
			return fmt.Errorf("update payment succeeded: %w", err)
		}
		updatedOrder, err := q.UpdateOrderStatus(ctx, sqlcdb.UpdateOrderStatusParams{
			ID:            orderID,
			Status:        domain.OrderPaymentSucceeded,
			FailureReason: "",
		})
		if err != nil {
			return fmt.Errorf("update order payment succeeded: %w", err)
		}
		if err := q.InsertSagaStep(ctx, sqlcdb.InsertSagaStepParams{
			ID:       "step_" + uuid.NewString(),
			OrderID:  orderID,
			StepName: "PAYMENT_SUCCEEDED",
			Status:   domain.SagaStepSucceeded,
			Detail:   externalRef,
		}); err != nil {
			return fmt.Errorf("insert payment succeeded step: %w", err)
		}
		return insertOrderOutbox(ctx, q, updatedOrder, "PaymentSucceeded", correlationID)
	})
}

// CompleteOrderConfirmed marks the order CONFIRMED once Inventory confirmation succeeds.
func (s *Store) CompleteOrderConfirmed(ctx context.Context, orderID, correlationID string) error {
	return database.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		q := s.q.WithTx(tx)
		orderRow, err := q.GetOrderForUpdate(ctx, orderID)
		if err != nil {
			return fmt.Errorf("lock order: %w", err)
		}
		if orderRow.Status == domain.OrderConfirmed {
			return nil
		}
		updatedOrder, err := q.UpdateOrderStatus(ctx, sqlcdb.UpdateOrderStatusParams{
			ID:            orderID,
			Status:        domain.OrderConfirmed,
			FailureReason: "",
		})
		if err != nil {
			return fmt.Errorf("mark order confirmed: %w", err)
		}
		if err := q.InsertSagaStep(ctx, sqlcdb.InsertSagaStepParams{
			ID:       "step_" + uuid.NewString(),
			OrderID:  orderID,
			StepName: "INVENTORY_CONFIRMED",
			Status:   domain.SagaStepSucceeded,
			Detail:   orderRow.ReservationID,
		}); err != nil {
			return fmt.Errorf("insert inventory confirmed step: %w", err)
		}
		return insertOrderOutbox(ctx, q, updatedOrder, "OrderConfirmed", correlationID)
	})
}

// MarkInventoryConfirmationFailed records a transient confirmation failure for reconciliation retry.
func (s *Store) MarkInventoryConfirmationFailed(ctx context.Context, orderID, reason string) error {
	return database.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		q := s.q.WithTx(tx)
		orderRow, err := q.GetOrderForUpdate(ctx, orderID)
		if err != nil {
			return fmt.Errorf("lock order: %w", err)
		}
		if orderRow.Status == domain.OrderConfirmed || orderRow.Status == domain.OrderCancelled {
			return nil
		}
		if _, err := q.UpdateOrderStatus(ctx, sqlcdb.UpdateOrderStatusParams{
			ID:            orderID,
			Status:        domain.OrderInventoryConfirmationFailed,
			FailureReason: reason,
		}); err != nil {
			return fmt.Errorf("mark inventory confirmation failed: %w", err)
		}
		return q.InsertSagaStep(ctx, sqlcdb.InsertSagaStepParams{
			ID:       "step_" + uuid.NewString(),
			OrderID:  orderID,
			StepName: "INVENTORY_CONFIRMATION_FAILED",
			Status:   domain.SagaStepFailed,
			Detail:   reason,
		})
	})
}

// CompensateOrderCancelled transitions order to CANCELLED, updates payment status, and emits cancellation/refund events.
func (s *Store) CompensateOrderCancelled(ctx context.Context, orderID, failureReason, paymentStatus, sagaStep, correlationID string) error {
	return database.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		q := s.q.WithTx(tx)
		orderRow, err := q.GetOrderForUpdate(ctx, orderID)
		if err != nil {
			return fmt.Errorf("lock order: %w", err)
		}
		if orderRow.Status == domain.OrderConfirmed {
			return nil
		}
		if _, err := q.UpdatePaymentStatus(ctx, sqlcdb.UpdatePaymentStatusParams{
			OrderID:     orderID,
			Status:      paymentStatus,
			ExternalRef: "",
		}); err != nil {
			return fmt.Errorf("update compensated payment status: %w", err)
		}
		updatedOrder, err := q.UpdateOrderStatus(ctx, sqlcdb.UpdateOrderStatusParams{
			ID:            orderID,
			Status:        domain.OrderCancelled,
			FailureReason: failureReason,
		})
		if err != nil {
			return fmt.Errorf("mark order cancelled: %w", err)
		}
		if err := q.InsertSagaStep(ctx, sqlcdb.InsertSagaStepParams{
			ID:       "step_" + uuid.NewString(),
			OrderID:  orderID,
			StepName: sagaStep,
			Status:   domain.SagaStepCompensated,
			Detail:   failureReason,
		}); err != nil {
			return fmt.Errorf("insert compensation saga step: %w", err)
		}

		eventType := "OrderCancelled"
		if paymentStatus == domain.PaymentRefunded {
			if err := insertOrderOutbox(ctx, q, updatedOrder, "PaymentRefunded", correlationID); err != nil {
				return err
			}
		}
		return insertOrderOutbox(ctx, q, updatedOrder, eventType, correlationID)
	})
}

func insertOrderOutbox(ctx context.Context, q *sqlcdb.Queries, ord sqlcdb.Order, eventType, correlationID string) error {
	ver, err := q.NextOrderOutboxVersion(ctx, ord.ID)
	if err != nil {
		return fmt.Errorf("next order outbox version: %w", err)
	}
	payload := map[string]any{
		"order_id":           ord.ID,
		"user_id":            ord.UserID,
		"store_id":           ord.StoreID,
		"reservation_id":     ord.ReservationID,
		"status":             ord.Status,
		"total_amount_paise": ord.TotalAmountPaise,
		"failure_reason":     ord.FailureReason,
	}
	env, raw, err := outbox.NewEnvelope("order", ord.ID, ver, eventType, correlationID, "", payload)
	if err != nil {
		return err
	}
	if err := q.InsertOrderOutbox(ctx, sqlcdb.InsertOrderOutboxParams{
		ID:               env.EventID,
		AggregateType:    env.AggregateType,
		AggregateID:      env.AggregateID,
		AggregateVersion: env.AggregateVersion,
		EventType:        env.EventType,
		SchemaVersion:    env.SchemaVersion,
		Payload:          raw,
	}); err != nil {
		return fmt.Errorf("insert order outbox: %w", err)
	}
	return nil
}

// ResetEvalOrders deletes prior orders and related records for an evaluation (store_id, product_id) reset.
func (s *Store) ResetEvalOrders(ctx context.Context, storeID, productID string) error {
	return database.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			SELECT DISTINCT o.id
			FROM orders o
			JOIN order_items oi ON oi.order_id = o.id
			WHERE o.store_id = $1 AND oi.product_id = $2
		`, storeID, productID)
		if err != nil {
			return fmt.Errorf("list eval orders: %w", err)
		}
		var orderIDs []string
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				return fmt.Errorf("scan eval order id: %w", err)
			}
			orderIDs = append(orderIDs, id)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return fmt.Errorf("iterate eval order ids: %w", err)
		}
		rows.Close()

		if len(orderIDs) == 0 {
			return nil
		}
		if _, err := tx.Exec(ctx, `DELETE FROM payment_events WHERE order_id = ANY($1::text[])`, orderIDs); err != nil {
			return fmt.Errorf("delete eval payment_events: %w", err)
		}
		if _, err := tx.Exec(ctx, `DELETE FROM outbox_events WHERE aggregate_type = 'order' AND aggregate_id = ANY($1::text[])`, orderIDs); err != nil {
			return fmt.Errorf("delete eval order outbox: %w", err)
		}
		if _, err := tx.Exec(ctx, `DELETE FROM orders WHERE id = ANY($1::text[])`, orderIDs); err != nil {
			return fmt.Errorf("delete eval orders: %w", err)
		}
		return nil
	})
}
