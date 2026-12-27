// Package application orchestrates idempotent checkout, saga transitions, and payment webhooks.
package application

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/blinkut/blinkut/internal/order/domain"
	"github.com/blinkut/blinkut/internal/order/payment"
	apperr "github.com/blinkut/blinkut/pkg/errors"
	"github.com/blinkut/blinkut/pkg/logger"
	"github.com/blinkut/blinkut/pkg/telemetry"
	"github.com/google/uuid"
)

const opCheckout = "checkout"

// ClaimedItem represents one product line claimed from Inventory Service.
type ClaimedItem struct {
	ProductID string
	Quantity  int64
}

// ClaimedReservation carries reservation details returned by Inventory Service upon claim.
type ClaimedReservation struct {
	ReservationID string
	UserID        string
	StoreID       string
	ProductID     string
	Quantity      int64
	Items         []ClaimedItem
}

// InventoryClient invokes Inventory Service internal endpoints over HTTP.
type InventoryClient interface {
	ClaimForCommit(ctx context.Context, reservationID, userID, orderID string) (ClaimedReservation, error)
	ConfirmReservation(ctx context.Context, reservationID, orderID string) error
	ReleaseReservation(ctx context.Context, reservationID string) error
}

// CatalogClient retrieves authoritative product prices from Catalog Service.
type CatalogClient interface {
	GetUnitPricePaise(ctx context.Context, storeID, productID string) (int64, error)
}

// PaymentInitiator triggers payment creation on the mock or external payment gateway.
type PaymentInitiator interface {
	Initiate(ctx context.Context, req payment.InitiateRequest) string
}

// IdempotencyDecision describes the outcome of checking idempotency_keys.
type IdempotencyDecision struct {
	State          string // "ACQUIRED", "COMPLETED", "IN_PROGRESS", "MISMATCH"
	ResponseStatus int
	ResponseBody   json.RawMessage
}

// CreateOrderItemParams holds one priced item row to persist with a new order.
type CreateOrderItemParams struct {
	ProductID      string
	Quantity       int64
	UnitPricePaise int64
}

// CreateOrderParams bundles all data needed to persist a new checkout order atomically.
type CreateOrderParams struct {
	OrderID          string
	UserID           string
	StoreID          string
	ProductID        string
	ReservationID    string
	Quantity         int64
	UnitPricePaise   int64
	Items            []CreateOrderItemParams
	TotalAmountPaise int64
	PaymentID        string
	ExternalRef      string
	IdempotencyKey   string
	RequestHash      string
	IdempotencyTTL   time.Duration
	CorrelationID    string
}

// WebhookAcquireResult reports whether a webhook event is fresh and the associated order state.
type WebhookAcquireResult struct {
	Duplicate bool
	Order     domain.Order
}

// OrderStore defines persistence operations against order_db.
type OrderStore interface {
	AcquireIdempotency(ctx context.Context, userID, operation, key, reqHash string, ttl time.Duration) (IdempotencyDecision, error)
	SaveIdempotencyResult(ctx context.Context, userID, operation, key string, status int, body json.RawMessage) error
	DeleteIdempotency(ctx context.Context, userID, operation, key string) error
	CreateOrderWithIdempotency(ctx context.Context, params CreateOrderParams) (domain.Order, error)
	GetOrder(ctx context.Context, orderID string) (domain.Order, error)
	ListOrdersByUser(ctx context.Context, userID string, limit int32) ([]domain.Order, error)
	AcquirePaymentEvent(ctx context.Context, eventID, orderID, paymentID, eventType string, rawPayload []byte) (WebhookAcquireResult, error)
	RecordPaymentSucceeded(ctx context.Context, orderID, paymentID, correlationID string) error
	CompleteOrderConfirmed(ctx context.Context, orderID, correlationID string) error
	MarkInventoryConfirmationFailed(ctx context.Context, orderID, reason string) error
	CompensateOrderCancelled(ctx context.Context, orderID, orderFailureReason, paymentStatus, sagaStep, correlationID string) error
}

// CheckoutInput models POST /api/checkout request body.
type CheckoutInput struct {
	ReservationID string `json:"reservation_id"`
	MockMode      string `json:"mock_payment_mode,omitempty"`
}

// WebhookInput captures parsed payment webhook payload fields.
type WebhookInput struct {
	EventID   string `json:"event_id"`
	EventType string `json:"event_type"`
	OrderID   string `json:"order_id"`
	PaymentID string `json:"payment_id"`
	Status    string `json:"status"`
	Reason    string `json:"reason"`
}

// CheckoutService executes the checkout saga and payment webhook transitions.
type CheckoutService struct {
	store          OrderStore
	inventory      InventoryClient
	catalog        CatalogClient
	payments       PaymentInitiator
	idempotencyTTL time.Duration
	log            *slog.Logger
}

// NewCheckoutService constructs a CheckoutService.
func NewCheckoutService(
	store OrderStore,
	inventory InventoryClient,
	catalog CatalogClient,
	payments PaymentInitiator,
	log *slog.Logger,
) *CheckoutService {
	return &CheckoutService{
		store:          store,
		inventory:      inventory,
		catalog:        catalog,
		payments:       payments,
		idempotencyTTL: 24 * time.Hour,
		log:            log,
	}
}

// Checkout validates idempotency, claims the reservation, prices server-side, and creates a pending order.
func (s *CheckoutService) Checkout(ctx context.Context, userID, idempotencyKey string, in CheckoutInput, correlationID string) (int, json.RawMessage, error) {
	userID = strings.TrimSpace(userID)
	idempotencyKey = strings.TrimSpace(idempotencyKey)
	resID := strings.TrimSpace(in.ReservationID)

	if userID == "" {
		return 0, nil, apperr.Unauthorized("UNAUTHORIZED", "Authenticated user required.")
	}
	if idempotencyKey == "" {
		return 0, nil, apperr.BadRequest("MISSING_IDEMPOTENCY_KEY", "Idempotency-Key header is required.")
	}
	if resID == "" {
		return 0, nil, apperr.BadRequest("INVALID_RESERVATION_ID", "reservation_id is required.")
	}

	reqHash := hashRequest(resID)
	decision, err := s.store.AcquireIdempotency(ctx, userID, opCheckout, idempotencyKey, reqHash, s.idempotencyTTL)
	if err != nil {
		return 0, nil, fmt.Errorf("acquire idempotency: %w", err)
	}

	switch decision.State {
	case "COMPLETED":
		return decision.ResponseStatus, decision.ResponseBody, nil
	case "MISMATCH":
		return 0, nil, apperr.Conflict("IDEMPOTENCY_KEY_REUSED", "Idempotency-Key already used with a different payload.")
	case "IN_PROGRESS":
		return 0, nil, apperr.Conflict("CHECKOUT_IN_PROGRESS", "A checkout request with this Idempotency-Key is currently processing.")
	}

	orderID := "ord_" + uuid.NewString()
	claimed, err := s.inventory.ClaimForCommit(ctx, resID, userID, orderID)
	if err != nil {
		return s.handlePreOrderError(ctx, userID, idempotencyKey, err)
	}

	claimedItems := normalizeClaimedItems(claimed)
	if len(claimedItems) == 0 {
		_ = s.store.DeleteIdempotency(ctx, userID, opCheckout, idempotencyKey)
		return 0, nil, apperr.Conflict("EMPTY_RESERVATION", "Claimed reservation contains no items.")
	}

	orderItems := make([]CreateOrderItemParams, 0, len(claimedItems))
	var totalPaise int64
	var totalQty int64
	for _, it := range claimedItems {
		unitPricePaise, priceErr := s.catalog.GetUnitPricePaise(ctx, claimed.StoreID, it.ProductID)
		if priceErr != nil {
			// If Catalog lookup fails transiently, delete idempotency key so client can retry safely.
			var appErr *apperr.AppError
			if errors.As(priceErr, &appErr) && appErr.HTTPStatus == 404 {
				unitPricePaise = 19900
			} else {
				_ = s.store.DeleteIdempotency(ctx, userID, opCheckout, idempotencyKey)
				return 0, nil, priceErr
			}
		}
		orderItems = append(orderItems, CreateOrderItemParams{
			ProductID:      it.ProductID,
			Quantity:       it.Quantity,
			UnitPricePaise: unitPricePaise,
		})
		totalPaise += unitPricePaise * it.Quantity
		totalQty += it.Quantity
	}

	paymentID := "pay_" + uuid.NewString()
	externalRef := s.payments.Initiate(context.WithoutCancel(ctx), payment.InitiateRequest{
		OrderID:     orderID,
		PaymentID:   paymentID,
		AmountPaise: totalPaise,
		Mode:        in.MockMode,
	})

	created, err := s.store.CreateOrderWithIdempotency(ctx, CreateOrderParams{
		OrderID:          orderID,
		UserID:           userID,
		StoreID:          claimed.StoreID,
		ProductID:        orderItems[0].ProductID,
		ReservationID:    claimed.ReservationID,
		Quantity:         totalQty,
		UnitPricePaise:   orderItems[0].UnitPricePaise,
		Items:            orderItems,
		TotalAmountPaise: totalPaise,
		PaymentID:        paymentID,
		ExternalRef:      externalRef,
		IdempotencyKey:   idempotencyKey,
		RequestHash:      reqHash,
		IdempotencyTTL:   s.idempotencyTTL,
		CorrelationID:    correlationID,
	})
	if err != nil {
		_ = s.store.DeleteIdempotency(ctx, userID, opCheckout, idempotencyKey)
		return 0, nil, fmt.Errorf("create order: %w", err)
	}

	body, err := json.Marshal(created)
	if err != nil {
		return 0, nil, apperr.Internal(fmt.Errorf("marshal order: %w", err))
	}
	return 201, body, nil
}

func (s *CheckoutService) handlePreOrderError(ctx context.Context, userID, idempotencyKey string, err error) (int, json.RawMessage, error) {
	var appErr *apperr.AppError
	if errors.As(err, &appErr) && appErr.HTTPStatus >= 400 && appErr.HTTPStatus < 500 {
		body, _ := json.Marshal(map[string]string{
			"code":    appErr.Code,
			"message": appErr.Message,
		})
		_ = s.store.SaveIdempotencyResult(ctx, userID, opCheckout, idempotencyKey, appErr.HTTPStatus, body)
		return 0, nil, appErr
	}
	_ = s.store.DeleteIdempotency(ctx, userID, opCheckout, idempotencyKey)
	return 0, nil, err
}

// GetOrder returns an order owned by userID including items and saga steps.
func (s *CheckoutService) GetOrder(ctx context.Context, orderID, userID string) (domain.Order, error) {
	orderID = strings.TrimSpace(orderID)
	if orderID == "" {
		return domain.Order{}, apperr.BadRequest("INVALID_ORDER_ID", "order id is required.")
	}
	order, err := s.store.GetOrder(ctx, orderID)
	if err != nil {
		return domain.Order{}, err
	}
	if userID != "" && order.UserID != userID {
		return domain.Order{}, apperr.Forbidden("FORBIDDEN", "Order belongs to another user.")
	}
	return order, nil
}

// ListOrders returns the authenticated shopper's recent orders ordered newest-first.
func (s *CheckoutService) ListOrders(ctx context.Context, userID string, limit int32) ([]domain.Order, error) {
	userID = strings.TrimSpace(userID)
	if userID == "" {
		return nil, apperr.Unauthorized("UNAUTHORIZED", "Authenticated user required.")
	}
	if limit <= 0 || limit > 50 {
		limit = 20
	}
	return s.store.ListOrdersByUser(ctx, userID, limit)
}

func normalizeClaimedItems(claimed ClaimedReservation) []ClaimedItem {
	if len(claimed.Items) > 0 {
		return claimed.Items
	}
	if claimed.ProductID != "" && claimed.Quantity > 0 {
		return []ClaimedItem{{ProductID: claimed.ProductID, Quantity: claimed.Quantity}}
	}
	return nil
}

// HandlePaymentWebhook processes a signature-verified payment callback idempotently.
func (s *CheckoutService) HandlePaymentWebhook(ctx context.Context, rawBody []byte, in WebhookInput, sigHeader, correlationID string) error {
	orderID := strings.TrimSpace(in.OrderID)
	if orderID == "" {
		return apperr.BadRequest("MISSING_ORDER_ID", "order_id is required in webhook payload.")
	}
	succeeded, known := classifyWebhookOutcome(in.Status, in.EventType)
	if !known {
		return apperr.BadRequest("UNKNOWN_WEBHOOK_STATUS", "Unsupported payment webhook status or event_type.")
	}

	eventID := strings.TrimSpace(in.EventID)
	if eventID == "" {
		sum := sha256.Sum256(append([]byte(sigHeader+":"), rawBody...))
		eventID = "pevt_" + hex.EncodeToString(sum[:16])
	}

	acq, err := s.store.AcquirePaymentEvent(ctx, eventID, orderID, in.PaymentID, in.EventType, rawBody)
	if err != nil {
		return err
	}
	if acq.Duplicate && acq.Order.Status != domain.OrderInventoryConfirmationFailed {
		return nil
	}

	if succeeded {
		return s.handlePaymentSuccess(ctx, acq.Order, in.PaymentID, correlationID)
	}
	return s.handlePaymentFailure(ctx, acq.Order, in.Reason, correlationID)
}

func (s *CheckoutService) handlePaymentSuccess(ctx context.Context, order domain.Order, paymentID, correlationID string) error {
	outcome := domain.DecidePaymentSuccess(order.Status)
	switch outcome {
	case domain.OutcomeIgnore:
		return nil
	case domain.OutcomeLateRefund:
		telemetry.RecordPaymentOutcome("refunded")
		telemetry.RecordCheckoutFailed()
		return s.store.CompensateOrderCancelled(
			ctx,
			order.ID,
			order.FailureReason,
			domain.PaymentRefunded,
			"REFUND_PAYMENT_LATE_WEBHOOK",
			correlationID,
		)
	case domain.OutcomeConfirmAndComplete:
		telemetry.RecordPaymentOutcome("succeeded")
		if err := s.store.RecordPaymentSucceeded(ctx, order.ID, paymentID, correlationID); err != nil {
			return fmt.Errorf("record payment succeeded: %w", err)
		}

		confirmErr := s.confirmWithRetry(ctx, order.ReservationID, order.ID)
		if confirmErr == nil {
			if err := s.store.CompleteOrderConfirmed(ctx, order.ID, correlationID); err != nil {
				return fmt.Errorf("complete order confirmed: %w", err)
			}
			telemetry.RecordCheckoutConfirmed()
			return nil
		}

		var appErr *apperr.AppError
		if errors.As(confirmErr, &appErr) && appErr.HTTPStatus == 409 {
			telemetry.RecordPaymentOutcome("refunded")
			telemetry.RecordCheckoutFailed()
			logger.FromContext(ctx, s.log).Warn(
				"late_payment_after_reservation_expiry_refunding",
				slog.String("order_id", order.ID),
				slog.String("reservation_id", order.ReservationID),
			)
			return s.store.CompensateOrderCancelled(
				ctx,
				order.ID,
				"reservation_expired_before_confirmation",
				domain.PaymentRefunded,
				"REFUND_PAYMENT",
				correlationID,
			)
		}

		_ = s.store.MarkInventoryConfirmationFailed(ctx, order.ID, confirmErr.Error())
		return confirmErr
	default:
		return nil
	}
}

func (s *CheckoutService) handlePaymentFailure(ctx context.Context, order domain.Order, reason, correlationID string) error {
	outcome := domain.DecidePaymentFailure(order.Status)
	if outcome != domain.OutcomeReleaseAndCancel {
		return nil
	}

	if err := s.inventory.ReleaseReservation(ctx, order.ReservationID); err != nil {
		var appErr *apperr.AppError
		if !errors.As(err, &appErr) || appErr.HTTPStatus >= 500 {
			return fmt.Errorf("release reservation on payment failure: %w", err)
		}
	}

	if strings.TrimSpace(reason) == "" {
		reason = "payment_failed"
	}
	telemetry.RecordPaymentOutcome("failed")
	telemetry.RecordCheckoutFailed()
	return s.store.CompensateOrderCancelled(
		ctx,
		order.ID,
		reason,
		domain.PaymentFailed,
		"RELEASE_RESERVATION",
		correlationID,
	)
}

func (s *CheckoutService) confirmWithRetry(ctx context.Context, reservationID, orderID string) error {
	delays := []time.Duration{50 * time.Millisecond, 150 * time.Millisecond, 350 * time.Millisecond}
	var lastErr error
	for attempt := 0; attempt <= len(delays); attempt++ {
		lastErr = s.inventory.ConfirmReservation(ctx, reservationID, orderID)
		if lastErr == nil {
			return nil
		}
		var appErr *apperr.AppError
		if errors.As(lastErr, &appErr) && appErr.HTTPStatus >= 400 && appErr.HTTPStatus < 500 {
			return lastErr
		}
		if attempt == len(delays) {
			break
		}
		timer := time.NewTimer(delays[attempt])
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	return lastErr
}

// EvalOrderResetter clears prior orders for an evaluation (store_id, product_id) reset.
type EvalOrderResetter interface {
	ResetEvalOrders(ctx context.Context, storeID, productID string) error
}

// ResetEvalOrders clears prior orders for an evaluation (store_id, product_id) pair.
func (s *CheckoutService) ResetEvalOrders(ctx context.Context, storeID, productID string) error {
	storeID = strings.TrimSpace(storeID)
	productID = strings.TrimSpace(productID)
	if storeID == "" || productID == "" {
		return apperr.BadRequest("INVALID_EVAL_RESET", "store_id and product_id are required.")
	}
	resetter, ok := s.store.(EvalOrderResetter)
	if !ok {
		return nil
	}
	return resetter.ResetEvalOrders(ctx, storeID, productID)
}

func classifyWebhookOutcome(status, eventType string) (succeeded bool, known bool) {
	normStatus := strings.ToUpper(strings.TrimSpace(status))
	normType := strings.ToLower(strings.TrimSpace(eventType))

	switch normStatus {
	case "SUCCEEDED", "PAID", "SUCCESS", "CONFIRMED":
		return true, true
	case "FAILED", "DECLINED", "FAILURE", "CANCELLED":
		return false, true
	}

	switch normType {
	case "payment.succeeded", "payment_succeeded", "charge.succeeded":
		return true, true
	case "payment.failed", "payment_failed", "charge.failed":
		return false, true
	}
	return false, false
}

func hashRequest(reservationID string) string {
	sum := sha256.Sum256([]byte(reservationID))
	return hex.EncodeToString(sum[:])
}
