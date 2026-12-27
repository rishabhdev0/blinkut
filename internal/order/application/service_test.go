package application_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/blinkut/blinkut/internal/order/application"
	"github.com/blinkut/blinkut/internal/order/domain"
	"github.com/blinkut/blinkut/internal/order/payment"
	apperr "github.com/blinkut/blinkut/pkg/errors"
)

type fakeOrderStore struct {
	mu      sync.Mutex
	idem    map[string]application.IdempotencyDecision
	idemReq map[string]string
	orders  map[string]domain.Order
	events  map[string]bool
	refunds int
}

func newFakeOrderStore() *fakeOrderStore {
	return &fakeOrderStore{
		idem:    make(map[string]application.IdempotencyDecision),
		idemReq: make(map[string]string),
		orders:  make(map[string]domain.Order),
		events:  make(map[string]bool),
	}
}

func (f *fakeOrderStore) AcquireIdempotency(_ context.Context, userID, op, key, reqHash string, _ time.Duration) (application.IdempotencyDecision, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	k := userID + "|" + op + "|" + key
	if d, ok := f.idem[k]; ok {
		if f.idemReq[k] != reqHash {
			return application.IdempotencyDecision{State: "MISMATCH"}, nil
		}
		return d, nil
	}
	f.idemReq[k] = reqHash
	f.idem[k] = application.IdempotencyDecision{State: "IN_PROGRESS"}
	return application.IdempotencyDecision{State: "ACQUIRED"}, nil
}

func (f *fakeOrderStore) SaveIdempotencyResult(_ context.Context, userID, op, key string, status int, body json.RawMessage) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.idem[userID+"|"+op+"|"+key] = application.IdempotencyDecision{
		State:          "COMPLETED",
		ResponseStatus: status,
		ResponseBody:   body,
	}
	return nil
}

func (f *fakeOrderStore) DeleteIdempotency(_ context.Context, userID, op, key string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	k := userID + "|" + op + "|" + key
	delete(f.idem, k)
	delete(f.idemReq, k)
	return nil
}

func (f *fakeOrderStore) CreateOrderWithIdempotency(_ context.Context, params application.CreateOrderParams) (domain.Order, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ord := domain.Order{
		ID:               params.OrderID,
		UserID:           params.UserID,
		StoreID:          params.StoreID,
		ReservationID:    params.ReservationID,
		Status:           domain.OrderPaymentPending,
		TotalAmountPaise: params.TotalAmountPaise,
	}
	f.orders[ord.ID] = ord
	body, _ := json.Marshal(ord)
	f.idem[params.UserID+"|checkout|"+params.IdempotencyKey] = application.IdempotencyDecision{
		State:          "COMPLETED",
		ResponseStatus: 201,
		ResponseBody:   body,
	}
	return ord, nil
}

func (f *fakeOrderStore) GetOrder(_ context.Context, orderID string) (domain.Order, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ord, ok := f.orders[orderID]
	if !ok {
		return domain.Order{}, apperr.NotFound("ORDER_NOT_FOUND", "not found")
	}
	return ord, nil
}

func (f *fakeOrderStore) ListOrdersByUser(_ context.Context, userID string, limit int32) ([]domain.Order, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]domain.Order, 0)
	for _, ord := range f.orders {
		if ord.UserID == userID {
			out = append(out, ord)
			if int32(len(out)) >= limit {
				break
			}
		}
	}
	return out, nil
}

func (f *fakeOrderStore) AcquirePaymentEvent(_ context.Context, eventID, orderID, _, _ string, _ []byte) (application.WebhookAcquireResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ord, ok := f.orders[orderID]
	if !ok {
		return application.WebhookAcquireResult{}, apperr.NotFound("ORDER_NOT_FOUND", "not found")
	}
	dup := f.events[eventID]
	f.events[eventID] = true
	return application.WebhookAcquireResult{Duplicate: dup, Order: ord}, nil
}

func (f *fakeOrderStore) RecordPaymentSucceeded(_ context.Context, orderID, _, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	ord := f.orders[orderID]
	ord.Status = domain.OrderPaymentSucceeded
	f.orders[orderID] = ord
	return nil
}

func (f *fakeOrderStore) CompleteOrderConfirmed(_ context.Context, orderID, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	ord := f.orders[orderID]
	ord.Status = domain.OrderConfirmed
	f.orders[orderID] = ord
	return nil
}

func (f *fakeOrderStore) MarkInventoryConfirmationFailed(_ context.Context, orderID, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	ord := f.orders[orderID]
	ord.Status = domain.OrderInventoryConfirmationFailed
	f.orders[orderID] = ord
	return nil
}

func (f *fakeOrderStore) CompensateOrderCancelled(_ context.Context, orderID, reason, paymentStatus, _ string, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	ord := f.orders[orderID]
	ord.Status = domain.OrderCancelled
	ord.FailureReason = reason
	f.orders[orderID] = ord
	if paymentStatus == domain.PaymentRefunded {
		f.refunds++
	}
	return nil
}

type fakeInvClient struct {
	claims     int
	confirms   int
	releases   int
	confirmErr error
}

func (f *fakeInvClient) ClaimForCommit(_ context.Context, resID, userID, _ string) (application.ClaimedReservation, error) {
	f.claims++
	return application.ClaimedReservation{
		ReservationID: resID,
		UserID:        userID,
		StoreID:       "store_1",
		ProductID:     "hot_01",
		Quantity:      2,
	}, nil
}

func (f *fakeInvClient) ConfirmReservation(_ context.Context, _, _ string) error {
	f.confirms++
	return f.confirmErr
}

func (f *fakeInvClient) ReleaseReservation(_ context.Context, _ string) error {
	f.releases++
	return nil
}

type fakeCatClient struct{}

func (fakeCatClient) GetUnitPricePaise(_ context.Context, _, _ string) (int64, error) {
	return 25000, nil
}

type fakePayInitiator struct{}

func (fakePayInitiator) Initiate(_ context.Context, _ payment.InitiateRequest) string {
	return "mock_ref"
}

func TestCheckoutIdempotencyAndWebhookCompensation(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	store := newFakeOrderStore()
	inv := &fakeInvClient{}
	svc := application.NewCheckoutService(store, inv, fakeCatClient{}, fakePayInitiator{}, log)

	ctx := context.Background()

	// Missing Idempotency-Key fails 400
	if _, _, err := svc.Checkout(ctx, "user_1", "", application.CheckoutInput{ReservationID: "res_1"}, "cid_1"); err == nil {
		t.Fatal("expected missing Idempotency-Key to fail")
	}

	// First checkout creates order server-priced (2 * 25000 = 50000)
	status, body1, err := svc.Checkout(ctx, "user_1", "idem-1", application.CheckoutInput{ReservationID: "res_1"}, "cid_1")
	if err != nil || status != 201 {
		t.Fatalf("first checkout failed: status=%d err=%v", status, err)
	}

	// Duplicate key + same payload replays cached response without re-claiming inventory
	status2, body2, err := svc.Checkout(ctx, "user_1", "idem-1", application.CheckoutInput{ReservationID: "res_1"}, "cid_2")
	if err != nil || status2 != 201 || string(body1) != string(body2) {
		t.Fatalf("idempotent replay mismatch: status=%d err=%v", status2, err)
	}
	if inv.claims != 1 {
		t.Fatalf("expected exactly 1 inventory claim, got %d", inv.claims)
	}

	// Duplicate key + different payload returns 409
	if _, _, err := svc.Checkout(ctx, "user_1", "idem-1", application.CheckoutInput{ReservationID: "res_other"}, "cid_3"); err == nil {
		t.Fatal("expected mismatched payload with same Idempotency-Key to fail")
	}

	var ord domain.Order
	if err := json.Unmarshal(body1, &ord); err != nil {
		t.Fatalf("unmarshal order: %v", err)
	}
	if ord.TotalAmountPaise != 50000 {
		t.Fatalf("expected server-computed amount 50000, got %d", ord.TotalAmountPaise)
	}

	// Simulate expired reservation when webhook succeeds -> refund compensation
	inv.confirmErr = apperr.Conflict("RESERVATION_EXPIRED", "expired")
	if err := svc.HandlePaymentWebhook(ctx, []byte(`{}`), application.WebhookInput{
		EventID:   "pevt_1",
		OrderID:   ord.ID,
		Status:    "SUCCEEDED",
		EventType: "payment.succeeded",
	}, "sig", "cid_4"); err != nil {
		t.Fatalf("webhook compensation failed: %v", err)
	}

	updated, err := svc.GetOrder(ctx, ord.ID, "user_1")
	if err != nil {
		t.Fatalf("GetOrder: %v", err)
	}
	if updated.Status != domain.OrderCancelled || store.refunds != 1 {
		t.Fatalf("expected CANCELLED + 1 refund, got status=%s refunds=%d", updated.Status, store.refunds)
	}
}

type multiItemInvClient struct {
	fakeInvClient
}

func (m *multiItemInvClient) ClaimForCommit(_ context.Context, resID, userID, _ string) (application.ClaimedReservation, error) {
	m.claims++
	return application.ClaimedReservation{
		ReservationID: resID,
		UserID:        userID,
		StoreID:       "store_001",
		ProductID:     "hot_01",
		Quantity:      5,
		Items: []application.ClaimedItem{
			{ProductID: "hot_01", Quantity: 2},
			{ProductID: "hot_02", Quantity: 3},
		},
	}, nil
}

type priceMapCatalogClient map[string]int64

func (c priceMapCatalogClient) GetUnitPricePaise(_ context.Context, _, productID string) (int64, error) {
	if p, ok := c[productID]; ok {
		return p, nil
	}
	return 0, apperr.NotFound("NOT_FOUND", "not found")
}

func TestCheckoutMultiItemBasketAndListOrders(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	store := newFakeOrderStore()
	inv := &multiItemInvClient{}
	cat := priceMapCatalogClient{"hot_01": 25000, "hot_02": 10000}
	svc := application.NewCheckoutService(store, inv, cat, fakePayInitiator{}, log)

	status, body, err := svc.Checkout(context.Background(), "user_multi", "idem_multi_1", application.CheckoutInput{ReservationID: "res_basket_1"}, "cid_m1")
	if err != nil || status != 201 {
		t.Fatalf("multi-item checkout failed: status=%d err=%v", status, err)
	}
	var ord domain.Order
	if err := json.Unmarshal(body, &ord); err != nil {
		t.Fatalf("unmarshal multi-item order: %v", err)
	}
	if ord.TotalAmountPaise != 80000 {
		t.Fatalf("expected server sum 80000 (2*25000 + 3*10000), got %d", ord.TotalAmountPaise)
	}

	orders, err := svc.ListOrders(context.Background(), "user_multi", 10)
	if err != nil || len(orders) != 1 || orders[0].ID != ord.ID {
		t.Fatalf("unexpected ListOrders result: orders=%+v err=%v", orders, err)
	}
	if _, err := svc.ListOrders(context.Background(), " ", 10); err == nil {
		t.Fatalf("expected ListOrders empty user error")
	}
}
