package application_test

import (
	"context"
	"testing"
	"time"

	"github.com/blinkut/blinkut/internal/inventory/application"
	"github.com/blinkut/blinkut/internal/inventory/domain"
	apperr "github.com/blinkut/blinkut/pkg/errors"
)

type recordingInvStore struct {
	lastParams application.ReserveParams
}

func (r *recordingInvStore) ReserveStock(_ context.Context, params application.ReserveParams) (domain.Reservation, domain.Inventory, error) {
	r.lastParams = params
	return domain.Reservation{ID: params.ReservationID, StoreID: params.StoreID, ProductID: params.ProductID, Quantity: params.Quantity, Status: domain.ReservationActive}, domain.Inventory{}, nil
}

func (r *recordingInvStore) ReserveBasket(_ context.Context, params application.ReserveParams) (domain.Reservation, []domain.Inventory, error) {
	r.lastParams = params
	items := make([]domain.ReservationItem, 0, len(params.Items))
	invs := make([]domain.Inventory, 0, len(params.Items))
	for _, it := range params.Items {
		items = append(items, domain.ReservationItem{ProductID: it.ProductID, Quantity: it.Quantity})
		invs = append(invs, domain.Inventory{StoreID: params.StoreID, ProductID: it.ProductID, AvailableStock: 10, ReservedStock: it.Quantity, TotalStock: 10 + it.Quantity})
	}
	return domain.Reservation{
		ID:        params.ReservationID,
		UserID:    params.UserID,
		StoreID:   params.StoreID,
		ProductID: params.ProductID,
		Quantity:  params.Quantity,
		Items:     items,
		Status:    domain.ReservationActive,
	}, invs, nil
}

func (r *recordingInvStore) ClaimForCommit(context.Context, string, string, string, time.Duration) (domain.Reservation, error) {
	return domain.Reservation{}, nil
}

func (r *recordingInvStore) ConfirmReservation(context.Context, string, string, string) (domain.Reservation, domain.Inventory, error) {
	return domain.Reservation{}, domain.Inventory{}, nil
}

func (r *recordingInvStore) ReleaseReservation(context.Context, string, string, string) (domain.Reservation, domain.Inventory, error) {
	return domain.Reservation{}, domain.Inventory{}, nil
}

func (r *recordingInvStore) GetReservation(context.Context, string) (domain.Reservation, error) {
	return domain.Reservation{}, nil
}

func (r *recordingInvStore) GetInventory(context.Context, string, string) (domain.Inventory, error) {
	return domain.Inventory{}, nil
}

func (r *recordingInvStore) ExpireBatch(context.Context, int32) (int, error) {
	return 0, nil
}

func (r *recordingInvStore) ResetEvalStock(context.Context, string, string, int64, string) (domain.Inventory, error) {
	return domain.Inventory{}, nil
}

func (r *recordingInvStore) Restock(context.Context, string, string, int64, string) (domain.Inventory, error) {
	return domain.Inventory{}, nil
}

func (r *recordingInvStore) ListInvariantViolations(context.Context) ([]domain.Inventory, error) {
	return nil, nil
}

func TestReserveBasketNormalizesMergesAndSortsItems(t *testing.T) {
	store := &recordingInvStore{}
	svc := application.NewService(store, time.Minute, time.Minute, func() string { return "res_multi_1" })

	res, invs, err := svc.ReserveBasket(context.Background(), "user_1", "store_001", []application.ReserveItem{
		{ProductID: "sku_z", Quantity: 1},
		{ProductID: "sku_a", Quantity: 2},
		{ProductID: "sku_z", Quantity: 3},
	}, "corr_multi", "idem_basket_1")
	if err != nil {
		t.Fatalf("ReserveBasket failed: %v", err)
	}
	if res.Quantity != 6 || len(res.Items) != 2 || len(invs) != 2 {
		t.Fatalf("unexpected basket result: res=%+v invs=%d", res, len(invs))
	}
	if store.lastParams.Items[0].ProductID != "sku_a" || store.lastParams.Items[0].Quantity != 2 {
		t.Fatalf("expected sku_a:2 sorted first, got %+v", store.lastParams.Items)
	}
	if store.lastParams.Items[1].ProductID != "sku_z" || store.lastParams.Items[1].Quantity != 4 {
		t.Fatalf("expected sku_z merged to 4 second, got %+v", store.lastParams.Items)
	}
	if store.lastParams.IdempotencyKey != "idem_basket_1" {
		t.Fatalf("expected idem_basket_1 propagated, got %q", store.lastParams.IdempotencyKey)
	}
}

func TestReserveBasketValidationAndDropWindow(t *testing.T) {
	cases := []struct {
		name      string
		userID    string
		storeID   string
		items     []application.ReserveItem
		dropStart time.Time
		wantCode  string
	}{
		{
			name:     "empty items fails 400",
			userID:   "u_1",
			storeID:  "store_001",
			wantCode: "INVALID_INPUT",
		},
		{
			name:     "non-positive item qty fails 400",
			userID:   "u_1",
			storeID:  "store_001",
			items:    []application.ReserveItem{{ProductID: "hot_01", Quantity: 0}},
			wantCode: "INVALID_QUANTITY",
		},
		{
			name:      "pre-drop timestamp rejects 409",
			userID:    "u_1",
			storeID:   "store_001",
			items:     []application.ReserveItem{{ProductID: "hot_01", Quantity: 1}},
			dropStart: time.Now().UTC().Add(time.Minute),
			wantCode:  "DROP_NOT_LIVE",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := &recordingInvStore{}
			svc := application.NewService(store, time.Minute, time.Minute, func() string { return "res_1" })
			if !tc.dropStart.IsZero() {
				svc.WithDropPolicy(tc.dropStart, 0)
			}
			_, _, err := svc.ReserveBasket(context.Background(), tc.userID, tc.storeID, tc.items, "cid")
			var appErr *apperr.AppError
			if err == nil || !apperrIs(err, &appErr) || appErr.Code != tc.wantCode {
				t.Fatalf("expected error code %q, got %v", tc.wantCode, err)
			}
		})
	}
}

func apperrIs(err error, target **apperr.AppError) bool {
	if ae, ok := err.(*apperr.AppError); ok {
		*target = ae
		return true
	}
	return false
}

func TestRestockSafetyUpperLimit(t *testing.T) {
	store := &recordingInvStore{}
	svc := application.NewService(store, time.Minute, time.Minute, func() string { return "res_1" })

	if _, err := svc.Restock(context.Background(), "store_001", "hot_01", 10001, "cid"); err == nil {
		t.Fatalf("expected Restock > 10000 units to fail safety validation")
	}
	if _, err := svc.Restock(context.Background(), "store_001", "hot_01", 25, "cid"); err != nil {
		t.Fatalf("expected valid Restock(25) to succeed, got %v", err)
	}
}
