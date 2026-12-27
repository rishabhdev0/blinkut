package concurrency_test

import (
	"context"
	"testing"
	"time"

	invapp "github.com/blinkut/blinkut/internal/inventory/application"
	invpg "github.com/blinkut/blinkut/internal/inventory/repository/postgres"
	"github.com/google/uuid"
)

func TestUserCannotReleaseDuringPayment(t *testing.T) {
	svc := invapp.NewService(invpg.NewStore(openInventoryTestPool(t)), 5*time.Minute, 15*time.Minute,
		func() string { return "res_" + uuid.NewString() })
	ctx := context.Background()

	if _, err := svc.ResetEvalStock(ctx, "store_rel", "product_rel", 1, "seed"); err != nil {
		t.Fatal(err)
	}
	res, _, err := svc.ReserveStock(ctx, "user_1", "store_rel", "product_rel", 1, "c1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.ClaimForCommit(ctx, res.ID, "user_1", "order_1"); err != nil {
		t.Fatal(err)
	}

	if _, _, err := svc.ReleaseReservation(ctx, res.ID, "user_1", "c2"); err == nil {
		t.Fatal("user released a hold during payment")
	}
	if _, _, err := svc.ReleaseReservation(ctx, res.ID, "", "c3"); err != nil {
		t.Fatalf("internal release should work: %v", err)
	}
}