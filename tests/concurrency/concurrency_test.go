package concurrency_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	invapp "github.com/blinkut/blinkut/internal/inventory/application"
	invpg "github.com/blinkut/blinkut/internal/inventory/repository/postgres"
	"github.com/blinkut/blinkut/migrations"
	"github.com/blinkut/blinkut/pkg/database"
	apperr "github.com/blinkut/blinkut/pkg/errors"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

func openInventoryTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	dsn := os.Getenv("BLINKUT_TEST_INVENTORY_DSN")
	if dsn == "" {
		pgContainer, err := postgres.Run(
			ctx,
			"postgres:17-alpine",
			postgres.WithDatabase("inventory_db"),
			postgres.WithUsername("blinkut"),
			postgres.WithPassword("blinkut_test"),
			testcontainers.WithWaitStrategy(
				wait.ForLog("database system is ready to accept connections").
					WithOccurrence(2).
					WithStartupTimeout(60*time.Second),
			),
		)
		if err != nil {
			t.Skipf("skipping postgres concurrency test (no BLINKUT_TEST_INVENTORY_DSN and docker unavailable): %v", err)
		}
		t.Cleanup(func() {
			_ = testcontainers.TerminateContainer(pgContainer)
		})
		dsn, err = pgContainer.ConnectionString(ctx, "sslmode=disable")
		if err != nil {
			t.Fatalf("connection string: %v", err)
		}
	}

	pool, err := database.NewPool(ctx, database.PoolOptions{
		DSN:      dsn,
		MaxConns: 50,
		MinConns: 5,
	})
	if err != nil {
		t.Fatalf("new pool: %v", err)
	}
	t.Cleanup(pool.Close)

	migFS, err := migrations.SubFS("inventory")
	if err != nil {
		t.Fatalf("migrations subfs: %v", err)
	}
	if err := database.ApplyMigrations(ctx, pool, migFS); err != nil {
		t.Fatalf("apply inventory migrations: %v", err)
	}
	return pool
}

func TestConcurrencyZeroOversell10000For1000(t *testing.T) {
	pool := openInventoryTestPool(t)
	store := invpg.NewStore(pool)
	svc := invapp.NewService(store, 5*time.Minute, 15*time.Minute, func() string {
		return "res_" + uuid.NewString()
	})

	ctx := context.Background()
	const (
		storeID       = "store_hammer_12"
		productID     = "hot_hammer_45"
		initialStock  = int64(1000)
		totalRequests = 10000
	)

	if _, err := svc.ResetEvalStock(ctx, storeID, productID, initialStock, "test_seed"); err != nil {
		t.Fatalf("reset eval stock: %v", err)
	}

	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(totalRequests)

	var successes atomic.Int64
	var conflicts atomic.Int64
	var unexpected atomic.Int64

	// Cap active in-flight goroutines at 250 so Windows/Postgres sockets stay saturated cleanly.
	sem := make(chan struct{}, 250)

	for i := range totalRequests {
		go func(idx int) {
			defer wg.Done()
			<-start
			sem <- struct{}{}
			defer func() { <-sem }()

			reqCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
			defer cancel()

			_, _, err := svc.ReserveStock(reqCtx, fmt.Sprintf("user_%d", idx), storeID, productID, 1, fmt.Sprintf("cid_%d", idx))
			if err == nil {
				successes.Add(1)
				return
			}
			var appErr *apperr.AppError
			if errors.As(err, &appErr) && appErr.HTTPStatus == 409 {
				conflicts.Add(1)
				return
			}
			unexpected.Add(1)
		}(i)
	}

	close(start)
	wg.Wait()

	if unexpected.Load() != 0 {
		t.Fatalf("expected 0 unexpected errors, got %d", unexpected.Load())
	}
	if successes.Load() != initialStock {
		t.Fatalf("expected exactly %d successes, got %d (conflicts=%d)", initialStock, successes.Load(), conflicts.Load())
	}
	if conflicts.Load() != totalRequests-initialStock {
		t.Fatalf("expected %d conflicts, got %d", totalRequests-initialStock, conflicts.Load())
	}

	inv, err := store.GetInventory(ctx, storeID, productID)
	if err != nil {
		t.Fatalf("get inventory: %v", err)
	}
	if !inv.HoldsInvariant() {
		t.Fatalf("inventory invariant violated: %+v", inv)
	}
	if inv.AvailableStock != 0 || inv.ReservedStock != initialStock || inv.SoldStock != 0 || inv.TotalStock != initialStock {
		t.Fatalf("unexpected inventory balances after hammer: %+v", inv)
	}

	violations, err := svc.ListInvariantViolations(ctx)
	if err != nil {
		t.Fatalf("list invariant violations: %v", err)
	}
	if len(violations) != 0 {
		t.Fatalf("expected 0 DB invariant violations, got %d", len(violations))
	}

	var activeCount int64
	if err := pool.QueryRow(ctx,
		`SELECT COUNT(*) FROM reservations WHERE store_id = $1 AND product_id = $2 AND status = 'ACTIVE'`,
		storeID, productID,
	).Scan(&activeCount); err != nil {
		t.Fatalf("count active reservations: %v", err)
	}
	if activeCount != initialStock {
		t.Fatalf("expected %d ACTIVE reservations, got %d", initialStock, activeCount)
	}
}

func TestExpiryVsClaimRace(t *testing.T) {
	pool := openInventoryTestPool(t)
	store := invpg.NewStore(pool)
	svc := invapp.NewService(store, 40*time.Millisecond, 15*time.Minute, func() string {
		return "res_" + uuid.NewString()
	})

	ctx := context.Background()
	const storeID = "store_race_1"
	const productID = "product_race_1"
	const iterations = 25

	if _, err := svc.ResetEvalStock(ctx, storeID, productID, iterations, "race_seed"); err != nil {
		t.Fatalf("reset eval stock: %v", err)
	}

	var claimedWins atomic.Int64
	var expiredWins atomic.Int64

	for i := range iterations {
		userID := fmt.Sprintf("user_race_%d", i)
		res, _, err := svc.ReserveStock(ctx, userID, storeID, productID, 1, fmt.Sprintf("cid_r_%d", i))
		if err != nil {
			t.Fatalf("reserve %d: %v", i, err)
		}

		// Sleep past the 40ms TTL, then race ClaimForCommit against ExpireBatch.
		time.Sleep(60 * time.Millisecond)

		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(2)

		var claimSucceeded bool
		go func() {
			defer wg.Done()
			<-start
			_, claimErr := svc.ClaimForCommit(ctx, res.ID, userID, fmt.Sprintf("ord_race_%d", i))
			claimSucceeded = claimErr == nil
		}()

		go func() {
			defer wg.Done()
			<-start
			_, _ = svc.ExpireBatch(ctx, 100)
		}()

		close(start)
		wg.Wait()

		// A concurrent ExpireBatch using FOR UPDATE SKIP LOCKED can legitimately skip
		// a row momentarily locked by an expiring ClaimForCommit; the next worker tick sweeps it.
		if _, err := svc.ExpireBatch(ctx, 100); err != nil {
			t.Fatalf("sweep expire batch: %v", err)
		}

		finalRes, err := svc.GetReservation(ctx, res.ID, userID)
		if err != nil {
			t.Fatalf("get reservation %s: %v", res.ID, err)
		}
		switch finalRes.Status {
		case "COMMITTING":
			if !claimSucceeded {
				t.Fatalf("reservation %s is COMMITTING even though claim failed", res.ID)
			}
			claimedWins.Add(1)
		case "EXPIRED":
			if claimSucceeded {
				t.Fatalf("reservation %s is EXPIRED even though claim succeeded", res.ID)
			}
			expiredWins.Add(1)
		default:
			t.Fatalf("unexpected final status %s for reservation %s", finalRes.Status, res.ID)
		}
	}

	inv, err := store.GetInventory(ctx, storeID, productID)
	if err != nil {
		t.Fatalf("get inventory: %v", err)
	}
	if !inv.HoldsInvariant() {
		t.Fatalf("inventory invariant violated after race: %+v", inv)
	}
	if inv.ReservedStock != claimedWins.Load() || inv.AvailableStock != iterations-claimedWins.Load() {
		t.Fatalf("inventory mismatch: inv=%+v claimed=%d expired=%d", inv, claimedWins.Load(), expiredWins.Load())
	}
}
