package resilience_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinkut/blinkut/pkg/resilience"
)

func TestCircuitBreakerLifecycleAndShouldTrip(t *testing.T) {
	now := time.Unix(1700000000, 0)
	errInfra := errors.New("connection refused")
	errClient := errors.New("409 conflict")

	cb := resilience.NewCircuitBreaker(resilience.BreakerConfig{
		Name:              "test",
		FailureThreshold:  2,
		OpenTimeout:       5 * time.Second,
		HalfOpenMaxProbes: 1,
		ShouldTrip: func(err error) bool {
			return err != nil && !errors.Is(err, errClient)
		},
		Now: func() time.Time { return now },
	})

	// Non-trip domain error must never open breaker.
	for range 5 {
		err := cb.Execute(context.Background(), func(context.Context) error { return errClient })
		if !errors.Is(err, errClient) {
			t.Fatalf("unexpected error: %v", err)
		}
	}
	if cb.State() != resilience.StateClosed {
		t.Fatalf("expected closed after domain errors, got %v", cb.State())
	}

	// Two consecutive infra failures trip open.
	for range 2 {
		_ = cb.Execute(context.Background(), func(context.Context) error { return errInfra })
	}
	if cb.State() != resilience.StateOpen {
		t.Fatalf("expected open, got %v", cb.State())
	}
	if err := cb.Execute(context.Background(), func(context.Context) error { return nil }); !errors.Is(err, resilience.ErrCircuitOpen) {
		t.Fatalf("expected ErrCircuitOpen, got %v", err)
	}

	// Cooldown elapses -> HalfOpen probe fails -> re-opens.
	now = now.Add(6 * time.Second)
	if cb.State() != resilience.StateHalfOpen {
		t.Fatalf("expected half-open, got %v", cb.State())
	}
	_ = cb.Execute(context.Background(), func(context.Context) error { return errInfra })
	if cb.State() != resilience.StateOpen {
		t.Fatalf("expected re-open after failed probe, got %v", cb.State())
	}

	// Cooldown elapses -> HalfOpen probe succeeds -> Closed.
	now = now.Add(6 * time.Second)
	if err := cb.Execute(context.Background(), func(context.Context) error { return nil }); err != nil {
		t.Fatalf("probe expected success, got %v", err)
	}
	if cb.State() != resilience.StateClosed {
		t.Fatalf("expected closed after healthy probe, got %v", cb.State())
	}
}

func TestBulkheadConcurrencyCeiling(t *testing.T) {
	bh := resilience.NewBulkhead(4)
	if bh.Cap() != 4 {
		t.Fatalf("Cap = %d, want 4", bh.Cap())
	}

	var current atomic.Int32
	var maxObserved atomic.Int32
	var rejected atomic.Int32
	var wg sync.WaitGroup

	for range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rel, ok := bh.Acquire(context.Background())
			if !ok {
				rejected.Add(1)
				return
			}
			defer func() {
				rel()
				rel() // double release must remain safe
			}()
			n := current.Add(1)
			for {
				prev := maxObserved.Load()
				if n <= prev || maxObserved.CompareAndSwap(prev, n) {
					break
				}
			}
			time.Sleep(15 * time.Millisecond)
			current.Add(-1)
		}()
	}
	wg.Wait()

	if maxObserved.Load() > 4 {
		t.Fatalf("max concurrent = %d, exceeded cap 4", maxObserved.Load())
	}
	if rejected.Load() == 0 {
		t.Fatal("expected excess concurrent requests to be shed")
	}
	if bh.InFlight() != 0 {
		t.Fatalf("InFlight after drain = %d, want 0", bh.InFlight())
	}
}
