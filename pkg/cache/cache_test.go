package cache_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinkut/blinkut/pkg/cache"
)

func TestJitteredTTLWithinBounds(t *testing.T) {
	base := 20 * time.Second
	jitter := 5 * time.Second
	for range 100 {
		got := cache.JitteredTTL(base, jitter)
		if got < base || got >= base+jitter {
			t.Fatalf("JitteredTTL(%v, %v) = %v out of bounds", base, jitter, got)
		}
	}
}

func TestCoalescedLoaderDeduplicatesConcurrentMisses(t *testing.T) {
	loader := cache.NewCoalescedLoader(4)
	var dbCalls atomic.Int32
	gate := make(chan struct{})

	var wg sync.WaitGroup
	errs := make(chan error, 16)
	vals := make(chan int, 16)

	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			v, _, err := cache.Do(context.Background(), loader, "catalog:store_1", time.Second, func(context.Context) (int, error) {
				dbCalls.Add(1)
				<-gate
				return 42, nil
			})
			if err != nil {
				errs <- err
				return
			}
			vals <- v
		}()
	}

	time.Sleep(25 * time.Millisecond)
	close(gate)
	wg.Wait()
	close(errs)
	close(vals)

	for err := range errs {
		t.Fatalf("unexpected error: %v", err)
	}
	for v := range vals {
		if v != 42 {
			t.Fatalf("value = %d, want 42", v)
		}
	}
	if dbCalls.Load() != 1 {
		t.Fatalf("expected 1 coalesced DB call, got %d", dbCalls.Load())
	}
}

func TestCoalescedLoaderBulkheadShedsExcessKeys(t *testing.T) {
	loader := cache.NewCoalescedLoader(2)
	releaseCh := make(chan struct{})
	started := make(chan struct{}, 2)

	for _, key := range []string{"k1", "k2"} {
		go func(k string) {
			_, _, _ = cache.Do(context.Background(), loader, k, time.Second, func(context.Context) (int, error) {
				started <- struct{}{}
				<-releaseCh
				return 1, nil
			})
		}(key)
	}

	<-started
	<-started

	_, _, err := cache.Do(context.Background(), loader, "k3", time.Second, func(context.Context) (int, error) {
		return 1, nil
	})
	close(releaseCh)

	if !errors.Is(err, cache.ErrFallbackSaturated) {
		t.Fatalf("expected ErrFallbackSaturated, got %v", err)
	}
}

func TestWaitingRoomLocalBulkheadFallbackWhenRedisNil(t *testing.T) {
	wr := cache.NewWaitingRoom(nil, cache.WaitingRoomConfig{
		MaxInflightPerSKU: 1,
		LocalBulkheadCap:  1,
	})

	t1, rel1, err := wr.Enter(context.Background(), "s1", "p1", "u1")
	if err != nil || !t1.Admitted {
		t.Fatalf("first Enter failed: ticket=%+v err=%v", t1, err)
	}

	t2, rel2, err := wr.Enter(context.Background(), "s1", "p1", "u2")
	rel2()
	if err != nil || t2.Admitted || t2.RetryAfterSeconds < 1 {
		t.Fatalf("second Enter should shed with RetryAfter >= 1, got ticket=%+v err=%v", t2, err)
	}

	rel1()

	t3, rel3, err := wr.Enter(context.Background(), "s1", "p1", "u2")
	defer rel3()
	if err != nil || !t3.Admitted {
		t.Fatalf("third Enter after release failed: ticket=%+v err=%v", t3, err)
	}
}
