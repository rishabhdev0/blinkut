package cache

import (
	"context"
	"errors"
	"time"

	"github.com/blinkut/blinkut/pkg/resilience"
	"golang.org/x/sync/singleflight"
)

// ErrFallbackSaturated indicates the bounded DB fallback concurrency limit is currently full.
var ErrFallbackSaturated = errors.New("database fallback concurrency limit reached")

// CoalescedLoader deduplicates concurrent misses per key and enforces a bounded DB concurrency cap.
type CoalescedLoader struct {
	group    singleflight.Group
	bulkhead *resilience.Bulkhead
}

// NewCoalescedLoader constructs a CoalescedLoader allowing up to maxConcurrentDB simultaneous misses.
func NewCoalescedLoader(maxConcurrentDB int) *CoalescedLoader {
	return &CoalescedLoader{
		bulkhead: resilience.NewBulkhead(maxConcurrentDB),
	}
}

// Do coalesces concurrent fn invocations for key and protects fn behind a bounded bulkhead.
// Individual caller cancellations abort waiting without canceling the shared load for other callers.
func Do[T any](
	ctx context.Context,
	loader *CoalescedLoader,
	key string,
	loadTimeout time.Duration,
	fn func(context.Context) (T, error),
) (T, bool, error) {
	if loader == nil {
		var zero T
		if ctx.Err() != nil {
			return zero, false, ctx.Err()
		}
		val, err := fn(ctx)
		return val, false, err
	}
	if loadTimeout <= 0 {
		loadTimeout = 3 * time.Second
	}

	ch := loader.group.DoChan(key, func() (any, error) {
		release, ok := loader.bulkhead.Acquire(context.Background())
		if !ok {
			return nil, ErrFallbackSaturated
		}
		defer release()

		baseCtx := context.WithoutCancel(ctx)
		loadCtx, cancel := context.WithTimeout(baseCtx, loadTimeout)
		defer cancel()
		return fn(loadCtx)
	})

	select {
	case <-ctx.Done():
		var zero T
		return zero, false, ctx.Err()
	case res := <-ch:
		if res.Err != nil {
			var zero T
			return zero, res.Shared, res.Err
		}
		val, _ := res.Val.(T)
		return val, res.Shared, nil
	}
}
