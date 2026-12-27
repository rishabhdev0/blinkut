package resilience

import (
	"context"
	"sync"
)

// Bulkhead caps simultaneous in-flight operations to shed load before exhausting pools.
type Bulkhead struct {
	sem chan struct{}
}

// NewBulkhead constructs a Bulkhead allowing up to capacity concurrent operations.
func NewBulkhead(capacity int) *Bulkhead {
	if capacity <= 0 {
		capacity = 64
	}
	return &Bulkhead{
		sem: make(chan struct{}, capacity),
	}
}

// Acquire tries immediately to enter the bulkhead without queueing; callers release via returned func.
func (b *Bulkhead) Acquire(_ context.Context) (func(), bool) {
	select {
	case b.sem <- struct{}{}:
		var once sync.Once
		return func() {
			once.Do(func() {
				<-b.sem
			})
		}, true
	default:
		return func() {}, false
	}
}

// InFlight returns the number of currently occupied bulkhead slots.
func (b *Bulkhead) InFlight() int {
	return len(b.sem)
}

// Cap returns the configured concurrency limit.
func (b *Bulkhead) Cap() int {
	return cap(b.sem)
}
