// Package resilience provides fail-fast circuit breakers and non-blocking concurrency bulkheads.
package resilience

import (
	"context"
	"errors"
	"sync"
	"time"
)

// ErrCircuitOpen indicates calls are short-circuited because the dependency breaker is open.
var ErrCircuitOpen = errors.New("circuit breaker open")

// CircuitState represents the breaker lifecycle.
type CircuitState int

const (
	StateClosed CircuitState = iota
	StateOpen
	StateHalfOpen
)

// BreakerConfig configures a CircuitBreaker instance.
type BreakerConfig struct {
	Name              string
	FailureThreshold  int
	OpenTimeout       time.Duration
	HalfOpenMaxProbes int
	ShouldTrip        func(error) bool
	Now               func() time.Time
}

// CircuitBreaker isolates flaky dependencies via Closed -> Open -> HalfOpen state transitions.
type CircuitBreaker struct {
	mu                sync.Mutex
	name              string
	state             CircuitState
	failures          int
	failureThreshold  int
	openTimeout       time.Duration
	halfOpenMaxProbes int
	activeProbes      int
	openedAt          time.Time
	shouldTrip        func(error) bool
	now               func() time.Time
}

// NewCircuitBreaker constructs a CircuitBreaker with sensible production defaults.
func NewCircuitBreaker(cfg BreakerConfig) *CircuitBreaker {
	if cfg.FailureThreshold <= 0 {
		cfg.FailureThreshold = 5
	}
	if cfg.OpenTimeout <= 0 {
		cfg.OpenTimeout = 10 * time.Second
	}
	if cfg.HalfOpenMaxProbes <= 0 {
		cfg.HalfOpenMaxProbes = 1
	}
	if cfg.ShouldTrip == nil {
		cfg.ShouldTrip = func(err error) bool { return err != nil }
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &CircuitBreaker{
		name:              cfg.Name,
		state:             StateClosed,
		failureThreshold:  cfg.FailureThreshold,
		openTimeout:       cfg.OpenTimeout,
		halfOpenMaxProbes: cfg.HalfOpenMaxProbes,
		shouldTrip:        cfg.ShouldTrip,
		now:               cfg.Now,
	}
}

// State returns the current breaker state, accounting for cooldown expiration into HalfOpen.
func (cb *CircuitBreaker) State() CircuitState {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	if cb.state == StateOpen && cb.now().Sub(cb.openedAt) >= cb.openTimeout {
		return StateHalfOpen
	}
	return cb.state
}

// Execute invokes fn when admitted by the breaker and updates state from its result.
func (cb *CircuitBreaker) Execute(ctx context.Context, fn func(context.Context) error) error {
	isProbe, err := cb.allow()
	if err != nil {
		return err
	}

	var completed bool
	defer func() {
		if !completed && isProbe {
			cb.finishProbe(errors.New("probe aborted"))
		}
	}()

	callErr := fn(ctx)
	completed = true
	cb.record(isProbe, callErr)
	return callErr
}

func (cb *CircuitBreaker) allow() (bool, error) {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	now := cb.now()
	switch cb.state {
	case StateClosed:
		return false, nil
	case StateOpen:
		if now.Sub(cb.openedAt) < cb.openTimeout {
			return false, ErrCircuitOpen
		}
		cb.state = StateHalfOpen
		cb.activeProbes = 1
		return true, nil
	case StateHalfOpen:
		if cb.activeProbes >= cb.halfOpenMaxProbes {
			return false, ErrCircuitOpen
		}
		cb.activeProbes++
		return true, nil
	default:
		return false, nil
	}
}

func (cb *CircuitBreaker) finishProbe(err error) {
	cb.record(true, err)
}

func (cb *CircuitBreaker) record(wasProbe bool, err error) {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	if wasProbe && cb.activeProbes > 0 {
		cb.activeProbes--
	}

	if err == nil || !cb.shouldTrip(err) {
		cb.failures = 0
		if wasProbe || cb.state == StateHalfOpen {
			cb.state = StateClosed
		}
		return
	}

	if cb.state == StateHalfOpen {
		cb.state = StateOpen
		cb.openedAt = cb.now()
		return
	}

	cb.failures++
	if cb.failures >= cb.failureThreshold {
		cb.state = StateOpen
		cb.openedAt = cb.now()
	}
}
