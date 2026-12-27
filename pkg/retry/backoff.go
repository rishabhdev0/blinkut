// Package retry implements bounded exponential backoff with jitter and permanent error classification.
package retry

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"
)

// DefaultSchedule defines the production retry backoff schedule: 1s, 5s, 30s, 2m, 10m.
func DefaultSchedule() []time.Duration {
	return []time.Duration{
		1 * time.Second,
		5 * time.Second,
		30 * time.Second,
		2 * time.Minute,
		10 * time.Minute,
	}
}

type permanentError struct {
	err error
}

func (e permanentError) Error() string { return e.err.Error() }
func (e permanentError) Unwrap() error { return e.err }

// Permanent wraps err so retry loops abort immediately and route to DLQ.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return permanentError{err: err}
}

// IsPermanent reports whether err was marked non-retryable.
func IsPermanent(err error) bool {
	var p permanentError
	return errors.As(err, &p)
}

// DelayForAttempt returns the retry wait duration for 1-based failed attempt with +/- jitter.
func DelayForAttempt(schedule []time.Duration, attempt int, jitterFraction float64) time.Duration {
	if len(schedule) == 0 {
		return 0
	}
	idx := attempt - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(schedule) {
		idx = len(schedule) - 1
	}
	base := schedule[idx]
	if jitterFraction <= 0 || base <= 0 {
		return base
	}
	delta := (rand.Float64()*2 - 1) * jitterFraction * float64(base)
	d := time.Duration(float64(base) + delta)
	if d < 0 {
		return 0
	}
	return d
}

// Do runs fn up to maxAttempts times until success, permanent failure, or ctx cancellation.
func Do(ctx context.Context, maxAttempts int, schedule []time.Duration, fn func(context.Context) error) (attempts int, err error) {
	if maxAttempts < 1 {
		maxAttempts = 1
	}
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if ctx.Err() != nil {
			return attempt - 1, ctx.Err()
		}
		err = fn(ctx)
		if err == nil {
			return attempt, nil
		}
		if IsPermanent(err) || attempt == maxAttempts {
			return attempt, err
		}
		wait := DelayForAttempt(schedule, attempt, 0.2)
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return attempt, ctx.Err()
		case <-timer.C:
		}
	}
	return maxAttempts, err
}
