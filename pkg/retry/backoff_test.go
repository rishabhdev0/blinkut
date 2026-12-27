package retry_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/blinkut/blinkut/pkg/retry"
)

func TestRetryDo(t *testing.T) {
	schedule := []time.Duration{2 * time.Millisecond, 4 * time.Millisecond}

	t.Run("recovers on third attempt", func(t *testing.T) {
		calls := 0
		attempts, err := retry.Do(context.Background(), 5, schedule, func(context.Context) error {
			calls++
			if calls < 3 {
				return errors.New("transient timeout")
			}
			return nil
		})
		if err != nil || attempts != 3 {
			t.Fatalf("attempts=%d err=%v, want attempts=3 err=nil", attempts, err)
		}
	})

	t.Run("stops immediately on permanent error", func(t *testing.T) {
		calls := 0
		attempts, err := retry.Do(context.Background(), 5, schedule, func(context.Context) error {
			calls++
			return retry.Permanent(errors.New("bad schema"))
		})
		if !retry.IsPermanent(err) || attempts != 1 || calls != 1 {
			t.Fatalf("expected immediate permanent abort: attempts=%d calls=%d err=%v", attempts, calls, err)
		}
	})

	t.Run("exhausts maxAttempts", func(t *testing.T) {
		attempts, err := retry.Do(context.Background(), 3, schedule, func(context.Context) error {
			return errors.New("still down")
		})
		if err == nil || attempts != 3 {
			t.Fatalf("expected err after 3 attempts, got attempts=%d err=%v", attempts, err)
		}
	})
}
