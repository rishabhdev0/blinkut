package expiration_test

import (
	"context"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinkut/blinkut/internal/inventory/expiration"
)

type fakeExpirer struct {
	calls atomic.Int32
}

func (f *fakeExpirer) ExpireBatch(_ context.Context, batchSize int32) (int, error) {
	n := f.calls.Add(1)
	if n == 1 {
		return int(batchSize), nil
	}
	if n == 2 {
		return 3, nil
	}
	return 0, nil
}

func TestExpiryWorkerDrainsBatchesAndStopsGracefully(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	exp := &fakeExpirer{}
	worker := expiration.NewWorker(exp, 10*time.Millisecond, 10, log)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	done := make(chan struct{})
	go func() {
		defer close(done)
		worker.Run(ctx)
	}()

	deadline := time.Now().Add(1500 * time.Millisecond)
	for time.Now().Before(deadline) && exp.calls.Load() < 2 {
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	<-done

	if exp.calls.Load() < 2 {
		t.Fatalf("expected at least 2 batch calls, got %d", exp.calls.Load())
	}
}
