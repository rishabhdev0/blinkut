// Package expiration runs background TTL sweeping of expired reservations.
package expiration

import (
	"context"
	"log/slog"
	"time"

	"github.com/blinkut/blinkut/pkg/telemetry"
)

// BatchExpirer releases a bounded batch of expired reservations.
type BatchExpirer interface {
	ExpireBatch(ctx context.Context, batchSize int32) (int, error)
}

// Worker periodically reclaims expired ACTIVE and timed-out COMMITTING reservations.
type Worker struct {
	expirer   BatchExpirer
	interval  time.Duration
	batchSize int32
	log       *slog.Logger
}

// NewWorker constructs an expiry Worker.
func NewWorker(expirer BatchExpirer, interval time.Duration, batchSize int32, log *slog.Logger) *Worker {
	if interval <= 0 {
		interval = time.Second
	}
	if batchSize <= 0 {
		batchSize = 100
	}
	return &Worker{
		expirer:   expirer,
		interval:  interval,
		batchSize: batchSize,
		log:       log,
	}
}

// Run polls and expires reservation batches until ctx is cancelled.
func (w *Worker) Run(ctx context.Context) {
	ticker := time.NewTicker(w.interval)
	defer ticker.Stop()

	w.log.Info("expiry_worker_started", slog.Duration("interval", w.interval), slog.Int("batch_size", int(w.batchSize)))
	for {
		select {
		case <-ctx.Done():
			w.log.Info("expiry_worker_stopped")
			return
		case <-ticker.C:
			w.runOnce(ctx)
		}
	}
}

func (w *Worker) runOnce(parent context.Context) {
	for {
		if parent.Err() != nil {
			return
		}
		batchCtx, cancel := context.WithTimeout(parent, 5*time.Second)
		expired, err := w.expirer.ExpireBatch(batchCtx, w.batchSize)
		cancel()
		if err != nil {
			w.log.Error("expiry_batch_failed", slog.String("error", err.Error()))
			return
		}
		if expired > 0 {
			telemetry.RecordReservationsExpired(expired)
			w.log.Info("reservations_expired", slog.Int("count", expired))
		}
		if expired < int(w.batchSize) {
			return
		}
	}
}
