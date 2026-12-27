// Package application ingests order events and dispatches deduplicated notification deliveries.
package application

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/blinkut/blinkut/internal/notification/domain"
	"github.com/blinkut/blinkut/internal/notification/providers"
	"github.com/blinkut/blinkut/pkg/broker"
	"github.com/blinkut/blinkut/pkg/outbox"
	"github.com/blinkut/blinkut/pkg/retry"
)

const ConsumerName = "notification-worker"

// Store defines notification persistence operations against notification_db.
type Store interface {
	IngestOrderEvent(ctx context.Context, consumerName, eventID string, maxAttempts int32, specs []domain.JobSpec) (int, error)
	ClaimDueBatch(ctx context.Context, limit int32) ([]domain.Job, error)
	RecordSuccess(ctx context.Context, job domain.Job, provider string) error
	RecordFailure(ctx context.Context, job domain.Job, provider, errMsg string, retryDelay time.Duration) (bool, error)
}

// DLQPublisher emits permanently failed notification jobs to notification.events.v1.dlq.
type DLQPublisher interface {
	PublishBatch(ctx context.Context, msgs []broker.Message) error
}

// Worker processes Redpanda order events into notification_db and runs the delivery loop.
type Worker struct {
	store       Store
	router      *providers.Router
	dlq         DLQPublisher
	maxAttempts int32
	schedule    []time.Duration
	pollEvery   time.Duration
	batchSize   int32
	log         *slog.Logger
}

// NewWorker constructs a notification Worker.
func NewWorker(
	store Store,
	router *providers.Router,
	dlq DLQPublisher,
	maxAttempts int32,
	schedule []time.Duration,
	pollEvery time.Duration,
	log *slog.Logger,
) *Worker {
	if maxAttempts <= 0 {
		maxAttempts = 5
	}
	if len(schedule) == 0 {
		schedule = retry.DefaultSchedule()
	}
	if pollEvery <= 0 {
		pollEvery = 250 * time.Millisecond
	}
	return &Worker{
		store:       store,
		router:      router,
		dlq:         dlq,
		maxAttempts: maxAttempts,
		schedule:    schedule,
		pollEvery:   pollEvery,
		batchSize:   50,
		log:         log,
	}
}

// HandleOrderEvent decodes order.events.v1 envelopes and enqueues deduplicated jobs.
func (w *Worker) HandleOrderEvent(ctx context.Context, msg broker.Message) error {
	var env outbox.Envelope
	if err := json.Unmarshal(msg.Value, &env); err != nil {
		return retry.Permanent(fmt.Errorf("decode order event envelope: %w", err))
	}
	if strings.TrimSpace(env.EventID) == "" {
		return retry.Permanent(fmt.Errorf("missing event_id"))
	}

	specs, err := domain.JobsForOrderEvent(env)
	if err != nil {
		return retry.Permanent(fmt.Errorf("map order event to notifications: %w", err))
	}
	created, err := w.store.IngestOrderEvent(ctx, ConsumerName, env.EventID, w.maxAttempts, specs)
	if err != nil {
		return err
	}
	if created > 0 {
		w.log.Debug("notification_jobs_enqueued", slog.String("event_id", env.EventID), slog.Int("count", created))
	}
	return nil
}

// RunDeliveryLoop polls due notification jobs and delivers them outside DB transactions until ctx cancels.
func (w *Worker) RunDeliveryLoop(ctx context.Context) {
	ticker := time.NewTicker(w.pollEvery)
	defer ticker.Stop()

	w.log.Info("notification_delivery_loop_started", slog.Duration("poll_every", w.pollEvery))
	for {
		select {
		case <-ctx.Done():
			w.log.Info("notification_delivery_loop_stopped")
			return
		case <-ticker.C:
			w.DeliverOnce(ctx)
		}
	}
}

// DeliverOnce claims one batch of due jobs and sends each through its channel provider.
func (w *Worker) DeliverOnce(ctx context.Context) int {
	claimCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	jobs, err := w.store.ClaimDueBatch(claimCtx, w.batchSize)
	cancel()
	if err != nil {
		w.log.Error("claim_notification_batch_failed", slog.String("error", err.Error()))
		return 0
	}

	delivered := 0
	for _, job := range jobs {
		var req domain.DeliveryRequest
		if err := json.Unmarshal(job.Payload, &req); err != nil {
			_, _ = w.store.RecordFailure(ctx, job, "payload-decoder", err.Error(), 0)
			continue
		}

		sendCtx, sendCancel := context.WithTimeout(ctx, 5*time.Second)
		providerName, sendErr := w.router.Send(sendCtx, req)
		sendCancel()

		if sendErr == nil {
			if err := w.store.RecordSuccess(ctx, job, providerName); err != nil {
				w.log.Error("record_notification_success_failed", slog.String("job_id", job.ID), slog.String("error", err.Error()))
				continue
			}
			delivered++
			continue
		}

		delay := retry.DelayForAttempt(w.schedule, int(job.Attempts)+1, 0.2)
		deadLettered, recErr := w.store.RecordFailure(ctx, job, providerName, sendErr.Error(), delay)
		if recErr != nil {
			w.log.Error("record_notification_failure_failed", slog.String("job_id", job.ID), slog.String("error", recErr.Error()))
			continue
		}

		if deadLettered && w.dlq != nil {
			dlqBody, _ := json.Marshal(broker.DLQEnvelope{
				OriginalEventID: job.ID,
				OriginalTopic:   broker.TopicNotificationEvents,
				PartitionKey:    job.OrderID,
				Consumer:        ConsumerName,
				Attempts:        int(job.Attempts) + 1,
				ErrorCode:       "PROVIDER_DELIVERY_EXHAUSTED",
				ErrorMessage:    sendErr.Error(),
				FailedAt:        time.Now().UTC(),
				OriginalPayload: job.Payload,
			})
			_ = w.dlq.PublishBatch(ctx, []broker.Message{{
				Topic: broker.DLQTopic(broker.TopicNotificationEvents),
				Key:   job.OrderID,
				Value: dlqBody,
			}})
		}
	}
	return delivered
}
