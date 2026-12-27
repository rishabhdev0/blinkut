// Package postgres implements durable notification_db persistence using sqlc and pgx.
package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/blinkut/blinkut/internal/notification/domain"
	"github.com/blinkut/blinkut/internal/notification/repository/postgres/sqlcdb"
	"github.com/blinkut/blinkut/pkg/database"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Store persists processed events, notification jobs, and delivery attempts in notification_db.
type Store struct {
	pool *pgxpool.Pool
	q    *sqlcdb.Queries
}

// NewStore constructs a PostgreSQL-backed notification Store.
func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{
		pool: pool,
		q:    sqlcdb.New(pool),
	}
}

// IngestOrderEvent atomically records processed_events and enqueues deduplicated notification jobs.
func (s *Store) IngestOrderEvent(ctx context.Context, consumerName, eventID string, maxAttempts int32, specs []domain.JobSpec) (int, error) {
	createdCount := 0
	err := database.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		q := s.q.WithTx(tx)

		inserted, err := q.InsertNotificationProcessedEvent(ctx, sqlcdb.InsertNotificationProcessedEventParams{
			ConsumerName: consumerName,
			EventID:      eventID,
		})
		if err != nil {
			return fmt.Errorf("insert notification processed_event: %w", err)
		}
		if inserted == 0 {
			return nil
		}

		for _, spec := range specs {
			jobID := "ntf_" + uuid.NewString()
			reqPayload, err := json.Marshal(domain.DeliveryRequest{
				JobID:    jobID,
				OrderID:  spec.OrderID,
				UserID:   spec.UserID,
				Channel:  spec.Channel,
				DedupKey: spec.DedupKey,
				Subject:  spec.Subject,
				Body:     spec.Body,
			})
			if err != nil {
				return fmt.Errorf("marshal notification payload: %w", err)
			}

			n, err := q.CreateNotificationJob(ctx, sqlcdb.CreateNotificationJobParams{
				ID:          jobID,
				OrderID:     spec.OrderID,
				UserID:      spec.UserID,
				Channel:     spec.Channel,
				DedupKey:    spec.DedupKey,
				MaxAttempts: maxAttempts,
				Payload:     reqPayload,
			})
			if err != nil {
				return fmt.Errorf("create notification job: %w", err)
			}
			createdCount += int(n)
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return createdCount, nil
}

// ClaimDueBatch locks due jobs, extends a short 30s lease, and returns them so network I/O runs outside DB transactions.
func (s *Store) ClaimDueBatch(ctx context.Context, limit int32) ([]domain.Job, error) {
	var claimed []domain.Job
	err := database.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		q := s.q.WithTx(tx)
		rows, err := q.FetchDueNotificationJobsForUpdate(ctx, limit)
		if err != nil {
			return fmt.Errorf("fetch due notification jobs: %w", err)
		}
		claimed = make([]domain.Job, 0, len(rows))
		for _, r := range rows {
			// Extend lease by 30s so other workers skip this job while SMTP runs outside tx.
			if err := q.ScheduleNotificationRetry(ctx, sqlcdb.ScheduleNotificationRetryParams{
				ID:        r.ID,
				Attempts:  r.Attempts,
				LastError: r.LastError,
				DelayMs:   30000,
			}); err != nil {
				return fmt.Errorf("lease notification job %s: %w", r.ID, err)
			}
			claimed = append(claimed, domain.Job{
				ID:            r.ID,
				OrderID:       r.OrderID,
				UserID:        r.UserID,
				Channel:       r.Channel,
				DedupKey:      r.DedupKey,
				Status:        r.Status,
				Attempts:      r.Attempts,
				MaxAttempts:   r.MaxAttempts,
				NextAttemptAt: r.NextAttemptAt,
				LastError:     r.LastError,
				Payload:       r.Payload,
			})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return claimed, nil
}

// RecordSuccess logs the successful attempt and marks the job DELIVERED.
func (s *Store) RecordSuccess(ctx context.Context, job domain.Job, provider string) error {
	return database.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		q := s.q.WithTx(tx)
		if err := q.InsertDeliveryAttempt(ctx, sqlcdb.InsertDeliveryAttemptParams{
			ID:            "att_" + uuid.NewString(),
			JobID:         job.ID,
			AttemptNumber: job.Attempts + 1,
			Provider:      provider,
			Status:        "SUCCEEDED",
			ErrorDetail:   "",
		}); err != nil {
			return fmt.Errorf("insert delivery success attempt: %w", err)
		}
		return q.MarkNotificationDelivered(ctx, job.ID)
	})
}

// RecordFailure logs the failed attempt and schedules exponential backoff or DEAD_LETTERED state.
func (s *Store) RecordFailure(ctx context.Context, job domain.Job, provider, errMsg string, retryDelay time.Duration) (deadLettered bool, err error) {
	nextAttempt := job.Attempts + 1
	deadLettered = nextAttempt >= job.MaxAttempts
	err = database.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		q := s.q.WithTx(tx)
		if err := q.InsertDeliveryAttempt(ctx, sqlcdb.InsertDeliveryAttemptParams{
			ID:            "att_" + uuid.NewString(),
			JobID:         job.ID,
			AttemptNumber: nextAttempt,
			Provider:      provider,
			Status:        "FAILED",
			ErrorDetail:   errMsg,
		}); err != nil {
			return fmt.Errorf("insert delivery failed attempt: %w", err)
		}
		if deadLettered {
			return q.MarkNotificationDeadLetter(ctx, sqlcdb.MarkNotificationDeadLetterParams{
				ID:        job.ID,
				Attempts:  nextAttempt,
				LastError: errMsg,
			})
		}
		return q.ScheduleNotificationRetry(ctx, sqlcdb.ScheduleNotificationRetryParams{
			ID:        job.ID,
			Attempts:  nextAttempt,
			LastError: errMsg,
			DelayMs:   max(retryDelay.Milliseconds(), 1),
		})
	})
	return deadLettered, err
}

// ListJobsByOrder returns all notification jobs for orderID.
func (s *Store) ListJobsByOrder(ctx context.Context, orderID string) ([]domain.Job, error) {
	rows, err := s.q.ListNotificationJobsByOrder(ctx, orderID)
	if err != nil {
		return nil, fmt.Errorf("list notification jobs: %w", err)
	}
	out := make([]domain.Job, 0, len(rows))
	for _, r := range rows {
		out = append(out, domain.Job{
			ID:            r.ID,
			OrderID:       r.OrderID,
			UserID:        r.UserID,
			Channel:       r.Channel,
			DedupKey:      r.DedupKey,
			Status:        r.Status,
			Attempts:      r.Attempts,
			MaxAttempts:   r.MaxAttempts,
			NextAttemptAt: r.NextAttemptAt,
			LastError:     r.LastError,
			Payload:       r.Payload,
		})
	}
	return out, nil
}
