package outbox

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/blinkut/blinkut/pkg/broker"
	"github.com/blinkut/blinkut/pkg/telemetry"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Row mirrors one pending outbox_events row in a service database.
type Row struct {
	ID               string
	AggregateType    string
	AggregateID      string
	AggregateVersion int64
	EventType        string
	SchemaVersion    int32
	Payload          json.RawMessage
	CreatedAt        time.Time
	Attempts         int32
}

// Publisher sends ordered batches of messages to the event broker.
type Publisher interface {
	PublishBatch(ctx context.Context, msgs []broker.Message) error
}

// DispatcherConfig configures an outbox polling worker for one service database.
type DispatcherConfig struct {
	SourceName   string
	PollInterval time.Duration
	BatchSize    int
	WorkerIndex  int
	WorkerCount  int
}

// Dispatcher polls outbox_events in aggregate_version order and marks events published after broker ACK.
type Dispatcher struct {
	pool      *pgxpool.Pool
	publisher Publisher
	cfg       DispatcherConfig
	log       *slog.Logger
}

// NewDispatcher constructs an Outbox Dispatcher for pool.
func NewDispatcher(pool *pgxpool.Pool, publisher Publisher, cfg DispatcherConfig, log *slog.Logger) *Dispatcher {
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 150 * time.Millisecond
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 100
	}
	if cfg.WorkerCount <= 0 {
		cfg.WorkerCount = 1
	}
	if cfg.WorkerIndex < 0 || cfg.WorkerIndex >= cfg.WorkerCount {
		cfg.WorkerIndex = 0
	}
	return &Dispatcher{
		pool:      pool,
		publisher: publisher,
		cfg:       cfg,
		log:       log,
	}
}

// Run polls and flushes outbox events until ctx is cancelled.
func (d *Dispatcher) Run(ctx context.Context) {
	ticker := time.NewTicker(d.cfg.PollInterval)
	defer ticker.Stop()

	d.log.Info("outbox_dispatcher_started",
		slog.String("source", d.cfg.SourceName),
		slog.Int("worker_index", d.cfg.WorkerIndex),
		slog.Int("worker_count", d.cfg.WorkerCount),
	)
	for {
		select {
		case <-ctx.Done():
			d.log.Info("outbox_dispatcher_stopped", slog.String("source", d.cfg.SourceName))
			return
		case <-ticker.C:
			d.drain(ctx)
		}
	}
}

func (d *Dispatcher) drain(ctx context.Context) {
	d.sampleBacklog(ctx)
	for {
		if ctx.Err() != nil {
			return
		}
		batchCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		n, err := d.FlushOnce(batchCtx)
		cancel()
		if err != nil {
			d.log.Error("outbox_flush_failed", slog.String("source", d.cfg.SourceName), slog.String("error", err.Error()))
			return
		}
		if n < d.cfg.BatchSize {
			d.sampleBacklog(ctx)
			return
		}
	}
}

func (d *Dispatcher) sampleBacklog(ctx context.Context) {
	qCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var pending int64
	var ageSec float64
	if err := d.pool.QueryRow(qCtx, `
		SELECT COUNT(*)::BIGINT, COALESCE(EXTRACT(EPOCH FROM (NOW() - MIN(created_at))), 0)::DOUBLE PRECISION
		FROM outbox_events
		WHERE published_at IS NULL
	`).Scan(&pending, &ageSec); err == nil {
		telemetry.SetOutboxBacklog(d.cfg.SourceName, pending, ageSec)
	}
}

// FlushOnce reads one ordered batch of unpublished events, publishes to Redpanda, and marks them published.
func (d *Dispatcher) FlushOnce(ctx context.Context) (int, error) {
	rows, err := d.fetchPending(ctx)
	if err != nil {
		return 0, err
	}
	if len(rows) == 0 {
		return 0, nil
	}

	msgs := make([]broker.Message, 0, len(rows))
	ids := make([]string, 0, len(rows))
	for _, r := range rows {
		topic, ok := TopicForEvent(r.AggregateType, r.EventType)
		if !ok {
			d.log.Warn("unknown_outbox_event_route",
				slog.String("event_id", r.ID),
				slog.String("aggregate_type", r.AggregateType),
				slog.String("event_type", r.EventType),
			)
			ids = append(ids, r.ID)
			continue
		}
		msgs = append(msgs, broker.Message{
			Topic: topic,
			Key:   r.AggregateID,
			Value: r.Payload,
			Headers: map[string]string{
				"event_id":       r.ID,
				"event_type":     r.EventType,
				"aggregate_type": r.AggregateType,
			},
		})
		ids = append(ids, r.ID)
	}

	if len(msgs) > 0 {
		if err := d.publisher.PublishBatch(ctx, msgs); err != nil {
			_, _ = d.pool.Exec(ctx, `UPDATE outbox_events SET attempts = attempts + 1 WHERE id = ANY($1)`, ids)
			return 0, fmt.Errorf("publish outbox batch: %w", err)
		}
	}

	if _, err := d.pool.Exec(ctx, `UPDATE outbox_events SET published_at = NOW() WHERE id = ANY($1)`, ids); err != nil {
		return 0, fmt.Errorf("mark outbox published: %w", err)
	}

	d.log.Debug("outbox_batch_published", slog.String("source", d.cfg.SourceName), slog.Int("count", len(rows)))
	return len(rows), nil
}

func (d *Dispatcher) fetchPending(ctx context.Context) ([]Row, error) {
	query := `
		SELECT id, aggregate_type, aggregate_id, aggregate_version, event_type, schema_version, payload, created_at, attempts
		FROM outbox_events
		WHERE published_at IS NULL
		ORDER BY aggregate_id ASC, aggregate_version ASC, created_at ASC
		LIMIT $1`
	args := []any{d.cfg.BatchSize}

	if d.cfg.WorkerCount > 1 {
		query = `
			SELECT id, aggregate_type, aggregate_id, aggregate_version, event_type, schema_version, payload, created_at, attempts
			FROM outbox_events
			WHERE published_at IS NULL
			  AND mod(abs(hashtext(aggregate_id)), $1) = $2
			ORDER BY aggregate_id ASC, aggregate_version ASC, created_at ASC
			LIMIT $3`
		args = []any{d.cfg.WorkerCount, d.cfg.WorkerIndex, d.cfg.BatchSize}
	}

	rows, err := d.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("query outbox_events: %w", err)
	}
	defer rows.Close()

	var out []Row
	for rows.Next() {
		var r Row
		if err := rows.Scan(
			&r.ID,
			&r.AggregateType,
			&r.AggregateID,
			&r.AggregateVersion,
			&r.EventType,
			&r.SchemaVersion,
			&r.Payload,
			&r.CreatedAt,
			&r.Attempts,
		); err != nil {
			return nil, fmt.Errorf("scan outbox row: %w", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate outbox rows: %w", err)
	}
	return out, nil
}

// TopicForEvent maps (aggregate_type, event_type) to its canonical Redpanda topic.
func TopicForEvent(aggregateType, eventType string) (string, bool) {
	switch aggregateType {
	case "inventory":
		return broker.TopicInventoryEvents, true
	case "catalog":
		return broker.TopicCatalogEvents, true
	case "notification":
		return broker.TopicNotificationEvents, true
	case "order":
		switch eventType {
		case "PaymentSucceeded", "PaymentFailed", "PaymentRefunded":
			return broker.TopicPaymentEvents, true
		default:
			return broker.TopicOrderEvents, true
		}
	default:
		return "", false
	}
}
