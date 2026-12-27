package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/blinkut/blinkut/pkg/broker"
	"github.com/blinkut/blinkut/pkg/config"
	"github.com/blinkut/blinkut/pkg/database"
	"github.com/blinkut/blinkut/pkg/logger"
	"github.com/blinkut/blinkut/pkg/outbox"
)

func main() {
	mode := flag.String("mode", "dlq", "Replay mode: dlq | outbox")
	topic := flag.String("topic", broker.DLQTopic(broker.TopicInventoryEvents), "DLQ topic for mode=dlq")
	eventID := flag.String("event-id", "", "Optional original event ID filter")
	limit := flag.Int("limit", 100, "Max events to replay")
	dryRun := flag.Bool("dry-run", false, "Inspect without republishing")
	sourceDB := flag.String("source-dsn", "", "Source database DSN for mode=outbox")
	resetCatDSN := flag.String("reset-projection-dsn", "", "Optional catalog_db DSN to clear projection processed_events before replay")
	aggregateID := flag.String("aggregate-id", "", "Optional aggregate_id filter for mode=outbox")
	flag.Parse()

	log := logger.New("replay-cli", config.String("LOG_LEVEL", "info"))
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	brokers := broker.ParseBrokers(config.String("REDPANDA_BROKERS", "localhost:19092"))

	switch *mode {
	case "dlq":
		n, err := broker.ReplayDLQ(ctx, brokers, *topic, "dlq-replay-cli", *eventID, *limit, *dryRun)
		if err != nil {
			log.Error("dlq_replay_failed", slog.String("error", err.Error()))
			os.Exit(1)
		}
		log.Info("dlq_replay_completed", slog.String("topic", *topic), slog.Int("replayed", n), slog.Bool("dry_run", *dryRun))

	case "outbox":
		dsn := *sourceDB
		if dsn == "" {
			dsn = config.String("INVENTORY_DB_DSN", "")
		}
		if dsn == "" {
			log.Error("missing_source_dsn")
			os.Exit(1)
		}
		n, err := replayOutbox(ctx, brokers, dsn, *resetCatDSN, *aggregateID, *limit, *dryRun)
		if err != nil {
			log.Error("outbox_replay_failed", slog.String("error", err.Error()))
			os.Exit(1)
		}
		log.Info("outbox_replay_completed", slog.Int("replayed", n), slog.Bool("dry_run", *dryRun))

	default:
		log.Error("unsupported_replay_mode", slog.String("mode", *mode))
		os.Exit(2)
	}
}

func replayOutbox(ctx context.Context, brokers []string, sourceDSN, resetCatalogDSN, aggregateID string, limit int, dryRun bool) (int, error) {
	pool, err := database.NewPool(ctx, database.PoolOptions{DSN: sourceDSN, MaxConns: 4, MinConns: 1})
	if err != nil {
		return 0, err
	}
	defer pool.Close()

	if !dryRun && resetCatalogDSN != "" {
		catPool, err := database.NewPool(ctx, database.PoolOptions{DSN: resetCatalogDSN, MaxConns: 4, MinConns: 1})
		if err != nil {
			return 0, err
		}
		defer catPool.Close()
		if _, err := catPool.Exec(ctx, `DELETE FROM processed_events WHERE consumer_name = 'projection-worker'`); err != nil {
			return 0, fmt.Errorf("reset projection processed_events: %w", err)
		}
		if _, err := catPool.Exec(ctx, `UPDATE store_products SET stock_version = 0`); err != nil {
			return 0, fmt.Errorf("reset projection stock_version: %w", err)
		}
	}

	query := `
		SELECT id, aggregate_type, aggregate_id, aggregate_version, event_type, payload
		FROM outbox_events
		WHERE ($1 = '' OR aggregate_id = $1)
		ORDER BY aggregate_id ASC, aggregate_version ASC, created_at ASC
		LIMIT $2`
	rows, err := pool.Query(ctx, query, aggregateID, limit)
	if err != nil {
		return 0, fmt.Errorf("query outbox_events: %w", err)
	}
	defer rows.Close()

	var msgs []broker.Message
	for rows.Next() {
		var id, aggType, aggID, evType string
		var aggVer int64
		var payload json.RawMessage
		if err := rows.Scan(&id, &aggType, &aggID, &aggVer, &evType, &payload); err != nil {
			return 0, err
		}
		topic, ok := outbox.TopicForEvent(aggType, evType)
		if !ok {
			continue
		}
		msgs = append(msgs, broker.Message{
			Topic: topic,
			Key:   aggID,
			Value: payload,
			Headers: map[string]string{
				"replayed_from_outbox": "true",
				"event_id":             id,
			},
		})
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}

	if dryRun || len(msgs) == 0 {
		return len(msgs), nil
	}

	prod, err := broker.NewProducer(brokers)
	if err != nil {
		return 0, err
	}
	defer prod.Close()
	if err := prod.PublishBatch(ctx, msgs); err != nil {
		return 0, err
	}
	return len(msgs), nil
}
