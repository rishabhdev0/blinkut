package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/blinkut/blinkut/migrations"
	"github.com/blinkut/blinkut/pkg/broker"
	"github.com/blinkut/blinkut/pkg/config"
	"github.com/blinkut/blinkut/pkg/database"
	"github.com/blinkut/blinkut/pkg/logger"
	"github.com/blinkut/blinkut/pkg/outbox"
	"github.com/blinkut/blinkut/pkg/telemetry"
	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	log := logger.New("outbox-publisher", config.String("LOG_LEVEL", "info"))
	if err := run(log); err != nil {
		log.Error("outbox_publisher_failed", slog.String("error", err.Error()))
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdownTrace, err := telemetry.InitTracing(ctx, "outbox-publisher", config.String("OTEL_EXPORTER_OTLP_ENDPOINT", ""), log)
	if err != nil {
		return err
	}
	defer func() {
		c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = shutdownTrace(c)
	}()
	telemetry.ServeMetrics(ctx, ":"+config.String("METRICS_PORT", "9090"), log)

	brokers := broker.ParseBrokers(config.String("REDPANDA_BROKERS", "localhost:19092"))
	if err := broker.EnsureTopics(ctx, brokers, broker.CoreTopics(), 4); err != nil {
		return err
	}

	producer, err := broker.NewProducer(brokers)
	if err != nil {
		return err
	}
	defer producer.Close()

	pollInterval, err := config.DurationMillis("OUTBOX_POLL_INTERVAL_MS", 150)
	if err != nil {
		return err
	}
	batchSize, err := config.Int("OUTBOX_BATCH_SIZE", 100)
	if err != nil {
		return err
	}
	workerIdx, err := config.Int("OUTBOX_WORKER_INDEX", 0)
	if err != nil {
		return err
	}
	workerCount, err := config.Int("OUTBOX_WORKER_COUNT", 1)
	if err != nil {
		return err
	}
	disablePrep, err := config.Bool("DB_DISABLE_PREPARED_CACHE", false)
	if err != nil {
		return err
	}

	type dbSource struct {
		name   string
		envKey string
		migDir string
	}
	sources := []dbSource{
		{name: "inventory", envKey: "INVENTORY_DB_DSN", migDir: "inventory"},
		{name: "order", envKey: "ORDER_DB_DSN", migDir: "order"},
		{name: "catalog", envKey: "CATALOG_DB_DSN", migDir: "catalog"},
	}

	var pools []*pgxpool.Pool
	defer func() {
		for _, p := range pools {
			p.Close()
		}
	}()

	var wg sync.WaitGroup
	for _, src := range sources {
		dsn, err := config.Required(src.envKey)
		if err != nil {
			return err
		}
		pool, err := database.NewPool(ctx, database.PoolOptions{
			DSN:                  dsn,
			MaxConns:             10,
			MinConns:             2,
			DisablePreparedCache: disablePrep,
		})
		if err != nil {
			return err
		}
		pools = append(pools, pool)
		telemetry.RegisterPoolCollector("outbox-"+src.name, pool)

		migFS, err := migrations.SubFS(src.migDir)
		if err != nil {
			return err
		}
		if err := database.ApplyMigrations(ctx, pool, migFS); err != nil {
			return err
		}

		disp := outbox.NewDispatcher(pool, producer, outbox.DispatcherConfig{
			SourceName:   src.name,
			PollInterval: pollInterval,
			BatchSize:    batchSize,
			WorkerIndex:  workerIdx,
			WorkerCount:  workerCount,
		}, log)

		wg.Add(1)
		go func(d *outbox.Dispatcher) {
			defer wg.Done()
			d.Run(ctx)
		}(disp)
	}

	wg.Wait()
	return nil
}
