package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	invapp "github.com/blinkut/blinkut/internal/inventory/application"
	"github.com/blinkut/blinkut/internal/inventory/expiration"
	invpg "github.com/blinkut/blinkut/internal/inventory/repository/postgres"
	"github.com/blinkut/blinkut/migrations"
	"github.com/blinkut/blinkut/pkg/config"
	"github.com/blinkut/blinkut/pkg/database"
	"github.com/blinkut/blinkut/pkg/logger"
	"github.com/blinkut/blinkut/pkg/telemetry"
	"github.com/google/uuid"
)

func main() {
	log := logger.New("expiry-worker", config.String("LOG_LEVEL", "info"))
	if err := run(log); err != nil {
		log.Error("expiry_worker_failed", slog.String("error", err.Error()))
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdownTrace, err := telemetry.InitTracing(ctx, "expiry-worker", config.String("OTEL_EXPORTER_OTLP_ENDPOINT", ""), log)
	if err != nil {
		return err
	}
	defer func() {
		c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = shutdownTrace(c)
	}()
	telemetry.ServeMetrics(ctx, ":"+config.String("METRICS_PORT", "9090"), log)

	dsn, err := config.Required("INVENTORY_DB_DSN")
	if err != nil {
		return err
	}
	interval, err := config.DurationMillis("EXPIRY_POLL_INTERVAL_MS", 1000)
	if err != nil {
		return err
	}
	batchSize, err := config.Int("EXPIRY_BATCH_SIZE", 100)
	if err != nil {
		return err
	}
	maxConns, err := config.Int("DB_MAX_CONNS", 15)
	if err != nil {
		return err
	}
	minConns, err := config.Int("DB_MIN_CONNS", 2)
	if err != nil {
		return err
	}
	disablePrep, err := config.Bool("DB_DISABLE_PREPARED_CACHE", false)
	if err != nil {
		return err
	}

	pool, err := database.NewPool(ctx, database.PoolOptions{
		DSN:                  dsn,
		MaxConns:             int32(maxConns),
		MinConns:             int32(minConns),
		DisablePreparedCache: disablePrep,
	})
	if err != nil {
		return err
	}
	defer pool.Close()
	telemetry.RegisterPoolCollector("expiry-worker", pool)

	migFS, err := migrations.SubFS("inventory")
	if err != nil {
		return err
	}
	if err := database.ApplyMigrations(ctx, pool, migFS); err != nil {
		return err
	}

	svc := invapp.NewService(invpg.NewStore(pool), 0, 0, func() string { return "res_" + uuid.NewString() })
	go func() {
		t := time.NewTicker(10 * time.Second)
		defer t.Stop()
		for {
			if violations, err := svc.ListInvariantViolations(ctx); err == nil {
				telemetry.SetInventoryOversellCount(float64(len(violations)))
			}
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
		}
	}()
	worker := expiration.NewWorker(svc, interval, int32(batchSize), log)
	worker.Run(ctx)
	return nil
}
