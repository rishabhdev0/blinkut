package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/blinkut/blinkut/internal/catalog/cachestore"
	"github.com/blinkut/blinkut/internal/catalog/projection"
	catalogpg "github.com/blinkut/blinkut/internal/catalog/repository/postgres"
	"github.com/blinkut/blinkut/migrations"
	"github.com/blinkut/blinkut/pkg/broker"
	"github.com/blinkut/blinkut/pkg/cache"
	"github.com/blinkut/blinkut/pkg/config"
	"github.com/blinkut/blinkut/pkg/database"
	"github.com/blinkut/blinkut/pkg/logger"
	"github.com/blinkut/blinkut/pkg/retry"
	"github.com/blinkut/blinkut/pkg/telemetry"
)

func main() {
	log := logger.New("projection-worker", config.String("LOG_LEVEL", "info"))
	if err := run(log); err != nil {
		log.Error("projection_worker_failed", slog.String("error", err.Error()))
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdownTrace, err := telemetry.InitTracing(ctx, "projection-worker", config.String("OTEL_EXPORTER_OTLP_ENDPOINT", ""), log)
	if err != nil {
		return err
	}
	defer func() {
		c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = shutdownTrace(c)
	}()
	telemetry.ServeMetrics(ctx, ":"+config.String("METRICS_PORT", "9090"), log)

	dsn, err := config.Required("CATALOG_DB_DSN")
	if err != nil {
		return err
	}
	disablePrep, err := config.Bool("DB_DISABLE_PREPARED_CACHE", false)
	if err != nil {
		return err
	}
	pool, err := database.NewPool(ctx, database.PoolOptions{
		DSN:                  dsn,
		MaxConns:             15,
		MinConns:             2,
		DisablePreparedCache: disablePrep,
	})
	if err != nil {
		return err
	}
	defer pool.Close()
	telemetry.RegisterPoolCollector("projection-worker", pool)

	migFS, err := migrations.SubFS("catalog")
	if err != nil {
		return err
	}
	if err := database.ApplyMigrations(ctx, pool, migFS); err != nil {
		return err
	}

	brokers := broker.ParseBrokers(config.String("REDPANDA_BROKERS", "localhost:19092"))
	if err := broker.EnsureTopics(ctx, brokers, broker.CoreTopics(), 4); err != nil {
		return err
	}

	dlqProducer, err := broker.NewProducer(brokers)
	if err != nil {
		return err
	}
	defer dlqProducer.Close()

	consumer, err := broker.NewConsumer(brokers, projection.ConsumerName, broker.TopicInventoryEvents, dlqProducer, log)
	if err != nil {
		return err
	}
	defer consumer.Close()

	maxAttempts, err := config.Int("CONSUMER_MAX_ATTEMPTS", 5)
	if err != nil {
		return err
	}
	handler := projection.NewHandler(catalogpg.NewStore(pool), log)
	if redisClient := cache.ConnectOptional(cache.Config{
		Addr:     config.String("REDIS_ADDR", ""),
		Password: config.String("REDIS_PASSWORD", ""),
	}, log); redisClient != nil {
		defer func() { _ = redisClient.Close() }()
		handler.WithCacheInvalidator(cachestore.NewRedisStockCache(redisClient, 30*time.Second, 5*time.Second, log))
	}
	schedule := []time.Duration{200 * time.Millisecond, 500 * time.Millisecond, time.Second, 2 * time.Second, 5 * time.Second}
	if config.String("APP_ENV", "local") == "production" {
		schedule = retry.DefaultSchedule()
	}

	return consumer.Run(ctx, maxAttempts, schedule, handler.HandleMessage)
}
