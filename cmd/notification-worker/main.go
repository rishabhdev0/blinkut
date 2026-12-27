package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	notifapp "github.com/blinkut/blinkut/internal/notification/application"
	"github.com/blinkut/blinkut/internal/notification/domain"
	"github.com/blinkut/blinkut/internal/notification/providers"
	notifpg "github.com/blinkut/blinkut/internal/notification/repository/postgres"
	"github.com/blinkut/blinkut/migrations"
	"github.com/blinkut/blinkut/pkg/broker"
	"github.com/blinkut/blinkut/pkg/config"
	"github.com/blinkut/blinkut/pkg/database"
	"github.com/blinkut/blinkut/pkg/logger"
	"github.com/blinkut/blinkut/pkg/retry"
	"github.com/blinkut/blinkut/pkg/telemetry"
)

func main() {
	log := logger.New("notification-worker", config.String("LOG_LEVEL", "info"))
	if err := run(log); err != nil {
		log.Error("notification_worker_failed", slog.String("error", err.Error()))
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdownTrace, err := telemetry.InitTracing(ctx, "notification-worker", config.String("OTEL_EXPORTER_OTLP_ENDPOINT", ""), log)
	if err != nil {
		return err
	}
	defer func() {
		c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = shutdownTrace(c)
	}()
	telemetry.ServeMetrics(ctx, ":"+config.String("METRICS_PORT", "9090"), log)

	dsn, err := config.Required("NOTIFICATION_DB_DSN")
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
	telemetry.RegisterPoolCollector("notification-worker", pool)

	migFS, err := migrations.SubFS("notification")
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

	smtpHost := config.String("MAILPIT_SMTP_HOST", "localhost")
	smtpPort, err := config.Int("MAILPIT_SMTP_PORT", 1025)
	if err != nil {
		return err
	}
	fromAddr := config.String("NOTIFICATION_FROM_EMAIL", "orders@blinkut.local")
	pollEvery, err := config.DurationMillis("NOTIFICATION_POLL_MS", 250)
	if err != nil {
		return err
	}
	maxAttempts, err := config.Int("CONSUMER_MAX_ATTEMPTS", 5)
	if err != nil {
		return err
	}

	router := providers.NewRouter(
		providers.NewSMTPSender(smtpHost, smtpPort, fromAddr),
		providers.NewLocalChannelSender(domain.ChannelPush, log),
		providers.NewLocalChannelSender(domain.ChannelSMS, log),
	)

	schedule := retry.DefaultSchedule()
	if config.String("APP_ENV", "local") == "local" {
		schedule = []time.Duration{250 * time.Millisecond, 500 * time.Millisecond, time.Second, 2 * time.Second, 5 * time.Second}
	}

	worker := notifapp.NewWorker(notifpg.NewStore(pool), router, dlqProducer, int32(maxAttempts), schedule, pollEvery, log)

	consumer, err := broker.NewConsumer(brokers, notifapp.ConsumerName, broker.TopicOrderEvents, dlqProducer, log)
	if err != nil {
		return err
	}
	defer consumer.Close()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		worker.RunDeliveryLoop(ctx)
	}()

	runErr := consumer.Run(ctx, maxAttempts, schedule, worker.HandleOrderEvent)
	stop()
	wg.Wait()
	return runErr
}
