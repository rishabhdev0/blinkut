package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/blinkut/blinkut/internal/ops/analyzer"
	opsapp "github.com/blinkut/blinkut/internal/ops/application"
	opspg "github.com/blinkut/blinkut/internal/ops/repository/postgres"
	"github.com/blinkut/blinkut/internal/ops/simulator"
	opstel "github.com/blinkut/blinkut/internal/ops/telemetry"
	opshttp "github.com/blinkut/blinkut/internal/ops/transport/http"
	"github.com/blinkut/blinkut/internal/reconciliation"
	"github.com/blinkut/blinkut/pkg/auth"
	"github.com/blinkut/blinkut/pkg/broker"
	"github.com/blinkut/blinkut/pkg/cache"
	"github.com/blinkut/blinkut/pkg/config"
	"github.com/blinkut/blinkut/pkg/database"
	"github.com/blinkut/blinkut/pkg/httpserver"
	"github.com/blinkut/blinkut/pkg/logger"
	"github.com/blinkut/blinkut/pkg/telemetry"
	"github.com/jackc/pgx/v5/pgxpool"
)

type redpandaDLQ struct {
	brokers []string
	group   string
}

func (d *redpandaDLQ) InspectAll(ctx context.Context, limitPerTopic int) ([]broker.DLQTopicSummary, error) {
	return broker.InspectAllDLQs(ctx, d.brokers, d.group, limitPerTopic)
}

func (d *redpandaDLQ) Replay(ctx context.Context, topic, eventID string, limit int, dryRun bool) (int, error) {
	return broker.ReplayDLQ(ctx, d.brokers, topic, d.group, eventID, limit, dryRun)
}

type redpandaDLQPublisher struct {
	prod *broker.Producer
}

func (p *redpandaDLQPublisher) PublishDLQ(ctx context.Context, msg broker.Message) error {
	return p.prod.PublishBatch(ctx, []broker.Message{msg})
}

func main() {
	log := logger.New("ops-service", config.String("LOG_LEVEL", "info"))
	if err := run(log); err != nil {
		log.Error("ops_service_failed", slog.String("error", err.Error()))
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdownTrace, err := telemetry.InitTracing(ctx, "ops-service", config.String("OTEL_EXPORTER_OTLP_ENDPOINT", ""), log)
	if err != nil {
		return err
	}
	defer func() {
		c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = shutdownTrace(c)
	}()

	invDSN, err := config.Required("INVENTORY_DB_DSN")
	if err != nil {
		return err
	}
	ordDSN, err := config.Required("ORDER_DB_DSN")
	if err != nil {
		return err
	}
	catDSN, err := config.Required("CATALOG_DB_DSN")
	if err != nil {
		return err
	}
	notDSN := config.String("NOTIFICATION_DB_DSN", "")

	jwtSecret, err := config.Required("JWT_SECRET")
	if err != nil {
		return err
	}
	jwtTTL, err := config.DurationSeconds("JWT_TTL_SECONDS", 86400)
	if err != nil {
		return err
	}
	disablePrep, err := config.Bool("DB_DISABLE_PREPARED_CACHE", false)
	if err != nil {
		return err
	}

	openPool := func(name, dsn string) (*pgxpool.Pool, error) {
		p, err := database.NewPool(ctx, database.PoolOptions{
			DSN:                  dsn,
			MaxConns:             8,
			MinConns:             1,
			DisablePreparedCache: disablePrep,
		})
		if err != nil {
			return nil, err
		}
		telemetry.RegisterPoolCollector("ops-"+name, p)
		return p, nil
	}

	invPool, err := openPool("inventory", invDSN)
	if err != nil {
		return err
	}
	defer invPool.Close()

	ordPool, err := openPool("order", ordDSN)
	if err != nil {
		return err
	}
	defer ordPool.Close()

	catPool, err := openPool("catalog", catDSN)
	if err != nil {
		return err
	}
	defer catPool.Close()

	var notPool *pgxpool.Pool
	if notDSN != "" {
		notPool, err = openPool("notification", notDSN)
		if err != nil {
			return err
		}
		defer notPool.Close()
	}

	tokens, err := auth.NewTokenManager(jwtSecret, jwtTTL)
	if err != nil {
		return err
	}

	brokers := broker.ParseBrokers(config.String("REDPANDA_BROKERS", "localhost:19092"))
	var dlq opsapp.DLQInspector
	if len(brokers) > 0 {
		dlq = &redpandaDLQ{
			brokers: brokers,
			group:   config.String("DLQ_REPLAY_GROUP", "dlq-replay-cli"),
		}
	}

	auditor := reconciliation.NewAuditor(invPool, ordPool, catPool)
	store := opspg.NewTelemetryStore(invPool, ordPool, catPool, notPool)
	svc := opsapp.NewService(auditor, store, dlq)

	telClients := opstel.NewClients(
		config.String("PROMETHEUS_URL", "http://prometheus:9090"),
		config.String("LOKI_URL", "http://loki:3100"),
		config.String("TEMPO_URL", "http://tempo:3200"),
	)
	eng := analyzer.NewEngine(telClients, svc)

	var dlqPub simulator.DLQPublisher
	if len(brokers) > 0 {
		if prod, prodErr := broker.NewProducer(brokers); prodErr == nil {
			defer prod.Close()
			dlqPub = &redpandaDLQPublisher{prod: prod}
		} else {
			log.Warn("ops_simulator_broker_unavailable", slog.String("error", prodErr.Error()))
		}
	}
	sim := simulator.New(
		config.String("INVENTORY_SERVICE_URL", "http://inventory:8082"),
		config.String("CATALOG_SERVICE_URL", "http://catalog:8081"),
		config.String("INTERNAL_SERVICE_TOKEN", "blinkut_internal_dev_token"),
		tokens,
		store,
		dlqPub,
	)

	ready := func(c context.Context) error {
		if err := invPool.Ping(c); err != nil {
			return err
		}
		if err := ordPool.Ping(c); err != nil {
			return err
		}
		return catPool.Ping(c)
	}

	redisClient := cache.ConnectOptional(cache.Config{
		Addr:        config.String("REDIS_ADDR", ""),
		Password:    config.String("REDIS_PASSWORD", ""),
		PoolSize:    32,
		DialTimeout: time.Second,
	}, log)
	if redisClient != nil {
		defer func() { _ = redisClient.Close() }()
	}
	var limiter *cache.RateLimiter
	if redisClient != nil {
		limiter = cache.NewRateLimiter(redisClient)
	}

	port := config.String("OPS_PORT", "8085")
	router := opshttp.NewRouter(svc, tokens, ready, log, opshttp.WithAnalyzer(eng), opshttp.WithSimulator(sim), opshttp.WithRateLimiter(limiter))
	return httpserver.Run(ctx, ":"+port, router, log)
}
