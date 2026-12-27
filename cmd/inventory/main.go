package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	invapp "github.com/blinkut/blinkut/internal/inventory/application"
	invpg "github.com/blinkut/blinkut/internal/inventory/repository/postgres"
	invhttp "github.com/blinkut/blinkut/internal/inventory/transport/http"
	"github.com/blinkut/blinkut/migrations"
	"github.com/blinkut/blinkut/pkg/auth"
	"github.com/blinkut/blinkut/pkg/cache"
	"github.com/blinkut/blinkut/pkg/config"
	"github.com/blinkut/blinkut/pkg/database"
	"github.com/blinkut/blinkut/pkg/httpserver"
	"github.com/blinkut/blinkut/pkg/logger"
	"github.com/blinkut/blinkut/pkg/telemetry"
	"github.com/google/uuid"
)

func main() {
	log := logger.New("inventory-service", config.String("LOG_LEVEL", "info"))
	if err := run(log); err != nil {
		log.Error("inventory_service_failed", slog.String("error", err.Error()))
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdownTrace, err := telemetry.InitTracing(ctx, "inventory-service", config.String("OTEL_EXPORTER_OTLP_ENDPOINT", ""), log)
	if err != nil {
		return err
	}
	defer func() {
		c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = shutdownTrace(c)
	}()

	dsn, err := config.Required("INVENTORY_DB_DSN")
	if err != nil {
		return err
	}
	jwtSecret, err := config.Required("JWT_SECRET")
	if err != nil {
		return err
	}
	jwtTTL, err := config.DurationSeconds("JWT_TTL_SECONDS", 86400)
	if err != nil {
		return err
	}
	reserveTTL, err := config.DurationSeconds("RESERVATION_TTL_SECONDS", 300)
	if err != nil {
		return err
	}
	committingTTL, err := config.DurationSeconds("COMMITTING_DEADLINE_SECONDS", 900)
	if err != nil {
		return err
	}
	maxConns, err := config.Int("DB_MAX_CONNS", 25)
	if err != nil {
		return err
	}
	minConns, err := config.Int("DB_MIN_CONNS", 4)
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
	telemetry.RegisterPoolCollector("inventory", pool)

	migFS, err := migrations.SubFS("inventory")
	if err != nil {
		return err
	}
	if err := database.ApplyMigrations(ctx, pool, migFS); err != nil {
		return err
	}

	tokens, err := auth.NewTokenManager(jwtSecret, jwtTTL)
	if err != nil {
		return err
	}

	svc := invapp.NewService(invpg.NewStore(pool), reserveTTL, committingTTL, func() string {
		return "res_" + uuid.NewString()
	})
	var dropStartsAt time.Time
	if rawDrop := config.String("DROP_START_AT", ""); rawDrop != "" {
		parsedDrop, parseErr := time.Parse(time.RFC3339, rawDrop)
		if parseErr != nil {
			return parseErr
		}
		dropStartsAt = parsedDrop
	}
	perUserCap, err := config.Int("PER_USER_RESERVE_CAP", 0)
	if err != nil {
		return err
	}
	if !dropStartsAt.IsZero() || perUserCap > 0 {
		svc.WithDropPolicy(dropStartsAt, int64(perUserCap))
	}

	rateCap, err := config.Int("RATE_RESERVE_CAPACITY", 15)
	if err != nil {
		return err
	}
	rateRefill, err := config.Float64("RATE_RESERVE_REFILL_PER_SEC", 1.0)
	if err != nil {
		return err
	}
	maxInflightSKU, err := config.Int("WAITING_ROOM_MAX_INFLIGHT", 128)
	if err != nil {
		return err
	}
	localCap, err := config.Int("INVENTORY_LOCAL_BULKHEAD", 150)
	if err != nil {
		return err
	}
	leaseTTL, err := config.DurationMillis("WAITING_ROOM_LEASE_MS", 5000)
	if err != nil {
		return err
	}
	queueTTL, err := config.DurationMillis("WAITING_ROOM_QUEUE_TTL_MS", 30000)
	if err != nil {
		return err
	}
	drainPerSec, err := config.Int("WAITING_ROOM_DRAIN_PER_SEC", 100)
	if err != nil {
		return err
	}
	redisPoolSize, err := config.Int("REDIS_POOL_SIZE", 64)
	if err != nil {
		return err
	}

	redisClient := cache.ConnectOptional(cache.Config{
		Addr:     config.String("REDIS_ADDR", ""),
		Password: config.String("REDIS_PASSWORD", ""),
		PoolSize: redisPoolSize,
	}, log)
	if redisClient != nil {
		defer func() { _ = redisClient.Close() }()
	}

	waitingRoom := cache.NewWaitingRoom(redisClient, cache.WaitingRoomConfig{
		MaxInflightPerSKU:  maxInflightSKU,
		LocalBulkheadCap:   localCap,
		LeaseTTL:           leaseTTL,
		QueueTTL:           queueTTL,
		EstimatedDrainRate: drainPerSec,
	})
	var limiter *cache.RateLimiter
	if redisClient != nil {
		limiter = cache.NewRateLimiter(redisClient)
	}

	internalToken := config.String("INTERNAL_SERVICE_TOKEN", "blinkut_internal_dev_token")
	port := config.String("INVENTORY_PORT", "8082")
	router := invhttp.NewRouter(
		svc,
		tokens,
		internalToken,
		func(c context.Context) error { return pool.Ping(c) },
		log,
		invhttp.WithProtection(
			limiter,
			cache.RateRule{Capacity: rateCap, RefillPerSec: rateRefill, Cost: 1},
			waitingRoom,
		),
	)
	return httpserver.Run(ctx, ":"+port, router, log)
}
