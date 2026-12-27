package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	orderapp "github.com/blinkut/blinkut/internal/order/application"
	orderclients "github.com/blinkut/blinkut/internal/order/clients"
	"github.com/blinkut/blinkut/internal/order/payment"
	orderpg "github.com/blinkut/blinkut/internal/order/repository/postgres"
	orderhttp "github.com/blinkut/blinkut/internal/order/transport/http"
	"github.com/blinkut/blinkut/migrations"
	"github.com/blinkut/blinkut/pkg/auth"
	"github.com/blinkut/blinkut/pkg/cache"
	"github.com/blinkut/blinkut/pkg/config"
	"github.com/blinkut/blinkut/pkg/database"
	"github.com/blinkut/blinkut/pkg/httpserver"
	"github.com/blinkut/blinkut/pkg/logger"
	"github.com/blinkut/blinkut/pkg/resilience"
	"github.com/blinkut/blinkut/pkg/telemetry"
)

func main() {
	log := logger.New("order-service", config.String("LOG_LEVEL", "info"))
	if err := run(log); err != nil {
		log.Error("order_service_failed", slog.String("error", err.Error()))
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdownTrace, err := telemetry.InitTracing(ctx, "order-service", config.String("OTEL_EXPORTER_OTLP_ENDPOINT", ""), log)
	if err != nil {
		return err
	}
	defer func() {
		c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = shutdownTrace(c)
	}()

	dsn, err := config.Required("ORDER_DB_DSN")
	if err != nil {
		return err
	}
	jwtSecret, err := config.Required("JWT_SECRET")
	if err != nil {
		return err
	}
	webhookSecret, err := config.Required("PAYMENT_WEBHOOK_SECRET")
	if err != nil {
		return err
	}
	jwtTTL, err := config.DurationSeconds("JWT_TTL_SECONDS", 86400)
	if err != nil {
		return err
	}
	webhookTol, err := config.DurationSeconds("WEBHOOK_TOLERANCE_SECONDS", 300)
	if err != nil {
		return err
	}
	autoCallback, err := config.Bool("MOCK_PAYMENT_AUTO_CALLBACK", false)
	if err != nil {
		return err
	}
	mockDelay, err := config.DurationMillis("MOCK_PAYMENT_DELAY_MS", 250)
	if err != nil {
		return err
	}
	failRate, err := config.Float64("MOCK_PAYMENT_FAILURE_RATE", 0.0)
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
	enableEval, err := config.Bool("ENABLE_EVAL_ENDPOINTS", false)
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
	telemetry.RegisterPoolCollector("order", pool)

	migFS, err := migrations.SubFS("order")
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

	port := config.String("ORDER_PORT", "8083")
	selfURL := strings.TrimRight(config.String("ORDER_SELF_URL", "http://localhost:"+port), "/")
	internalToken := config.String("INTERNAL_SERVICE_TOKEN", "blinkut_internal_dev_token")
	invURL := config.String("INVENTORY_SERVICE_URL", "http://localhost:8082")
	catURL := config.String("CATALOG_SERVICE_URL", "http://localhost:8081")

	mockProvider := payment.NewMockProvider(payment.MockConfig{
		WebhookURL:    selfURL + "/api/payments/webhook",
		WebhookSecret: webhookSecret,
		AutoCallback:  autoCallback,
		Delay:         mockDelay,
		FailureRate:   failRate,
	}, log)
	defer mockProvider.Wait()

	svc := orderapp.NewCheckoutService(
		orderpg.NewStore(pool),
		orderclients.NewInventoryClient(invURL, internalToken),
		orderclients.NewCatalogClient(catURL, internalToken),
		mockProvider,
		log,
	)

	rateCap, err := config.Int("RATE_CHECKOUT_CAPACITY", 15)
	if err != nil {
		return err
	}
	rateRefill, err := config.Float64("RATE_CHECKOUT_REFILL_PER_SEC", 0.5)
	if err != nil {
		return err
	}
	checkoutMaxConcurrent, err := config.Int("CHECKOUT_MAX_CONCURRENT", 150)
	if err != nil {
		return err
	}
	redisPoolSize, err := config.Int("REDIS_POOL_SIZE", 64)
	if err != nil {
		return err
	}

	var limiter *cache.RateLimiter
	if redisClient := cache.ConnectOptional(cache.Config{
		Addr:     config.String("REDIS_ADDR", ""),
		Password: config.String("REDIS_PASSWORD", ""),
		PoolSize: redisPoolSize,
	}, log); redisClient != nil {
		defer func() { _ = redisClient.Close() }()
		limiter = cache.NewRateLimiter(redisClient)
	}

	router := orderhttp.NewRouter(
		svc,
		tokens,
		webhookSecret,
		webhookTol,
		func(c context.Context) error { return pool.Ping(c) },
		log,
		orderhttp.WithInternalEval(internalToken, enableEval),
		orderhttp.WithProtection(
			limiter,
			cache.RateRule{Capacity: rateCap, RefillPerSec: rateRefill, Cost: 1},
			resilience.NewBulkhead(checkoutMaxConcurrent),
		),
	)
	return httpserver.Run(ctx, ":"+port, router, log)
}
