package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	catalogapp "github.com/blinkut/blinkut/internal/catalog/application"
	"github.com/blinkut/blinkut/internal/catalog/cachestore"
	catalogpg "github.com/blinkut/blinkut/internal/catalog/repository/postgres"
	cataloghttp "github.com/blinkut/blinkut/internal/catalog/transport/http"
	"github.com/blinkut/blinkut/migrations"
	"github.com/blinkut/blinkut/pkg/cache"
	"github.com/blinkut/blinkut/pkg/config"
	"github.com/blinkut/blinkut/pkg/database"
	"github.com/blinkut/blinkut/pkg/httpserver"
	"github.com/blinkut/blinkut/pkg/logger"
	"github.com/blinkut/blinkut/pkg/telemetry"
)

func main() {
	log := logger.New("catalog-service", config.String("LOG_LEVEL", "info"))
	if err := run(log); err != nil {
		log.Error("catalog_service_failed", slog.String("error", err.Error()))
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdownTrace, err := telemetry.InitTracing(ctx, "catalog-service", config.String("OTEL_EXPORTER_OTLP_ENDPOINT", ""), log)
	if err != nil {
		return err
	}
	defer func() {
		c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = shutdownTrace(c)
	}()

	dsn, err := config.Required("CATALOG_DB_DSN")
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
	telemetry.RegisterPoolCollector("catalog", pool)

	migFS, err := migrations.SubFS("catalog")
	if err != nil {
		return err
	}
	if err := database.ApplyMigrations(ctx, pool, migFS); err != nil {
		return err
	}

	svc := catalogapp.NewCatalogService(catalogpg.NewStore(pool))

	fallbackMax, err := config.Int("CATALOG_FALLBACK_MAX_CONCURRENT", 64)
	if err != nil {
		return err
	}
	cacheTTL, err := config.DurationSeconds("CATALOG_CACHE_TTL_SECONDS", 30)
	if err != nil {
		return err
	}
	rateCap, err := config.Int("RATE_CATALOG_CAPACITY", 600)
	if err != nil {
		return err
	}
	rateRefill, err := config.Float64("RATE_CATALOG_REFILL_PER_SEC", 100.0)
	if err != nil {
		return err
	}
	redisPoolSize, err := config.Int("REDIS_POOL_SIZE", 64)
	if err != nil {
		return err
	}

	var opts []cataloghttp.RouterOption
	if redisClient := cache.ConnectOptional(cache.Config{
		Addr:     config.String("REDIS_ADDR", ""),
		Password: config.String("REDIS_PASSWORD", ""),
		PoolSize: redisPoolSize,
	}, log); redisClient != nil {
		defer func() { _ = redisClient.Close() }()
		stockCache := cachestore.NewRedisStockCache(redisClient, cacheTTL, 5*time.Second, log)
		svc.WithCache(stockCache, cache.NewCoalescedLoader(fallbackMax))
		opts = append(opts, cataloghttp.WithRateLimit(
			cache.NewRateLimiter(redisClient),
			cache.RateRule{Capacity: rateCap, RefillPerSec: rateRefill, Cost: 1},
		))
	} else {
		svc.WithCache(nil, cache.NewCoalescedLoader(fallbackMax))
	}

	if rawDrop := config.String("DROP_START_AT", ""); rawDrop != "" {
		dropAt, parseErr := time.Parse(time.RFC3339, rawDrop)
		if parseErr != nil {
			return parseErr
		}
		opts = append(opts, cataloghttp.WithDropStartsAt(dropAt))
	}

	internalToken := config.String("INTERNAL_SERVICE_TOKEN", "blinkut_internal_dev_token")
	port := config.String("CATALOG_PORT", "8081")
	router := cataloghttp.NewRouter(svc, internalToken, func(c context.Context) error { return pool.Ping(c) }, log, opts...)
	return httpserver.Run(ctx, ":"+port, router, log)
}
