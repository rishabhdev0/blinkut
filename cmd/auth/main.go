package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	authapp "github.com/blinkut/blinkut/internal/auth/application"
	authpg "github.com/blinkut/blinkut/internal/auth/repository/postgres"
	authhttp "github.com/blinkut/blinkut/internal/auth/transport/http"
	evalapp "github.com/blinkut/blinkut/internal/evaluation/application"
	evalclients "github.com/blinkut/blinkut/internal/evaluation/clients"
	"github.com/blinkut/blinkut/migrations"
	"github.com/blinkut/blinkut/pkg/auth"
	"github.com/blinkut/blinkut/pkg/cache"
	"github.com/blinkut/blinkut/pkg/config"
	"github.com/blinkut/blinkut/pkg/database"
	"github.com/blinkut/blinkut/pkg/httpserver"
	"github.com/blinkut/blinkut/pkg/logger"
	"github.com/blinkut/blinkut/pkg/telemetry"
)

func main() {
	log := logger.New("auth-service", config.String("LOG_LEVEL", "info"))
	if err := run(log); err != nil {
		log.Error("auth_service_failed", slog.String("error", err.Error()))
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdownTrace, err := telemetry.InitTracing(ctx, "auth-service", config.String("OTEL_EXPORTER_OTLP_ENDPOINT", ""), log)
	if err != nil {
		return err
	}
	defer func() {
		c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = shutdownTrace(c)
	}()

	dsn, err := config.Required("AUTH_DB_DSN")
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
	telemetry.RegisterPoolCollector("auth", pool)

	migFS, err := migrations.SubFS("auth")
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

	authSvc := authapp.NewAuthService(authpg.NewStore(pool), tokens)

	adminEmail := config.String("ADMIN_EMAIL", "")
	adminPassword := config.String("ADMIN_PASSWORD", "")
	if adminEmail != "" && adminPassword != "" {
		if err := authSvc.EnsureAdmin(ctx, adminEmail, config.String("ADMIN_NAME", "Blinkut Ops Admin"), adminPassword); err != nil {
			return err
		}
		log.Info("admin_operator_ready", slog.String("email", adminEmail))
	}

	var evalSvc *evalapp.SetupService
	if enableEval {
		invURL := config.String("INVENTORY_SERVICE_URL", "http://localhost:8082")
		catURL := config.String("CATALOG_SERVICE_URL", "http://localhost:8081")
		ordURL := config.String("ORDER_SERVICE_URL", "http://localhost:8083")
		internalToken := config.String("INTERNAL_SERVICE_TOKEN", "blinkut_internal_dev_token")
		evalSvc = evalapp.NewSetupService(
			evalclients.NewInventoryClient(invURL, internalToken),
			evalclients.NewCatalogClient(catURL, internalToken),
			authSvc,
		).WithOrderResetter(evalclients.NewOrderClient(ordURL, internalToken))
		log.Info("eval_setup_endpoint_enabled")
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

	port := config.String("AUTH_PORT", "8084")
	router := authhttp.NewRouter(
		authSvc,
		evalSvc,
		func(c context.Context) error { return pool.Ping(c) },
		log,
		authhttp.WithRateLimiter(limiter),
		authhttp.WithDemoCredentials(enableEval, adminEmail, adminPassword),
	)
	return httpserver.Run(ctx, ":"+port, router, log)
}
