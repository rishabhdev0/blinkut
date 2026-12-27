package main

import (
	"context"
	"log/slog"
	"os"
	"time"

	"github.com/blinkut/blinkut/internal/seed"
	"github.com/blinkut/blinkut/migrations"
	"github.com/blinkut/blinkut/pkg/config"
	"github.com/blinkut/blinkut/pkg/database"
	"github.com/blinkut/blinkut/pkg/logger"
)

func main() {
	log := logger.New("seed", config.String("LOG_LEVEL", "info"))
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	catDSN, err := config.Required("CATALOG_DB_DSN")
	if err != nil {
		log.Error("missing_catalog_dsn", slog.String("error", err.Error()))
		os.Exit(1)
	}
	invDSN, err := config.Required("INVENTORY_DB_DSN")
	if err != nil {
		log.Error("missing_inventory_dsn", slog.String("error", err.Error()))
		os.Exit(1)
	}

	catPool, err := database.NewPool(ctx, database.PoolOptions{DSN: catDSN, MaxConns: 8, MinConns: 1})
	if err != nil {
		log.Error("connect_catalog_failed", slog.String("error", err.Error()))
		os.Exit(1)
	}
	defer catPool.Close()

	invPool, err := database.NewPool(ctx, database.PoolOptions{DSN: invDSN, MaxConns: 8, MinConns: 1})
	if err != nil {
		log.Error("connect_inventory_failed", slog.String("error", err.Error()))
		os.Exit(1)
	}
	defer invPool.Close()

	catMig, err := migrations.SubFS("catalog")
	if err != nil {
		log.Error("catalog_migrations_fs_failed", slog.String("error", err.Error()))
		os.Exit(1)
	}
	if err := database.ApplyMigrations(ctx, catPool, catMig); err != nil {
		log.Error("catalog_migrations_failed", slog.String("error", err.Error()))
		os.Exit(1)
	}

	invMig, err := migrations.SubFS("inventory")
	if err != nil {
		log.Error("inventory_migrations_fs_failed", slog.String("error", err.Error()))
		os.Exit(1)
	}
	if err := database.ApplyMigrations(ctx, invPool, invMig); err != nil {
		log.Error("inventory_migrations_failed", slog.String("error", err.Error()))
		os.Exit(1)
	}

	start := time.Now()
	if err := seed.Run(ctx, catPool, invPool); err != nil {
		log.Error("seed_failed", slog.String("error", err.Error()))
		os.Exit(1)
	}
	log.Info(
		"seed_completed",
		slog.Int("stores", seed.StoreCount),
		slog.Int("hot_products", seed.HotProductCount),
		slog.Int("hot_units_total", seed.StoreCount*seed.HotProductCount*seed.HotUnitsPerStore),
		slog.Int64("duration_ms", time.Since(start).Milliseconds()),
	)
}
