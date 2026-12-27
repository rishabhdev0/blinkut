package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/blinkut/blinkut/internal/reconciliation"
	"github.com/blinkut/blinkut/pkg/config"
	"github.com/blinkut/blinkut/pkg/database"
	"github.com/blinkut/blinkut/pkg/logger"
)

func main() {
	log := logger.New("reconcile-cli", config.String("LOG_LEVEL", "info"))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	invDSN, err := config.Required("INVENTORY_DB_DSN")
	if err != nil {
		log.Error("missing_inventory_dsn", slog.String("error", err.Error()))
		os.Exit(1)
	}
	ordDSN, err := config.Required("ORDER_DB_DSN")
	if err != nil {
		log.Error("missing_order_dsn", slog.String("error", err.Error()))
		os.Exit(1)
	}
	catDSN := config.String("CATALOG_DB_DSN", "")

	invPool, err := database.NewPool(ctx, database.PoolOptions{DSN: invDSN, MaxConns: 4, MinConns: 1})
	if err != nil {
		log.Error("connect_inventory_failed", slog.String("error", err.Error()))
		os.Exit(1)
	}
	defer invPool.Close()

	ordPool, err := database.NewPool(ctx, database.PoolOptions{DSN: ordDSN, MaxConns: 4, MinConns: 1})
	if err != nil {
		log.Error("connect_order_failed", slog.String("error", err.Error()))
		os.Exit(1)
	}
	defer ordPool.Close()

	var catPool = invPool
	if catDSN != "" {
		catPool, err = database.NewPool(ctx, database.PoolOptions{DSN: catDSN, MaxConns: 4, MinConns: 1})
		if err != nil {
			log.Error("connect_catalog_failed", slog.String("error", err.Error()))
			os.Exit(1)
		}
		defer catPool.Close()
	} else {
		catPool = nil
	}

	auditor := reconciliation.NewAuditor(invPool, ordPool, catPool)
	rep, err := auditor.Audit(ctx)
	if err != nil {
		log.Error("reconciliation_failed", slog.String("error", err.Error()))
		os.Exit(1)
	}

	raw, _ := json.MarshalIndent(rep, "", "  ")
	fmt.Println(string(raw))
	if !rep.Healthy() {
		os.Exit(1)
	}
}
