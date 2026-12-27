package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/blinkut/blinkut/internal/ops/analyzer"
	opsapp "github.com/blinkut/blinkut/internal/ops/application"
	"github.com/blinkut/blinkut/internal/ops/mcp"
	opspg "github.com/blinkut/blinkut/internal/ops/repository/postgres"
	opstel "github.com/blinkut/blinkut/internal/ops/telemetry"
	"github.com/blinkut/blinkut/internal/reconciliation"
	"github.com/blinkut/blinkut/pkg/broker"
	"github.com/blinkut/blinkut/pkg/config"
	"github.com/blinkut/blinkut/pkg/database"
	"github.com/blinkut/blinkut/pkg/logger"
	"github.com/jackc/pgx/v5/pgxpool"
)

type redpandaDLQ struct {
	brokers []string
	group   string
}

func (d *redpandaDLQ) InspectAll(ctx context.Context, limitPerTopic int) ([]broker.DLQTopicSummary, error) {
	return broker.InspectAllDLQs(ctx, d.brokers, d.group, limitPerTopic)
}

func (d *redpandaDLQ) Replay(context.Context, string, string, int, bool) (int, error) {
	return 0, errors.New("ops-mcp is strictly read-only")
}

func main() {
	log := logger.New("ops-mcp", config.String("LOG_LEVEL", "warn"))
	if err := run(log); err != nil {
		log.Error("ops_mcp_failed", slog.String("error", err.Error()))
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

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

	disablePrep, err := config.Bool("DB_DISABLE_PREPARED_CACHE", false)
	if err != nil {
		return err
	}
	openPool := func(dsn string) (*pgxpool.Pool, error) {
		return database.NewPool(ctx, database.PoolOptions{
			DSN:                  dsn,
			MaxConns:             4,
			MinConns:             1,
			DisablePreparedCache: disablePrep,
		})
	}

	invPool, err := openPool(invDSN)
	if err != nil {
		return err
	}
	defer invPool.Close()

	ordPool, err := openPool(ordDSN)
	if err != nil {
		return err
	}
	defer ordPool.Close()

	catPool, err := openPool(catDSN)
	if err != nil {
		return err
	}
	defer catPool.Close()

	var notPool *pgxpool.Pool
	if notDSN != "" {
		notPool, err = openPool(notDSN)
		if err != nil {
			return err
		}
		defer notPool.Close()
	}

	brokers := broker.ParseBrokers(config.String("REDPANDA_BROKERS", ""))
	var dlq opsapp.DLQInspector
	if len(brokers) > 0 {
		dlq = &redpandaDLQ{brokers: brokers, group: config.String("DLQ_REPLAY_GROUP", "dlq-replay-cli")}
	}

	opsSvc := opsapp.NewService(
		reconciliation.NewAuditor(invPool, ordPool, catPool),
		opspg.NewTelemetryStore(invPool, ordPool, catPool, notPool),
		dlq,
	)
	telClients := opstel.NewClients(
		config.String("PROMETHEUS_URL", "http://localhost:59090"),
		config.String("LOKI_URL", "http://localhost:53100"),
		config.String("TEMPO_URL", "http://localhost:53200"),
	)
	eng := analyzer.NewEngine(telClients, opsSvc)
	srv := mcp.NewServer(opsSvc, telClients, eng)

	if httpAddr := config.String("MCP_HTTP_ADDR", ""); httpAddr != "" {
		httpSrv := &http.Server{
			Addr:              httpAddr,
			Handler:           srv.ServeHTTP(),
			ReadHeaderTimeout: 3 * time.Second,
		}
		go func() {
			<-ctx.Done()
			c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_ = httpSrv.Shutdown(c)
		}()
		log.Info("ops_mcp_http_listening", slog.String("addr", httpAddr))
		err := httpSrv.ListenAndServe()
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}

	return srv.ServeStdio(ctx, os.Stdin, os.Stdout)
}
