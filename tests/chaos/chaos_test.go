package chaos_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	catalogapp "github.com/blinkut/blinkut/internal/catalog/application"
	"github.com/blinkut/blinkut/internal/catalog/cachestore"
	"github.com/blinkut/blinkut/internal/catalog/projection"
	catalogpg "github.com/blinkut/blinkut/internal/catalog/repository/postgres"
	cataloghttp "github.com/blinkut/blinkut/internal/catalog/transport/http"
	invapp "github.com/blinkut/blinkut/internal/inventory/application"
	invpg "github.com/blinkut/blinkut/internal/inventory/repository/postgres"
	"github.com/blinkut/blinkut/internal/reconciliation"
	"github.com/blinkut/blinkut/migrations"
	"github.com/blinkut/blinkut/pkg/broker"
	"github.com/blinkut/blinkut/pkg/cache"
	"github.com/blinkut/blinkut/pkg/database"
	"github.com/blinkut/blinkut/pkg/outbox"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/modules/redpanda"
	"github.com/testcontainers/testcontainers-go/wait"
)

type togglePublisher struct {
	down atomic.Bool
	real outbox.Publisher
}

func (p *togglePublisher) PublishBatch(ctx context.Context, msgs []broker.Message) error {
	if p.down.Load() {
		return errors.New("simulated broker outage: dial tcp redpanda: connection refused")
	}
	return p.real.PublishBatch(ctx, msgs)
}

func openChaosInfra(t *testing.T) (catPool, invPool, ordPool *pgxpool.Pool, brokers []string, producer *broker.Producer) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	pgContainer, err := postgres.Run(
		ctx,
		"postgres:17-alpine",
		postgres.WithDatabase("postgres"),
		postgres.WithUsername("blinkut"),
		postgres.WithPassword("blinkut_test"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).
				WithStartupTimeout(60*time.Second),
		),
	)
	if err != nil {
		t.Skipf("skipping chaos test (docker unavailable): %v", err)
	}
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(pgContainer) })

	rpContainer, err := redpanda.Run(ctx, "docker.redpanda.com/redpandadata/redpanda:v24.3.6")
	if err != nil {
		t.Fatalf("start redpanda container: %v", err)
	}
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(rpContainer) })

	seedBroker, err := rpContainer.KafkaSeedBroker(ctx)
	if err != nil {
		t.Fatalf("redpanda seed broker: %v", err)
	}
	brokers = []string{seedBroker}
	if err := broker.EnsureTopics(ctx, brokers, broker.CoreTopics(), 4); err != nil {
		t.Fatalf("ensure redpanda topics: %v", err)
	}

	baseDSN, err := pgContainer.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatalf("pg dsn: %v", err)
	}
	adminPool, err := database.NewPool(ctx, database.PoolOptions{DSN: baseDSN, MaxConns: 4, MinConns: 1})
	if err != nil {
		t.Fatalf("admin pool: %v", err)
	}
	defer adminPool.Close()

	suffix := uuid.NewString()[:8]
	openDB := func(dbPrefix, migDir string) *pgxpool.Pool {
		dbName := dbPrefix + "_chaos_" + suffix
		if _, err := adminPool.Exec(ctx, "CREATE DATABASE "+dbName); err != nil {
			t.Fatalf("create db %s: %v", dbName, err)
		}
		u, err := url.Parse(baseDSN)
		if err != nil {
			t.Fatalf("parse dsn: %v", err)
		}
		u.Path = "/" + dbName
		p, err := database.NewPool(ctx, database.PoolOptions{DSN: u.String(), MaxConns: 12, MinConns: 2})
		if err != nil {
			t.Fatalf("pool %s: %v", dbName, err)
		}
		t.Cleanup(p.Close)
		migFS, err := migrations.SubFS(migDir)
		if err != nil {
			t.Fatalf("subfs %s: %v", migDir, err)
		}
		if err := database.ApplyMigrations(ctx, p, migFS); err != nil {
			t.Fatalf("migrate %s: %v", migDir, err)
		}
		return p
	}

	prod, err := broker.NewProducer(brokers)
	if err != nil {
		t.Fatalf("new producer: %v", err)
	}
	t.Cleanup(prod.Close)

	return openDB("cat", "catalog"), openDB("inv", "inventory"), openDB("ord", "order"), brokers, prod
}

// TestChaos_StopRedisCatalogDegradesGracefully proves Catalog read endpoints stay 200 OK via DB fallback when Redis goes down.
func TestChaos_StopRedisCatalogDegradesGracefully(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	pgContainer, err := postgres.Run(
		ctx,
		"postgres:17-alpine",
		postgres.WithDatabase("catalog_chaos"),
		postgres.WithUsername("blinkut"),
		postgres.WithPassword("blinkut_test"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).
				WithStartupTimeout(60*time.Second),
		),
	)
	if err != nil {
		t.Skipf("skipping chaos test (docker unavailable): %v", err)
	}
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(pgContainer) })

	dsn, err := pgContainer.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatalf("pg dsn: %v", err)
	}
	catPool, err := database.NewPool(ctx, database.PoolOptions{DSN: dsn, MaxConns: 10, MinConns: 2})
	if err != nil {
		t.Fatalf("cat pool: %v", err)
	}
	defer catPool.Close()
	migFS, _ := migrations.SubFS("catalog")
	if err := database.ApplyMigrations(ctx, catPool, migFS); err != nil {
		t.Fatalf("migrate catalog: %v", err)
	}

	rc, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        "redis:7-alpine",
			ExposedPorts: []string{"6379/tcp"},
			Cmd:          []string{"redis-server", "--save", "", "--appendonly", "no"},
			WaitingFor:   wait.ForListeningPort("6379/tcp").WithStartupTimeout(45 * time.Second),
		},
		Started: true,
	})
	if err != nil {
		t.Skipf("skipping redis chaos test: %v", err)
	}
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(rc) })

	host, _ := rc.Host(ctx)
	port, _ := rc.MappedPort(ctx, "6379/tcp")
	redisClient, err := cache.NewClient(cache.Config{
		Addr:             host + ":" + port.Port(),
		FailureThreshold: 2,
		OpenTimeout:      3 * time.Second,
	})
	if err != nil {
		t.Fatalf("redis client: %v", err)
	}
	defer redisClient.Close()

	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	catRepo := catalogpg.NewStore(catPool)
	stockCache := cachestore.NewRedisStockCache(redisClient, 30*time.Second, time.Second, log)
	catSvc := catalogapp.NewCatalogService(catRepo).WithCache(stockCache, cache.NewCoalescedLoader(16))
	if err := catSvc.SeedEvalPair(ctx, "store_chaos_redis", "prod_redis_1", 42, 1); err != nil {
		t.Fatalf("seed catalog: %v", err)
	}
	catSrv := httptest.NewServer(cataloghttp.NewRouter(catSvc, "internal_chaos", func(c context.Context) error { return catPool.Ping(c) }, log))
	defer catSrv.Close()

	// Warm Redis cache first.
	warmResp, err := http.Get(catSrv.URL + "/api/stores/store_chaos_redis/products")
	if err != nil {
		t.Fatalf("warm catalog get: %v", err)
	}
	_ = warmResp.Body.Close()
	if warmResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on warm catalog, got %d", warmResp.StatusCode)
	}

	// CHAOS: Stop the Redis container completely.
	stopTimeout := 2 * time.Second
	if err := rc.Stop(ctx, &stopTimeout); err != nil {
		t.Fatalf("stop redis container: %v", err)
	}

	// Issue 20 concurrent requests while Redis is stopped; catalog must stay 200 via coalesced DB fallback.
	var wg sync.WaitGroup
	errs := make(chan error, 20)
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, reqErr := http.Get(catSrv.URL + "/api/stores/store_chaos_redis/products")
			if reqErr != nil {
				errs <- reqErr
				return
			}
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				errs <- fmt.Errorf("status=%d body=%s", resp.StatusCode, string(body))
				return
			}
			var out struct {
				Products []struct {
					ProductID      string `json:"product_id"`
					AvailableStock int64  `json:"available_stock"`
				} `json:"products"`
			}
			if decErr := json.Unmarshal(body, &out); decErr != nil || len(out.Products) != 1 || out.Products[0].AvailableStock != 42 {
				errs <- fmt.Errorf("unexpected catalog body under redis outage: %s", string(body))
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("catalog failed during redis stop: %v", err)
	}
}

// TestChaos_KillConsumerMidFlowAndRecover (G1) stops a projection consumer abruptly mid-traffic and proves a restarted consumer converges cleanly with zero duplicates or drift.
func TestChaos_KillConsumerMidFlowAndRecover(t *testing.T) {
	catPool, invPool, ordPool, brokers, producer := openChaosInfra(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	catStore := catalogpg.NewStore(catPool)
	catSvc := catalogapp.NewCatalogService(catStore)
	invStore := invpg.NewStore(invPool)

	const (
		storeID   = "store_chaos_g1"
		productID = "prod_chaos_g1"
		groupID   = "projection-worker-chaos-g1"
	)

	if err := catSvc.SeedEvalPair(ctx, storeID, productID, 10, 0); err != nil {
		t.Fatalf("seed catalog: %v", err)
	}
	if _, err := invStore.ResetEvalStock(ctx, storeID, productID, 10, "chaos-seed"); err != nil {
		t.Fatalf("seed inventory: %v", err)
	}

	// Start outbox dispatcher.
	dispatcher := outbox.NewDispatcher(invPool, producer, outbox.DispatcherConfig{
		SourceName:   "inventory-chaos",
		PollInterval: 50 * time.Millisecond,
		BatchSize:    50,
	}, log)
	dispCtx, cancelDisp := context.WithCancel(ctx)
	defer cancelDisp()
	go dispatcher.Run(dispCtx)

	// Start Consumer A.
	handler := projection.NewHandler(catStore, log)
	consA, err := broker.NewConsumer(brokers, groupID, broker.TopicInventoryEvents, producer, log)
	if err != nil {
		t.Fatalf("consumer A: %v", err)
	}
	ctxA, cancelA := context.WithCancel(ctx)
	doneA := make(chan struct{})
	go func() {
		defer close(doneA)
		_ = consA.Run(ctxA, 3, []time.Duration{20 * time.Millisecond}, handler.HandleMessage)
	}()

	invSvc := invapp.NewService(invStore, 5*time.Minute, 15*time.Minute, func() string { return "res_" + uuid.NewString() })

	// Phase 1: 3 reservations while Consumer A is alive -> stock drops 10 -> 7.
	var firstResID string
	for i := range 3 {
		res, _, err := invSvc.ReserveStock(ctx, fmt.Sprintf("u_%d", i), storeID, productID, 1, fmt.Sprintf("corr-a-%d", i))
		if err != nil {
			t.Fatalf("reserve before kill: %v", err)
		}
		if i == 0 {
			firstResID = res.ID
		}
	}

	waitCatalogStock := func(want int64) {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		for time.Now().Before(deadline) {
			item, err := catStore.GetStoreProduct(ctx, storeID, productID)
			if err == nil && item.AvailableStock == want {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
		item, err := catStore.GetStoreProduct(ctx, storeID, productID)
		t.Fatalf("catalog did not converge to %d (err=%v got=%+v)", want, err, item)
	}
	waitCatalogStock(7)

	// CHAOS (G1): Kill Consumer A abruptly mid-flow while mutations keep executing.
	cancelA()
	<-doneA
	consA.Close()

	// Execute more mutations while NO consumer is active: 4 reservations (-4 -> 3), 1 release (+1 -> 4), +5 restock (-> 9).
	for i := range 4 {
		if _, _, err := invSvc.ReserveStock(ctx, fmt.Sprintf("u_down_%d", i), storeID, productID, 1, fmt.Sprintf("corr-b-%d", i)); err != nil {
			t.Fatalf("reserve while consumer dead: %v", err)
		}
	}
	if _, _, err := invStore.ReleaseReservation(ctx, firstResID, "u_0", "corr-release"); err != nil {
		t.Fatalf("release while consumer dead: %v", err)
	}
	if _, err := invStore.Restock(ctx, storeID, productID, 5, "corr-restock"); err != nil {
		t.Fatalf("restock while consumer dead: %v", err)
	}

	// Verify read model currently still lags behind (7 != 9) because consumer is dead.
	lagView, err := catStore.GetStoreProduct(ctx, storeID, productID)
	if err != nil || lagView.AvailableStock == 9 {
		t.Fatalf("expected catalog to lag at 7 while consumer down, got %+v err=%v", lagView, err)
	}

	// RECOVERY: Boot Consumer B in the same consumer group; it must replay committed Redpanda events from the last offset.
	consB, err := broker.NewConsumer(brokers, groupID, broker.TopicInventoryEvents, producer, log)
	if err != nil {
		t.Fatalf("consumer B: %v", err)
	}
	defer consB.Close()
	ctxB, cancelB := context.WithCancel(ctx)
	defer cancelB()
	go func() {
		_ = consB.Run(ctxB, 3, []time.Duration{20 * time.Millisecond}, handler.HandleMessage)
	}()

	waitCatalogStock(9)

	// Verify audit parity and zero duplicate processed_events side effects.
	rep, err := reconciliation.NewAuditor(invPool, ordPool, catPool).Audit(ctx)
	if err != nil {
		t.Fatalf("audit after recovery: %v", err)
	}
	if rep.InvariantViolations != 0 || rep.ReservationDrifts != 0 || rep.SoldOrderDrifts != 0 || rep.CatalogLaggingRows != 0 {
		t.Fatalf("expected zero reconciliation drift after recovery, got %+v", rep)
	}
}

// TestChaos_BrokerOutageOutboxAccumulatesAndDrains proves broker outages preserve writes in outbox_events and drain completely once recovered.
func TestChaos_BrokerOutageOutboxAccumulatesAndDrains(t *testing.T) {
	catPool, invPool, _, brokers, producer := openChaosInfra(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	catStore := catalogpg.NewStore(catPool)
	catSvc := catalogapp.NewCatalogService(catStore)
	invStore := invpg.NewStore(invPool)

	const (
		storeID   = "store_chaos_broker"
		productID = "prod_chaos_broker"
	)
	if err := catSvc.SeedEvalPair(ctx, storeID, productID, 20, 0); err != nil {
		t.Fatalf("seed catalog: %v", err)
	}
	if _, err := invStore.ResetEvalStock(ctx, storeID, productID, 20, "broker-seed"); err != nil {
		t.Fatalf("seed inv: %v", err)
	}

	tp := &togglePublisher{real: producer}
	tp.down.Store(true)

	dispatcher := outbox.NewDispatcher(invPool, tp, outbox.DispatcherConfig{
		SourceName:   "inventory-outage",
		PollInterval: 40 * time.Millisecond,
		BatchSize:    50,
	}, log)
	dispCtx, cancelDisp := context.WithCancel(ctx)
	defer cancelDisp()
	go dispatcher.Run(dispCtx)

	invSvc := invapp.NewService(invStore, 5*time.Minute, 15*time.Minute, func() string { return "res_" + uuid.NewString() })

	// Perform 5 reservations while broker is down -> inventory mutations succeed atomically and accumulate in outbox_events.
	for i := range 5 {
		if _, _, err := invSvc.ReserveStock(ctx, fmt.Sprintf("u_%d", i), storeID, productID, 2, fmt.Sprintf("corr-outage-%d", i)); err != nil {
			t.Fatalf("reserve during broker outage: %v", err)
		}
	}

	time.Sleep(200 * time.Millisecond)
	var pending int64
	if err := invPool.QueryRow(ctx, `SELECT COUNT(*) FROM outbox_events WHERE published_at IS NULL`).Scan(&pending); err != nil {
		t.Fatalf("count pending outbox: %v", err)
	}
	if pending < 5 {
		t.Fatalf("expected >= 5 accumulated unpublished outbox events during outage, got %d", pending)
	}

	// Start projection worker and restore broker connectivity.
	cons, err := broker.NewConsumer(brokers, "projection-worker-outage", broker.TopicInventoryEvents, producer, log)
	if err != nil {
		t.Fatalf("consumer: %v", err)
	}
	defer cons.Close()
	cCtx, cancelC := context.WithCancel(ctx)
	defer cancelC()
	go func() {
		_ = cons.Run(cCtx, 3, []time.Duration{20 * time.Millisecond}, projection.NewHandler(catStore, log).HandleMessage)
	}()

	tp.down.Store(false)

	// Wait until outbox drains to 0 and catalog converges to 10 (20 - 5*2).
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		_ = invPool.QueryRow(ctx, `SELECT COUNT(*) FROM outbox_events WHERE published_at IS NULL`).Scan(&pending)
		view, err := catStore.GetStoreProduct(ctx, storeID, productID)
		if err == nil && pending == 0 && view.AvailableStock == 10 {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	view, _ := catStore.GetStoreProduct(ctx, storeID, productID)
	t.Fatalf("expected outbox drain=0 and catalog stock=10 after broker recovery, got pending=%d view=%+v", pending, view)
}
