package integration_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	catalogapp "github.com/blinkut/blinkut/internal/catalog/application"
	"github.com/blinkut/blinkut/internal/catalog/projection"
	catalogpg "github.com/blinkut/blinkut/internal/catalog/repository/postgres"
	invapp "github.com/blinkut/blinkut/internal/inventory/application"
	invpg "github.com/blinkut/blinkut/internal/inventory/repository/postgres"
	notifapp "github.com/blinkut/blinkut/internal/notification/application"
	"github.com/blinkut/blinkut/internal/notification/domain"
	"github.com/blinkut/blinkut/internal/notification/providers"
	notifpg "github.com/blinkut/blinkut/internal/notification/repository/postgres"
	"github.com/blinkut/blinkut/internal/order/payment"
	"github.com/blinkut/blinkut/internal/reconciliation"
	"github.com/blinkut/blinkut/migrations"
	"github.com/blinkut/blinkut/pkg/broker"
	"github.com/blinkut/blinkut/pkg/database"
	"github.com/blinkut/blinkut/pkg/outbox"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/modules/redpanda"
	"github.com/testcontainers/testcontainers-go/wait"
)

type phase2Infra struct {
	catPool  *pgxpool.Pool
	invPool  *pgxpool.Pool
	ordPool  *pgxpool.Pool
	notPool  *pgxpool.Pool
	brokers  []string
	producer *broker.Producer
}

func openPhase2Infra(t *testing.T) phase2Infra {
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
		t.Skipf("skipping phase 2 integration test (docker unavailable): %v", err)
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
	brokers := []string{seedBroker}
	if err := broker.EnsureTopics(ctx, brokers, broker.CoreTopics(), 4); err != nil {
		t.Fatalf("ensure redpanda topics: %v", err)
	}

	baseDSN, err := pgContainer.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatalf("pg connection string: %v", err)
	}
	adminPool, err := database.NewPool(ctx, database.PoolOptions{DSN: baseDSN, MaxConns: 4, MinConns: 1})
	if err != nil {
		t.Fatalf("admin pool: %v", err)
	}
	defer adminPool.Close()

	suffix := uuid.NewString()[:8]
	openDB := func(dbPrefix, migDir string) *pgxpool.Pool {
		dbName := dbPrefix + "_" + suffix
		if _, err := adminPool.Exec(ctx, "CREATE DATABASE "+dbName); err != nil {
			t.Fatalf("create db %s: %v", dbName, err)
		}
		u, err := url.Parse(baseDSN)
		if err != nil {
			t.Fatalf("parse base dsn: %v", err)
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

	return phase2Infra{
		catPool:  openDB("cat", "catalog"),
		invPool:  openDB("inv", "inventory"),
		ordPool:  openDB("ord", "order"),
		notPool:  openDB("not", "notification"),
		brokers:  brokers,
		producer: prod,
	}
}

func TestOutboxToRedpandaProjectionSyncAndDedup(t *testing.T) {
	inf := openPhase2Infra(t)
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	catStore := catalogpg.NewStore(inf.catPool)
	invStore := invpg.NewStore(inf.invPool)
	invSvc := invapp.NewService(invStore, 5*time.Minute, 15*time.Minute, func() string { return "res_" + uuid.NewString() })

	// Seed inventory + catalog baseline
	if _, err := invSvc.ResetEvalStock(ctx, "store_12", "product_45", 20, "cid_seed"); err != nil {
		t.Fatalf("reset eval stock: %v", err)
	}
	disp := outbox.NewDispatcher(inf.invPool, inf.producer, outbox.DispatcherConfig{SourceName: "inventory", BatchSize: 50}, log)
	if _, err := disp.FlushOnce(ctx); err != nil {
		t.Fatalf("flush initial outbox: %v", err)
	}

	// Start projection consumer
	cons, err := broker.NewConsumer(inf.brokers, "proj-test-"+uuid.NewString()[:6], broker.TopicInventoryEvents, inf.producer, log)
	if err != nil {
		t.Fatalf("new consumer: %v", err)
	}
	projHandler := projection.NewHandler(catStore, log)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = cons.Run(ctx, 3, []time.Duration{20 * time.Millisecond}, projHandler.HandleMessage)
	}()
	t.Cleanup(func() {
		cancel()
		cons.Close()
		wg.Wait()
	})

	// Reserve 5 units in Inventory -> outbox -> Redpanda -> Catalog read model
	if _, _, err := invSvc.ReserveStock(ctx, "user_1", "store_12", "product_45", 5, "cid_res"); err != nil {
		t.Fatalf("reserve stock: %v", err)
	}
	if _, err := disp.FlushOnce(ctx); err != nil {
		t.Fatalf("flush reserve outbox: %v", err)
	}

	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		view, err := catStore.GetStoreProduct(ctx, "store_12", "product_45")
		if err == nil && view.AvailableStock == 15 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	view, err := catStore.GetStoreProduct(ctx, "store_12", "product_45")
	if err != nil || view.AvailableStock != 15 || view.StockVersion != 2 {
		t.Fatalf("expected catalog projected to 15 (v2), got %+v err=%v", view, err)
	}

	// Stale version event with a fresh event_id must NOT overwrite newer catalog version 2
	_, staleRaw, _ := outbox.NewEnvelope("inventory", "store_12:product_45", 1, "InventoryRestocked", "cid_stale", "", map[string]any{
		"store_id":        "store_12",
		"product_id":      "product_45",
		"available_stock": 999,
		"stock_version":   1,
	})
	if err := inf.producer.PublishBatch(ctx, []broker.Message{{
		Topic: broker.TopicInventoryEvents,
		Key:   "store_12:product_45",
		Value: staleRaw,
	}}); err != nil {
		t.Fatalf("publish stale event: %v", err)
	}
	time.Sleep(400 * time.Millisecond)
	afterStale, _ := catStore.GetStoreProduct(ctx, "store_12", "product_45")
	if afterStale.AvailableStock != 15 || afterStale.StockVersion != 2 {
		t.Fatalf("stale event corrupted projection: %+v", afterStale)
	}
}

func TestConsumerDLQAndReplay(t *testing.T) {
	inf := openPhase2Infra(t)
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	catStore := catalogpg.NewStore(inf.catPool)
	cons, err := broker.NewConsumer(inf.brokers, "proj-dlq-"+uuid.NewString()[:6], broker.TopicInventoryEvents, inf.producer, log)
	if err != nil {
		t.Fatalf("new consumer: %v", err)
	}
	projHandler := projection.NewHandler(catStore, log)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = cons.Run(ctx, 2, []time.Duration{10 * time.Millisecond}, projHandler.HandleMessage)
	}()
	t.Cleanup(func() {
		cancel()
		cons.Close()
		wg.Wait()
	})

	// Poison message followed by valid message on same partition key
	_, validRaw, _ := outbox.NewEnvelope("inventory", "store_dlq:prod_dlq", 5, "InventoryRestocked", "cid_valid", "", map[string]any{
		"store_id":        "store_dlq",
		"product_id":      "prod_dlq",
		"available_stock": 30,
		"stock_version":   5,
	})
	if err := inf.producer.PublishBatch(ctx, []broker.Message{
		{Topic: broker.TopicInventoryEvents, Key: "store_dlq:prod_dlq", Value: []byte(`{corrupt_json`)},
		{Topic: broker.TopicInventoryEvents, Key: "store_dlq:prod_dlq", Value: validRaw},
	}); err != nil {
		t.Fatalf("publish poison+valid batch: %v", err)
	}

	deadline := time.Now().Add(15 * time.Second)
	var gotStock int64
	for time.Now().Before(deadline) {
		v, err := catStore.GetStoreProduct(ctx, "store_dlq", "prod_dlq")
		if err == nil && v.AvailableStock == 30 {
			gotStock = v.AvailableStock
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if gotStock != 30 {
		t.Fatalf("expected valid message after poison to project 30, got %d", gotStock)
	}

	// Verify poison record arrived in DLQ and ReplayDLQ processes it
	replayed, err := broker.ReplayDLQ(ctx, inf.brokers, broker.DLQTopic(broker.TopicInventoryEvents), "dlq-replay-test-"+uuid.NewString()[:6], "", 10, false)
	if err != nil {
		t.Fatalf("ReplayDLQ: %v", err)
	}
	if replayed != 1 {
		t.Fatalf("expected 1 DLQ message replayed, got %d", replayed)
	}
}

func TestNotificationDedupAndReconciliation(t *testing.T) {
	inf := openPhase2Infra(t)
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	ctx := context.Background()

	notifStore := notifpg.NewStore(inf.notPool)
	router := providers.NewRouter(
		providers.NewLocalChannelSender(domain.ChannelEmail, log),
		providers.NewLocalChannelSender(domain.ChannelPush, log),
		providers.NewLocalChannelSender(domain.ChannelSMS, log),
	)
	worker := notifapp.NewWorker(notifStore, router, inf.producer, 5, []time.Duration{10 * time.Millisecond}, 50*time.Millisecond, log)

	_, rawOrderEv, _ := outbox.NewEnvelope("order", "ord_notif_1", 1, "OrderConfirmed", "cid_1", "", map[string]any{
		"order_id":           "ord_notif_1",
		"user_id":            "user_notif_1",
		"store_id":           "store_001",
		"total_amount_paise": 25000,
	})

	// Deliver duplicate event twice to prove idempotency + dedup_key uniqueness
	for range 2 {
		if err := worker.HandleOrderEvent(ctx, broker.Message{Topic: broker.TopicOrderEvents, Key: "ord_notif_1", Value: rawOrderEv}); err != nil {
			t.Fatalf("HandleOrderEvent: %v", err)
		}
	}
	delivered := worker.DeliverOnce(ctx)
	if delivered != 2 {
		t.Fatalf("expected 2 delivered notifications (email + push), got %d", delivered)
	}
	jobs, err := notifStore.ListJobsByOrder(ctx, "ord_notif_1")
	if err != nil || len(jobs) != 2 {
		t.Fatalf("expected 2 deduplicated jobs, got %d err=%v", len(jobs), err)
	}
	for _, j := range jobs {
		if j.Status != domain.JobDelivered {
			t.Fatalf("expected job %s DELIVERED, got %s", j.ID, j.Status)
		}
	}

	// Cross-service reconciliation check on consistent seeded+confirmed state
	if _, err := inf.invPool.Exec(ctx, `
		INSERT INTO inventory (store_id, product_id, total_stock, available_stock, reserved_stock, sold_stock, version)
		VALUES ('store_rec', 'prod_rec', 10, 8, 0, 2, 2)
	`); err != nil {
		t.Fatalf("insert test inventory: %v", err)
	}
	if _, err := inf.ordPool.Exec(ctx, `
		INSERT INTO orders (id, user_id, store_id, reservation_id, status, total_amount_paise)
		VALUES ('ord_rec_1', 'u1', 'store_rec', 'res_rec_1', 'CONFIRMED', 20000);
		INSERT INTO order_items (order_id, product_id, quantity, unit_price_paise)
		VALUES ('ord_rec_1', 'prod_rec', 2, 10000);
	`); err != nil {
		t.Fatalf("insert test order: %v", err)
	}

	catSvc := catalogapp.NewCatalogService(catalogpg.NewStore(inf.catPool))
	if err := catSvc.SeedEvalPair(ctx, "store_rec", "prod_rec", 8, 2); err != nil {
		t.Fatalf("seed catalog rec: %v", err)
	}

	rep, err := reconciliation.NewAuditor(inf.invPool, inf.ordPool, inf.catPool).Audit(ctx)
	if err != nil {
		t.Fatalf("Audit: %v", err)
	}
	if !rep.Healthy() || rep.CatalogLaggingRows != 0 {
		t.Fatalf("expected healthy reconciliation with 0 lag, got %+v", rep)
	}
}

func TestLivePhase2DockerStack(t *testing.T) {
	baseURL := os.Getenv("BLINKUT_GATEWAY_URL")
	mailpitURL := os.Getenv("BLINKUT_MAILPIT_URL")
	if baseURL == "" || mailpitURL == "" {
		t.Skip("set BLINKUT_GATEWAY_URL and BLINKUT_MAILPIT_URL to verify full Phase 2 Docker Compose pipeline")
	}

	c := &http.Client{Timeout: 5 * time.Second}
	setup := mustJSON(t, c, http.MethodPost, baseURL+"/api/eval/setup", "", "", map[string]any{
		"store_id":   "store_p2_live",
		"product_id": "prod_p2_live",
		"stock":      12,
		"users":      1,
	})
	if setup.StatusCode != http.StatusOK {
		t.Fatalf("setup status=%d body=%s", setup.StatusCode, setup.Body)
	}
	var setupData struct {
		Users []struct {
			Token string `json:"token"`
		} `json:"users"`
	}
	_ = json.Unmarshal(setup.Body, &setupData)
	token := setupData.Users[0].Token

	res := mustJSON(t, c, http.MethodPost, baseURL+"/api/cart/reserve", token, "", map[string]any{
		"store_id":   "store_p2_live",
		"product_id": "prod_p2_live",
		"qty":        4,
	})
	if res.StatusCode != http.StatusCreated {
		t.Fatalf("reserve status=%d body=%s", res.StatusCode, res.Body)
	}
	var resData struct {
		ReservationID string `json:"reservation_id"`
	}
	_ = json.Unmarshal(res.Body, &resData)

	// Verify Redpanda -> projection-worker updated Catalog read model asynchronously from 12 -> 8
	deadline := time.Now().Add(12 * time.Second)
	projectedOK := false
	for time.Now().Before(deadline) {
		catResp := mustJSON(t, c, http.MethodGet, baseURL+"/api/stores/store_p2_live/products", "", "", nil)
		if catResp.StatusCode == http.StatusOK {
			var list struct {
				Products []struct {
					ProductID      string `json:"product_id"`
					AvailableStock int64  `json:"available_stock"`
				} `json:"products"`
			}
			_ = json.Unmarshal(catResp.Body, &list)
			for _, p := range list.Products {
				if p.ProductID == "prod_p2_live" && p.AvailableStock == 8 {
					projectedOK = true
					break
				}
			}
		}
		if projectedOK {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if !projectedOK {
		t.Fatal("catalog read model did not project available_stock=8 via Redpanda within 12s")
	}

	chk := mustJSON(t, c, http.MethodPost, baseURL+"/api/checkout", token, "p2-idem-"+uuid.NewString(), map[string]any{
		"reservation_id": resData.ReservationID,
	})
	if chk.StatusCode != http.StatusCreated {
		t.Fatalf("checkout status=%d body=%s", chk.StatusCode, chk.Body)
	}
	var ord struct {
		ID string `json:"id"`
	}
	_ = json.Unmarshal(chk.Body, &ord)

	whBody, _ := json.Marshal(map[string]any{
		"event_id":   "pevt_p2_" + uuid.NewString(),
		"event_type": "payment.succeeded",
		"order_id":   ord.ID,
		"status":     "SUCCEEDED",
	})
	req, _ := http.NewRequest(http.MethodPost, baseURL+"/api/payments/webhook", strings.NewReader(string(whBody)))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Signature", payment.SignHeader("whsec_aiopen_r2_test", time.Now().UTC().Unix(), whBody))
	resp, err := c.Do(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("webhook failed: err=%v resp=%v", err, resp)
	}
	_ = resp.Body.Close()

	// Verify Mailpit received Order Confirmed email via notification-worker
	emailOK := false
	mailDeadline := time.Now().Add(12 * time.Second)
	for time.Now().Before(mailDeadline) {
		mResp, err := c.Get(strings.TrimRight(mailpitURL, "/") + "/api/v1/messages")
		if err == nil && mResp.StatusCode == http.StatusOK {
			raw, _ := io.ReadAll(mResp.Body)
			_ = mResp.Body.Close()
			if strings.Contains(string(raw), fmt.Sprintf("Blinkut Order %s Confirmed", ord.ID)) {
				emailOK = true
				break
			}
		}
		time.Sleep(250 * time.Millisecond)
	}
	if !emailOK {
		t.Fatalf("expected Mailpit to receive confirmation email for order %s within 12s", ord.ID)
	}
}
