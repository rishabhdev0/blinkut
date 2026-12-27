package integration_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	catalogapp "github.com/blinkut/blinkut/internal/catalog/application"
	"github.com/blinkut/blinkut/internal/catalog/cachestore"
	"github.com/blinkut/blinkut/internal/catalog/domain"
	catalogpg "github.com/blinkut/blinkut/internal/catalog/repository/postgres"
	cataloghttp "github.com/blinkut/blinkut/internal/catalog/transport/http"
	invapp "github.com/blinkut/blinkut/internal/inventory/application"
	invpg "github.com/blinkut/blinkut/internal/inventory/repository/postgres"
	invhttp "github.com/blinkut/blinkut/internal/inventory/transport/http"
	orderapp "github.com/blinkut/blinkut/internal/order/application"
	orderclients "github.com/blinkut/blinkut/internal/order/clients"
	"github.com/blinkut/blinkut/internal/order/payment"
	orderpg "github.com/blinkut/blinkut/internal/order/repository/postgres"
	orderhttp "github.com/blinkut/blinkut/internal/order/transport/http"
	"github.com/blinkut/blinkut/migrations"
	"github.com/blinkut/blinkut/pkg/auth"
	"github.com/blinkut/blinkut/pkg/cache"
	"github.com/blinkut/blinkut/pkg/database"
	"github.com/blinkut/blinkut/pkg/resilience"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

func startRedisTestContainer(t *testing.T) (testcontainers.Container, *cache.Client) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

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
		t.Skipf("skipping redis integration test (docker unavailable): %v", err)
	}
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(rc) })

	host, err := rc.Host(ctx)
	if err != nil {
		t.Fatalf("redis host: %v", err)
	}
	port, err := rc.MappedPort(ctx, "6379/tcp")
	if err != nil {
		t.Fatalf("redis mapped port: %v", err)
	}
	cl, err := cache.NewClient(cache.Config{
		Addr:             host + ":" + port.Port(),
		FailureThreshold: 2,
		OpenTimeout:      5 * time.Second,
	})
	if err != nil {
		t.Fatalf("connect redis container: %v", err)
	}
	t.Cleanup(func() { _ = cl.Close() })
	return rc, cl
}

func startSinglePostgresForPhase3(t *testing.T, dbName, migDir string) *pgxpool.Pool {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	pgContainer, err := postgres.Run(
		ctx,
		"postgres:17-alpine",
		postgres.WithDatabase(dbName),
		postgres.WithUsername("blinkut"),
		postgres.WithPassword("blinkut_test"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).
				WithStartupTimeout(60*time.Second),
		),
	)
	if err != nil {
		t.Skipf("skipping postgres phase 3 test (docker unavailable): %v", err)
	}
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(pgContainer) })

	dsn, err := pgContainer.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatalf("pg dsn: %v", err)
	}
	pool, err := database.NewPool(ctx, database.PoolOptions{DSN: dsn, MaxConns: 15, MinConns: 2})
	if err != nil {
		t.Fatalf("pg pool: %v", err)
	}
	t.Cleanup(pool.Close)

	fsys, err := migrations.SubFS(migDir)
	if err != nil {
		t.Fatalf("migrations subfs %s: %v", migDir, err)
	}
	if err := database.ApplyMigrations(ctx, pool, fsys); err != nil {
		t.Fatalf("apply migrations %s: %v", migDir, err)
	}
	return pool
}

func TestRedisCacheAsideInvalidationAndFallback(t *testing.T) {
	catPool := startSinglePostgresForPhase3(t, "catalog_db", "catalog")
	redisCtr, redisClient := startRedisTestContainer(t)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	ctx := context.Background()

	store := catalogpg.NewStore(catPool)
	stockCache := cachestore.NewRedisStockCache(redisClient, 30*time.Second, 2*time.Second, log)
	svc := catalogapp.NewCatalogService(store).WithCache(stockCache, cache.NewCoalescedLoader(16))

	if err := svc.SeedEvalPair(ctx, "store_r1", "prod_r1", 20, 1); err != nil {
		t.Fatalf("SeedEvalPair: %v", err)
	}

	catSrv := httptest.NewServer(cataloghttp.NewRouter(svc, "internal-secret", func(c context.Context) error { return catPool.Ping(c) }, log))
	defer catSrv.Close()

	// Cold miss -> caches stock=20 in Redis.
	resp := mustJSON(t, catSrv.Client(), http.MethodGet, catSrv.URL+"/api/stores/store_r1/products", "", "", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("initial catalog status=%d body=%s", resp.StatusCode, resp.Body)
	}
	var payload struct {
		Products []domain.StoreProductView `json:"products"`
	}
	if err := json.Unmarshal(resp.Body, &payload); err != nil || len(payload.Products) != 1 || payload.Products[0].AvailableStock != 20 {
		t.Fatalf("unexpected catalog response: %s (%v)", resp.Body, err)
	}

	// Update DB without cache invalidation -> warm cache still returns 20.
	if err := store.ProjectStoreProductStock(ctx, "store_r1", "prod_r1", 9, domain.AvailabilityLowStock, 2); err != nil {
		t.Fatalf("direct db project: %v", err)
	}
	resp2 := mustJSON(t, catSrv.Client(), http.MethodGet, catSrv.URL+"/api/stores/store_r1/products", "", "", nil)
	_ = json.Unmarshal(resp2.Body, &payload)
	if payload.Products[0].AvailableStock != 20 {
		t.Fatalf("expected Redis cache hit of 20, got %d", payload.Products[0].AvailableStock)
	}

	// Service/projection invalidation bumps version -> immediate fresh read of 7.
	if err := svc.ApplyStockProjection(ctx, "store_r1", "prod_r1", 7, 3); err != nil {
		t.Fatalf("ApplyStockProjection: %v", err)
	}
	resp3 := mustJSON(t, catSrv.Client(), http.MethodGet, catSrv.URL+"/api/stores/store_r1/products", "", "", nil)
	_ = json.Unmarshal(resp3.Body, &payload)
	if payload.Products[0].AvailableStock != 7 {
		t.Fatalf("expected invalidated catalog stock 7, got %d", payload.Products[0].AvailableStock)
	}

	// Stop Redis completely -> catalog degrades gracefully to bounded DB fallback with 200 OK.
	if err := testcontainers.TerminateContainer(redisCtr); err != nil {
		t.Fatalf("terminate redis: %v", err)
	}
	for range 4 {
		r := mustJSON(t, catSrv.Client(), http.MethodGet, catSrv.URL+"/api/stores/store_r1/products", "", "", nil)
		if r.StatusCode != http.StatusOK {
			t.Fatalf("catalog failed during redis outage: status=%d body=%s", r.StatusCode, r.Body)
		}
	}
}

func TestRateLimiterWaitingRoomAndBreakerBehavior(t *testing.T) {
	invPool := startSinglePostgresForPhase3(t, "inventory_db", "inventory")
	_, redisClient := startRedisTestContainer(t)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	ctx := context.Background()

	// 1. Token bucket rate limiter via real Redis Lua script
	limiter := cache.NewRateLimiter(redisClient)
	rule := cache.RateRule{Capacity: 3, RefillPerSec: 0.1, Cost: 1}
	key := cache.RateKeyUser("user_rl_test", "reserve")
	for i := range 3 {
		dec, err := limiter.Allow(ctx, key, rule)
		if err != nil || !dec.Allowed {
			t.Fatalf("call %d expected allowed, got %+v err=%v", i+1, dec, err)
		}
	}
	dec4, err := limiter.Allow(ctx, key, rule)
	if err != nil || dec4.Allowed || dec4.RetryAfterSeconds < 1 {
		t.Fatalf("4th call expected rate-limited with RetryAfter >= 1, got %+v err=%v", dec4, err)
	}

	// 2. WaitingRoom concurrent lease ceiling + queue rank via real Redis Lua ZSETs
	wr := cache.NewWaitingRoom(redisClient, cache.WaitingRoomConfig{
		MaxInflightPerSKU:  2,
		LocalBulkheadCap:   8,
		LeaseTTL:           5 * time.Second,
		QueueTTL:           30 * time.Second,
		EstimatedDrainRate: 100,
	})
	t1, rel1, err := wr.Enter(ctx, "s_wr", "p_wr", "u1")
	if err != nil || !t1.Admitted {
		t.Fatalf("t1 failed: %+v err=%v", t1, err)
	}
	t2, rel2, err := wr.Enter(ctx, "s_wr", "p_wr", "u2")
	if err != nil || !t2.Admitted {
		t.Fatalf("t2 failed: %+v err=%v", t2, err)
	}
	t3, rel3, err := wr.Enter(ctx, "s_wr", "p_wr", "u3")
	rel3()
	if err != nil || t3.Admitted || t3.QueuePosition != 1 || t3.RetryAfterSeconds < 1 {
		t.Fatalf("t3 expected queued at pos 1 with RetryAfter >= 1, got %+v err=%v", t3, err)
	}
	status, err := wr.Status(ctx, "s_wr", "p_wr", "u3")
	if err != nil || status.QueuePosition != 1 || status.QueueDepth != 1 {
		t.Fatalf("waiting room status unexpected: %+v err=%v", status, err)
	}
	rel1()
	rel2()

	// After slot release, u3 enters cleanly.
	t3Retry, rel3Retry, err := wr.Enter(ctx, "s_wr", "p_wr", "u3")
	defer rel3Retry()
	if err != nil || !t3Retry.Admitted {
		t.Fatalf("t3Retry expected admitted after release, got %+v err=%v", t3Retry, err)
	}

	// 3. Inventory HTTP 429 Retry-After enforcement
	tokens, err := auth.NewTokenManager("phase3_jwt_secret_1234567890", time.Hour)
	if err != nil {
		t.Fatalf("NewTokenManager: %v", err)
	}
	userToken, _ := tokens.Issue("user_http_rl", "customer")
	invSvc := invapp.NewService(invpg.NewStore(invPool), 5*time.Minute, 10*time.Minute, func() string { return "res_" + uuid.NewString() })
	_, _ = invSvc.ResetEvalStock(ctx, "s_http", "p_http", 50, "cid_seed")

	invSrv := httptest.NewServer(invhttp.NewRouter(
		invSvc,
		tokens,
		"internal-secret",
		func(c context.Context) error { return invPool.Ping(c) },
		log,
		invhttp.WithProtection(limiter, cache.RateRule{Capacity: 2, RefillPerSec: 0.1, Cost: 1}, wr),
	))
	defer invSrv.Close()

	for i := range 2 {
		r := mustJSON(t, invSrv.Client(), http.MethodPost, invSrv.URL+"/api/cart/reserve", userToken, "", map[string]any{
			"store_id": "s_http", "product_id": "p_http", "qty": 1,
		})
		if r.StatusCode != http.StatusCreated {
			t.Fatalf("reserve %d status=%d body=%s", i+1, r.StatusCode, r.Body)
		}
	}
	r3 := mustJSON(t, invSrv.Client(), http.MethodPost, invSrv.URL+"/api/cart/reserve", userToken, "", map[string]any{
		"store_id": "s_http", "product_id": "p_http", "qty": 1,
	})
	if r3.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("3rd reserve expected 429, got %d body=%s", r3.StatusCode, r3.Body)
	}
	ra, convErr := strconv.Atoi(r3.Headers.Get("Retry-After"))
	if convErr != nil || ra < 1 {
		t.Fatalf("expected integer Retry-After >= 1, got %q (%v)", r3.Headers.Get("Retry-After"), convErr)
	}

	// 4. Order dependency CircuitBreaker trips on 5xx but never on 4xx domain conflict
	var upstreamStatus atomic.Int32
	upstreamStatus.Store(http.StatusConflict)
	mockInv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		code := int(upstreamStatus.Load())
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_, _ = w.Write([]byte(`{"code":"CONFLICT","message":"test"}`))
	}))
	defer mockInv.Close()

	client := orderclients.NewInventoryClient(mockInv.URL, "internal-secret")
	for range 6 {
		_ = client.ConfirmReservation(ctx, "res_1", "ord_1")
	}
	// If 409 had tripped breaker, switching to 200 would still fail with INVENTORY_UNAVAILABLE.
	upstreamStatus.Store(http.StatusOK)
	if err := client.ConfirmReservation(ctx, "res_1", "ord_1"); err != nil {
		t.Fatalf("409 responses unexpectedly tripped breaker: %v", err)
	}

	// Now simulate 500 outages -> opens circuit and blocks fast.
	upstreamStatus.Store(http.StatusInternalServerError)
	for range 5 {
		_ = client.ConfirmReservation(ctx, "res_1", "ord_1")
	}
	upstreamStatus.Store(http.StatusOK)
	errOpen := client.ConfirmReservation(ctx, "res_1", "ord_1")
	if errOpen == nil {
		t.Fatal("expected open circuit error immediately after 5 consecutive 500s")
	}
}

func TestOrderCheckoutBulkheadShedsExcessWith429(t *testing.T) {
	ordPool := startSinglePostgresForPhase3(t, "order_db", "order")
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	tokens, _ := auth.NewTokenManager("phase3_order_secret_123456", time.Hour)
	uToken, _ := tokens.Issue("u_bh", "customer")

	started := make(chan struct{})
	release := make(chan struct{})
	slowInv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-release
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write([]byte(`{"code":"EXPIRED","message":"expired"}`))
	}))
	defer slowInv.Close()

	ordSvc := orderapp.NewCheckoutService(
		orderpg.NewStore(ordPool),
		orderclients.NewInventoryClient(slowInv.URL, "sec"),
		orderclients.NewCatalogClient(slowInv.URL, "sec"),
		payment.NewMockProvider(payment.MockConfig{WebhookSecret: "whsec_test"}, log),
		log,
	)
	ordSrv := httptest.NewServer(orderhttp.NewRouter(
		ordSvc,
		tokens,
		"whsec_test",
		5*time.Minute,
		func(c context.Context) error { return ordPool.Ping(c) },
		log,
		orderhttp.WithProtection(nil, cache.RateRule{}, resilience.NewBulkhead(1)),
	))
	defer ordSrv.Close()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = mustJSON(t, ordSrv.Client(), http.MethodPost, ordSrv.URL+"/api/checkout", uToken, "idem-bh-1", map[string]string{
			"reservation_id": "res_slow",
		})
	}()
	<-started

	resp2 := mustJSON(t, ordSrv.Client(), http.MethodPost, ordSrv.URL+"/api/checkout", uToken, "idem-bh-2", map[string]string{
		"reservation_id": "res_fast_shed",
	})
	close(release)
	wg.Wait()

	if resp2.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("expected 429 from saturated checkout bulkhead, got %d body=%s", resp2.StatusCode, resp2.Body)
	}
	if resp2.Headers.Get("Retry-After") == "" {
		t.Fatal("expected Retry-After header on 429")
	}
}

func TestLivePhase3PgBouncerAndRedisStack(t *testing.T) {
	gatewayURL := strings.TrimRight(strings.TrimSpace(os.Getenv("BLINKUT_GATEWAY_URL")), "/")
	if gatewayURL == "" {
		t.Skip("set BLINKUT_GATEWAY_URL to test live Phase 3 compose stack")
	}
	httpClient := &http.Client{Timeout: 10 * time.Second}

	setupResp := mustJSON(t, httpClient, http.MethodPost, gatewayURL+"/api/eval/setup", "", "", map[string]any{
		"store_id":   "store_p3_live",
		"product_id": "prod_p3_live",
		"stock":      25,
		"users":      20,
	})
	if setupResp.StatusCode != http.StatusOK {
		t.Fatalf("eval setup failed status=%d body=%s", setupResp.StatusCode, setupResp.Body)
	}
	var setupData struct {
		Users []struct {
			ID    string `json:"id"`
			Token string `json:"token"`
		} `json:"users"`
	}
	if err := json.Unmarshal(setupResp.Body, &setupData); err != nil {
		t.Fatalf("decode setup: %v", err)
	}

	// Catalog warm read through Traefik + Redis cache
	catResp := mustJSON(t, httpClient, http.MethodGet, gatewayURL+"/api/stores/store_p3_live/products", "", "", nil)
	if catResp.StatusCode != http.StatusOK {
		t.Fatalf("catalog read status=%d body=%s", catResp.StatusCode, catResp.Body)
	}

	// Fire 40 concurrent reservations across 20 users for 25 stock -> 0 5xx errors and <= 25 created.
	var created, conflict, rateLimited, serverErr atomic.Int32
	var wg sync.WaitGroup
	var firstResID atomic.Value
	var firstToken atomic.Value

	for i := range 40 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			u := setupData.Users[idx%len(setupData.Users)]
			r := mustJSON(t, httpClient, http.MethodPost, gatewayURL+"/api/cart/reserve", u.Token, "", map[string]any{
				"store_id":   "store_p3_live",
				"product_id": "prod_p3_live",
				"qty":        1,
			})
			switch r.StatusCode {
			case http.StatusCreated:
				created.Add(1)
				var res struct {
					ReservationID string `json:"reservation_id"`
				}
				if json.Unmarshal(r.Body, &res) == nil && res.ReservationID != "" {
					if firstResID.Load() == nil {
						firstResID.Store(res.ReservationID)
						firstToken.Store(u.Token)
					}
				}
			case http.StatusConflict:
				conflict.Add(1)
			case http.StatusTooManyRequests:
				rateLimited.Add(1)
				if r.Headers.Get("Retry-After") == "" {
					serverErr.Add(1)
				}
			default:
				serverErr.Add(1)
			}
		}(i)
	}
	wg.Wait()

	if serverErr.Load() > 0 {
		t.Fatalf("unexpected errors or missing Retry-After: serverErr=%d created=%d conflict=%d 429=%d",
			serverErr.Load(), created.Load(), conflict.Load(), rateLimited.Load())
	}
	if created.Load() > 25 || created.Load() == 0 {
		t.Fatalf("created=%d expected in [1..25] (conflict=%d, 429=%d)", created.Load(), conflict.Load(), rateLimited.Load())
	}

	// Verify waiting-room status endpoint is routed through Traefik cleanly
	tok, _ := firstToken.Load().(string)
	wrResp := mustJSON(t, httpClient, http.MethodGet, gatewayURL+"/api/cart/waiting-room?store_id=store_p3_live&product_id=prod_p3_live", tok, "", nil)
	if wrResp.StatusCode != http.StatusOK {
		t.Fatalf("waiting room status=%d body=%s", wrResp.StatusCode, wrResp.Body)
	}

	// Verify checkout + webhook completes through PgBouncer transaction pooling
	resID, _ := firstResID.Load().(string)
	chk := mustJSON(t, httpClient, http.MethodPost, gatewayURL+"/api/checkout", tok, "idem-p3-"+uuid.NewString(), map[string]any{
		"reservation_id": resID,
	})
	if chk.StatusCode != http.StatusCreated && chk.StatusCode != http.StatusOK {
		t.Fatalf("checkout status=%d body=%s", chk.StatusCode, chk.Body)
	}
	var chkData struct {
		ID string `json:"id"`
	}
	_ = json.Unmarshal(chk.Body, &chkData)
	wh := signedWebhook(t, httpClient, gatewayURL, "whsec_aiopen_r2_test", map[string]any{
		"event_id":   "evt_p3_" + uuid.NewString(),
		"event_type": "payment.succeeded",
		"order_id":   chkData.ID,
		"payment_id": "pay_p3_" + uuid.NewString()[:8],
		"status":     "SUCCEEDED",
	})
	if wh.StatusCode != http.StatusOK {
		t.Fatalf("webhook status=%d body=%s", wh.StatusCode, wh.Body)
	}
}
