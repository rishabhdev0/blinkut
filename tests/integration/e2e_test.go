package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"reflect"
	"testing"
	"time"

	authapp "github.com/blinkut/blinkut/internal/auth/application"
	authpg "github.com/blinkut/blinkut/internal/auth/repository/postgres"
	authhttp "github.com/blinkut/blinkut/internal/auth/transport/http"
	catalogapp "github.com/blinkut/blinkut/internal/catalog/application"
	catalogpg "github.com/blinkut/blinkut/internal/catalog/repository/postgres"
	cataloghttp "github.com/blinkut/blinkut/internal/catalog/transport/http"
	evalapp "github.com/blinkut/blinkut/internal/evaluation/application"
	evalclients "github.com/blinkut/blinkut/internal/evaluation/clients"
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
	"github.com/blinkut/blinkut/pkg/database"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

func openFourServicePools(t *testing.T) (authPool, catPool, invPool, ordPool *pgxpool.Pool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	baseDSN := os.Getenv("BLINKUT_TEST_POSTGRES_ADMIN_DSN")
	if baseDSN == "" {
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
			t.Skipf("skipping integration test (no BLINKUT_TEST_POSTGRES_ADMIN_DSN and docker unavailable): %v", err)
		}
		t.Cleanup(func() {
			_ = testcontainers.TerminateContainer(pgContainer)
		})
		baseDSN, err = pgContainer.ConnectionString(ctx, "sslmode=disable")
		if err != nil {
			t.Fatalf("connection string: %v", err)
		}
	}

	adminPool, err := database.NewPool(ctx, database.PoolOptions{DSN: baseDSN, MaxConns: 5, MinConns: 1})
	if err != nil {
		t.Fatalf("admin pool: %v", err)
	}
	defer adminPool.Close()

	suffix := uuid.NewString()[:8]
	dbs := []string{"auth_db_" + suffix, "catalog_db_" + suffix, "inventory_db_" + suffix, "order_db_" + suffix}
	for _, dbName := range dbs {
		if _, err := adminPool.Exec(ctx, "CREATE DATABASE "+dbName); err != nil {
			t.Fatalf("create db %s: %v", dbName, err)
		}
	}

	openServicePool := func(dbName, migDir string) *pgxpool.Pool {
		parsedURL, err := url.Parse(baseDSN)
		if err != nil {
			t.Fatalf("parse base dsn url: %v", err)
		}
		parsedURL.Path = "/" + dbName
		dsn := parsedURL.String()
		pool, err := database.NewPool(ctx, database.PoolOptions{DSN: dsn, MaxConns: 15, MinConns: 2})
		if err != nil {
			t.Fatalf("pool %s: %v", dbName, err)
		}
		t.Cleanup(pool.Close)

		migFS, err := migrations.SubFS(migDir)
		if err != nil {
			t.Fatalf("subfs %s: %v", migDir, err)
		}
		if err := database.ApplyMigrations(ctx, pool, migFS); err != nil {
			t.Fatalf("migrate %s: %v", migDir, err)
		}
		return pool
	}

	return openServicePool(dbs[0], "auth"),
		openServicePool(dbs[1], "catalog"),
		openServicePool(dbs[2], "inventory"),
		openServicePool(dbs[3], "order")
}

func TestEvalSetupReserveCheckoutWebhookOrderConfirmed(t *testing.T) {
	authPool, catPool, invPool, ordPool := openFourServicePools(t)

	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	tokens, err := auth.NewTokenManager("integration_jwt_secret_key_123456", time.Hour)
	if err != nil {
		t.Fatalf("token manager: %v", err)
	}
	const internalToken = "internal_test_token"
	const webhookSecret = "whsec_aiopen_r2_test"

	catSvc := catalogapp.NewCatalogService(catalogpg.NewStore(catPool))
	catSrv := httptest.NewServer(cataloghttp.NewRouter(catSvc, internalToken, func(c context.Context) error { return catPool.Ping(c) }, log))
	defer catSrv.Close()

	invStore := invpg.NewStore(invPool)
	invSvc := invapp.NewService(invStore, 5*time.Minute, 15*time.Minute, func() string { return "res_" + uuid.NewString() })
	invSrv := httptest.NewServer(invhttp.NewRouter(invSvc, tokens, internalToken, func(c context.Context) error { return invPool.Ping(c) }, log))
	defer invSrv.Close()

	mockProvider := payment.NewMockProvider(payment.MockConfig{
		WebhookSecret: webhookSecret,
		AutoCallback:  false,
	}, log)
	ordSvc := orderapp.NewCheckoutService(
		orderpg.NewStore(ordPool),
		orderclients.NewInventoryClient(invSrv.URL, internalToken),
		orderclients.NewCatalogClient(catSrv.URL, internalToken),
		mockProvider,
		log,
	)
	ordSrv := httptest.NewServer(orderhttp.NewRouter(ordSvc, tokens, webhookSecret, 5*time.Minute, func(c context.Context) error { return ordPool.Ping(c) }, log, orderhttp.WithInternalEval(internalToken, true)))
	defer ordSrv.Close()

	authSvc := authapp.NewAuthService(authpg.NewStore(authPool), tokens)
	evalSvc := evalapp.NewSetupService(
		evalclients.NewInventoryClient(invSrv.URL, internalToken),
		evalclients.NewCatalogClient(catSrv.URL, internalToken),
		authSvc,
	).WithOrderResetter(evalclients.NewOrderClient(ordSrv.URL, internalToken))
	authSrv := httptest.NewServer(authhttp.NewRouter(authSvc, evalSvc, func(c context.Context) error { return authPool.Ping(c) }, log))
	defer authSrv.Close()

	httpClient := &http.Client{Timeout: 5 * time.Second}

	// 1. POST /api/eval/setup
	setupResp := mustJSON(t, httpClient, http.MethodPost, authSrv.URL+"/api/eval/setup", "", "", map[string]any{
		"store_id":   "store_12",
		"product_id": "product_45",
		"stock":      10,
		"users":      2,
	})
	if setupResp.StatusCode != http.StatusOK {
		t.Fatalf("eval setup status=%d body=%s", setupResp.StatusCode, setupResp.Body)
	}
	var setupData struct {
		Users []struct {
			ID    string `json:"id"`
			Token string `json:"token"`
		} `json:"users"`
	}
	if err := json.Unmarshal(setupResp.Body, &setupData); err != nil || len(setupData.Users) != 2 {
		t.Fatalf("unexpected setup response: err=%v body=%s", err, setupResp.Body)
	}
	userToken := setupData.Users[0].Token

	// 2. GET /api/stores/:storeId/products
	catResp := mustJSON(t, httpClient, http.MethodGet, catSrv.URL+"/api/stores/store_12/products", "", "", nil)
	if catResp.StatusCode != http.StatusOK {
		t.Fatalf("catalog status=%d body=%s", catResp.StatusCode, catResp.Body)
	}
	if !bytes.Contains(catResp.Body, []byte(`"product_45"`)) {
		t.Fatalf("expected product_45 in catalog response: %s", catResp.Body)
	}

	// 3. POST /api/cart/reserve
	resResp := mustJSON(t, httpClient, http.MethodPost, invSrv.URL+"/api/cart/reserve", userToken, "", map[string]any{
		"store_id":   "store_12",
		"product_id": "product_45",
		"qty":        2,
	})
	if resResp.StatusCode != http.StatusCreated {
		t.Fatalf("reserve status=%d body=%s", resResp.StatusCode, resResp.Body)
	}
	var resData struct {
		ReservationID string `json:"reservation_id"`
	}
	_ = json.Unmarshal(resResp.Body, &resData)

	// 4. POST /api/checkout with Idempotency-Key + duplicate replay
	chkResp1 := mustJSON(t, httpClient, http.MethodPost, ordSrv.URL+"/api/checkout", userToken, "idem-e2e-1", map[string]any{
		"reservation_id": resData.ReservationID,
	})
	if chkResp1.StatusCode != http.StatusCreated {
		t.Fatalf("checkout status=%d body=%s", chkResp1.StatusCode, chkResp1.Body)
	}
	chkResp2 := mustJSON(t, httpClient, http.MethodPost, ordSrv.URL+"/api/checkout", userToken, "idem-e2e-1", map[string]any{
		"reservation_id": resData.ReservationID,
	})
	if chkResp2.StatusCode != http.StatusCreated || !jsonEqual(t, chkResp1.Body, chkResp2.Body) {
		t.Fatalf("idempotent checkout replay mismatch: %d %s vs %s", chkResp2.StatusCode, chkResp2.Body, chkResp1.Body)
	}
	chkMismatch := mustJSON(t, httpClient, http.MethodPost, ordSrv.URL+"/api/checkout", userToken, "idem-e2e-1", map[string]any{
		"reservation_id": "res_different_payload",
	})
	if chkMismatch.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409 on mismatched Idempotency-Key payload, got %d %s", chkMismatch.StatusCode, chkMismatch.Body)
	}
	var ordData struct {
		ID     string `json:"id"`
		Status string `json:"status"`
	}
	_ = json.Unmarshal(chkResp1.Body, &ordData)
	if ordData.Status != "PAYMENT_PENDING" {
		t.Fatalf("expected PAYMENT_PENDING, got %s", ordData.Status)
	}

	// 5. Reject unsigned / bad-signature webhook, then accept valid HMAC-SHA256 webhook
	webhookPayload, _ := json.Marshal(map[string]any{
		"event_id":   "pevt_e2e_1",
		"event_type": "payment.succeeded",
		"order_id":   ordData.ID,
		"status":     "SUCCEEDED",
	})
	badReq, _ := http.NewRequest(http.MethodPost, ordSrv.URL+"/api/payments/webhook", bytes.NewReader(webhookPayload))
	badReq.Header.Set("Content-Type", "application/json")
	badReq.Header.Set("X-Signature", "t=1700000000,v1=deadbeef")
	badResp, err := httpClient.Do(badReq)
	if err != nil || badResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 on invalid webhook signature, got err=%v status=%v", err, badResp)
	}
	_ = badResp.Body.Close()

	sig := payment.SignHeader(webhookSecret, time.Now().UTC().Unix(), webhookPayload)
	for range 2 { // send twice to prove webhook idempotency
		goodReq, _ := http.NewRequest(http.MethodPost, ordSrv.URL+"/api/payments/webhook", bytes.NewReader(webhookPayload))
		goodReq.Header.Set("Content-Type", "application/json")
		goodReq.Header.Set("X-Signature", sig)
		goodResp, err := httpClient.Do(goodReq)
		if err != nil || goodResp.StatusCode != http.StatusOK {
			t.Fatalf("expected 200 on signed webhook, got err=%v status=%v", err, goodResp)
		}
		_ = goodResp.Body.Close()
	}

	// 6. GET /api/orders/:id returns CONFIRMED and inventory reflects sold=2, available=8, reserved=0
	ordGet := mustJSON(t, httpClient, http.MethodGet, ordSrv.URL+"/api/orders/"+ordData.ID, userToken, "", nil)
	if ordGet.StatusCode != http.StatusOK {
		t.Fatalf("get order status=%d body=%s", ordGet.StatusCode, ordGet.Body)
	}
	var confirmedOrder struct {
		Status string `json:"status"`
	}
	_ = json.Unmarshal(ordGet.Body, &confirmedOrder)
	if confirmedOrder.Status != "CONFIRMED" {
		t.Fatalf("expected CONFIRMED order, got %s", confirmedOrder.Status)
	}

	inv, err := invStore.GetInventory(context.Background(), "store_12", "product_45")
	if err != nil {
		t.Fatalf("get inventory: %v", err)
	}
	if inv.AvailableStock != 8 || inv.ReservedStock != 0 || inv.SoldStock != 2 || !inv.HoldsInvariant() {
		t.Fatalf("unexpected final inventory: %+v", inv)
	}

	// 7. Payment failure path compensates and releases stock back to available=8
	res2Resp := mustJSON(t, httpClient, http.MethodPost, invSrv.URL+"/api/cart/reserve", setupData.Users[1].Token, "", map[string]any{
		"store_id":   "store_12",
		"product_id": "product_45",
		"qty":        3,
	})
	if res2Resp.StatusCode != http.StatusCreated {
		t.Fatalf("reserve 2 failed: %d %s", res2Resp.StatusCode, res2Resp.Body)
	}
	var res2Data struct {
		ReservationID string `json:"reservation_id"`
	}
	_ = json.Unmarshal(res2Resp.Body, &res2Data)

	chk2 := mustJSON(t, httpClient, http.MethodPost, ordSrv.URL+"/api/checkout", setupData.Users[1].Token, "idem-e2e-2", map[string]any{
		"reservation_id": res2Data.ReservationID,
	})
	var ord2Data struct {
		ID string `json:"id"`
	}
	_ = json.Unmarshal(chk2.Body, &ord2Data)

	failPayload, _ := json.Marshal(map[string]any{
		"event_id":   "pevt_e2e_fail_1",
		"event_type": "payment.failed",
		"order_id":   ord2Data.ID,
		"status":     "FAILED",
		"reason":     "insufficient_funds",
	})
	failReq, _ := http.NewRequest(http.MethodPost, ordSrv.URL+"/api/payments/webhook", bytes.NewReader(failPayload))
	failReq.Header.Set("Content-Type", "application/json")
	failReq.Header.Set("X-Signature", payment.SignHeader(webhookSecret, time.Now().UTC().Unix(), failPayload))
	failResp, err := httpClient.Do(failReq)
	if err != nil || failResp.StatusCode != http.StatusOK {
		t.Fatalf("failed webhook error: %v", err)
	}
	_ = failResp.Body.Close()

	ord2Get := mustJSON(t, httpClient, http.MethodGet, ordSrv.URL+"/api/orders/"+ord2Data.ID, setupData.Users[1].Token, "", nil)
	var ord2Final struct {
		Status string `json:"status"`
	}
	_ = json.Unmarshal(ord2Get.Body, &ord2Final)
	if ord2Final.Status != "CANCELLED" {
		t.Fatalf("expected CANCELLED order on payment failure, got %s", ord2Final.Status)
	}
	invAfterFail, err := invStore.GetInventory(context.Background(), "store_12", "product_45")
	if err != nil || invAfterFail.AvailableStock != 8 || invAfterFail.ReservedStock != 0 || invAfterFail.SoldStock != 2 {
		t.Fatalf("expected released stock back to available=8, got %+v err=%v", invAfterFail, err)
	}

	// 8. Reserve more than remaining stock -> 409 Conflict
	overResp := mustJSON(t, httpClient, http.MethodPost, invSrv.URL+"/api/cart/reserve", userToken, "", map[string]any{
		"store_id":   "store_12",
		"product_id": "product_45",
		"qty":        9,
	})
	if overResp.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409 Conflict on oversell attempt, got %d %s", overResp.StatusCode, overResp.Body)
	}
}

type httpRes struct {
	StatusCode int
	Headers    http.Header
	Body       []byte
}

func mustJSON(t *testing.T, c *http.Client, method, url, bearer, idemKey string, body any) httpRes {
	t.Helper()
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal request: %v", err)
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, url, reader)
	if err != nil {
		t.Fatalf("new request %s %s: %v", method, url, err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if bearer != "" {
		req.Header.Set("Authorization", fmt.Sprintf("Bearer %s", bearer))
	}
	if idemKey != "" {
		req.Header.Set("Idempotency-Key", idemKey)
	}
	resp, err := c.Do(req)
	if err != nil {
		t.Fatalf("do request %s %s: %v", method, url, err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return httpRes{StatusCode: resp.StatusCode, Headers: resp.Header.Clone(), Body: raw}
}

func signedWebhook(t *testing.T, c *http.Client, baseURL, secret string, payload any) httpRes {
	t.Helper()
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal webhook payload: %v", err)
	}
	req, err := http.NewRequest(http.MethodPost, baseURL+"/api/payments/webhook", bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("new webhook request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Signature", payment.SignHeader(secret, time.Now().UTC().Unix(), raw))
	resp, err := c.Do(req)
	if err != nil {
		t.Fatalf("do webhook request: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return httpRes{StatusCode: resp.StatusCode, Headers: resp.Header.Clone(), Body: body}
}

func jsonEqual(t *testing.T, a, b []byte) bool {
	t.Helper()
	var va, vb any
	if err := json.Unmarshal(a, &va); err != nil {
		t.Fatalf("unmarshal a: %v", err)
	}
	if err := json.Unmarshal(b, &vb); err != nil {
		t.Fatalf("unmarshal b: %v", err)
	}
	return reflect.DeepEqual(va, vb)
}

func TestLiveTraefikGatewaySmoke(t *testing.T) {
	baseURL := os.Getenv("BLINKUT_GATEWAY_URL")
	if baseURL == "" {
		t.Skip("set BLINKUT_GATEWAY_URL (e.g. http://localhost:8080) to run live Traefik smoke test")
	}

	c := &http.Client{Timeout: 5 * time.Second}

	// 1. Verify seeded dark store catalog through Traefik
	seededResp := mustJSON(t, c, http.MethodGet, baseURL+"/api/stores/store_001/products", "", "", nil)
	if seededResp.StatusCode != http.StatusOK {
		t.Fatalf("seeded store_001 catalog status=%d body=%s", seededResp.StatusCode, seededResp.Body)
	}
	var seededCat struct {
		Products []json.RawMessage `json:"products"`
	}
	if err := json.Unmarshal(seededResp.Body, &seededCat); err != nil || len(seededCat.Products) < 20 {
		t.Fatalf("expected seeded products >= 20, got err=%v count=%d", err, len(seededCat.Products))
	}

	// 2. Eval setup through Traefik
	setupResp := mustJSON(t, c, http.MethodPost, baseURL+"/api/eval/setup", "", "", map[string]any{
		"store_id":   "store_traefik_1",
		"product_id": "prod_traefik_1",
		"stock":      5,
		"users":      2,
	})
	if setupResp.StatusCode != http.StatusOK {
		t.Fatalf("eval setup status=%d body=%s", setupResp.StatusCode, setupResp.Body)
	}
	var setupData struct {
		Users []struct {
			ID    string `json:"id"`
			Token string `json:"token"`
		} `json:"users"`
	}
	if err := json.Unmarshal(setupResp.Body, &setupData); err != nil || len(setupData.Users) != 2 {
		t.Fatalf("unexpected setup payload: err=%v body=%s", err, setupResp.Body)
	}

	// 3. Reserve 2 units, verify 4 units returns 409 Conflict
	resResp := mustJSON(t, c, http.MethodPost, baseURL+"/api/cart/reserve", setupData.Users[0].Token, "", map[string]any{
		"store_id":   "store_traefik_1",
		"product_id": "prod_traefik_1",
		"qty":        2,
	})
	if resResp.StatusCode != http.StatusCreated {
		t.Fatalf("reserve status=%d body=%s", resResp.StatusCode, resResp.Body)
	}
	var resData struct {
		ReservationID string `json:"reservation_id"`
	}
	_ = json.Unmarshal(resResp.Body, &resData)

	overResp := mustJSON(t, c, http.MethodPost, baseURL+"/api/cart/reserve", setupData.Users[1].Token, "", map[string]any{
		"store_id":   "store_traefik_1",
		"product_id": "prod_traefik_1",
		"qty":        4,
	})
	if overResp.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409 on oversell through traefik, got %d %s", overResp.StatusCode, overResp.Body)
	}

	// 4. Checkout with Idempotency-Key through Traefik
	idemKey := "traefik-idem-" + uuid.NewString()
	chkResp := mustJSON(t, c, http.MethodPost, baseURL+"/api/checkout", setupData.Users[0].Token, idemKey, map[string]any{
		"reservation_id": resData.ReservationID,
	})
	if chkResp.StatusCode != http.StatusCreated {
		t.Fatalf("checkout status=%d body=%s", chkResp.StatusCode, chkResp.Body)
	}
	var ord struct {
		ID     string `json:"id"`
		Status string `json:"status"`
	}
	_ = json.Unmarshal(chkResp.Body, &ord)
	if ord.Status != "PAYMENT_PENDING" {
		t.Fatalf("expected PAYMENT_PENDING, got %s", ord.Status)
	}

	// 5. Signed webhook through Traefik -> order CONFIRMED
	whBody, _ := json.Marshal(map[string]any{
		"event_id":   "pevt_traefik_" + uuid.NewString(),
		"event_type": "payment.succeeded",
		"order_id":   ord.ID,
		"status":     "SUCCEEDED",
	})
	whReq, _ := http.NewRequest(http.MethodPost, baseURL+"/api/payments/webhook", bytes.NewReader(whBody))
	whReq.Header.Set("Content-Type", "application/json")
	whReq.Header.Set("X-Signature", payment.SignHeader("whsec_aiopen_r2_test", time.Now().UTC().Unix(), whBody))
	whResp, err := c.Do(whReq)
	if err != nil || whResp.StatusCode != http.StatusOK {
		t.Fatalf("webhook through traefik failed: err=%v resp=%v", err, whResp)
	}
	_ = whResp.Body.Close()

	ordGet := mustJSON(t, c, http.MethodGet, baseURL+"/api/orders/"+ord.ID, setupData.Users[0].Token, "", nil)
	if ordGet.StatusCode != http.StatusOK {
		t.Fatalf("get order status=%d body=%s", ordGet.StatusCode, ordGet.Body)
	}
	var finalOrd struct {
		Status string `json:"status"`
	}
	_ = json.Unmarshal(ordGet.Body, &finalOrd)
	if finalOrd.Status != "CONFIRMED" {
		t.Fatalf("expected CONFIRMED after webhook through traefik, got %s", finalOrd.Status)
	}
}
