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
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	authapp "github.com/blinkut/blinkut/internal/auth/application"
	authpg "github.com/blinkut/blinkut/internal/auth/repository/postgres"
	authhttp "github.com/blinkut/blinkut/internal/auth/transport/http"
	catalogapp "github.com/blinkut/blinkut/internal/catalog/application"
	catalogpg "github.com/blinkut/blinkut/internal/catalog/repository/postgres"
	cataloghttp "github.com/blinkut/blinkut/internal/catalog/transport/http"
	invapp "github.com/blinkut/blinkut/internal/inventory/application"
	invpg "github.com/blinkut/blinkut/internal/inventory/repository/postgres"
	invhttp "github.com/blinkut/blinkut/internal/inventory/transport/http"
	"github.com/blinkut/blinkut/internal/ops/analyzer"
	opsapp "github.com/blinkut/blinkut/internal/ops/application"
	"github.com/blinkut/blinkut/internal/ops/mcp"
	opspg "github.com/blinkut/blinkut/internal/ops/repository/postgres"
	opstel "github.com/blinkut/blinkut/internal/ops/telemetry"
	opshttp "github.com/blinkut/blinkut/internal/ops/transport/http"
	"github.com/blinkut/blinkut/internal/reconciliation"
	"github.com/blinkut/blinkut/pkg/auth"
	"github.com/google/uuid"
)

func TestPhase6_NearestStoreVelocityRestockCapDropAndMCP(t *testing.T) {
	authPool, catPool, invPool, ordPool := openFourServicePools(t)
	ctx := context.Background()
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	tokens, err := auth.NewTokenManager("integration_jwt_secret_key_123456", time.Hour)
	if err != nil {
		t.Fatalf("token manager: %v", err)
	}

	authSvc := authapp.NewAuthService(authpg.NewStore(authPool), tokens)
	if err := authSvc.EnsureAdmin(ctx, "ops-p6@blinkut.local", "Ops P6", "blinkut-ops-p6"); err != nil {
		t.Fatalf("ensure admin: %v", err)
	}
	authSrv := httptest.NewServer(authhttp.NewRouter(authSvc, nil, func(c context.Context) error { return authPool.Ping(c) }, log))
	t.Cleanup(authSrv.Close)

	// Seed 3 dark stores with real Haversine coordinates (Bangalore Koramangala, Bangalore Indiranagar ~5km, Mumbai Bandra ~845km).
	if _, err := catPool.Exec(ctx, `
		INSERT INTO stores (id, name, city, zone, lat, lng, active) VALUES
			('store_blr_krm', 'Koramangala Hub', 'Bengaluru', 'Koramangala', 12.9352, 77.6245, TRUE),
			('store_blr_ind', 'Indiranagar Hub', 'Bengaluru', 'Indiranagar', 12.9784, 77.6408, TRUE),
			('store_mum_bnd', 'Bandra Hub', 'Mumbai', 'Bandra West', 19.0596, 72.8295, TRUE)
		ON CONFLICT (id) DO NOTHING
	`); err != nil {
		t.Fatalf("seed stores: %v", err)
	}
	if _, err := catPool.Exec(ctx, `
		INSERT INTO products (id, name, category, unit, price_paise, is_hot)
		VALUES ('prod_drop', 'Festival Saffron Laddoo Box', 'Sweets', '500 g', 49900, TRUE)
		ON CONFLICT (id) DO NOTHING
	`); err != nil {
		t.Fatalf("seed product: %v", err)
	}
	if _, err := catPool.Exec(ctx, `
		INSERT INTO store_products (store_id, product_id, available_stock, availability, stock_version) VALUES
			('store_blr_krm', 'prod_drop', 0, 'SOLD_OUT', 3),
			('store_blr_ind', 'prod_drop', 12, 'IN_STOCK', 1),
			('store_mum_bnd', 'prod_drop', 50, 'IN_STOCK', 1)
	`); err != nil {
		t.Fatalf("seed store_products: %v", err)
	}

	futureDrop := time.Now().UTC().Add(10 * time.Minute)
	catSvc := catalogapp.NewCatalogService(catalogpg.NewStore(catPool))
	catSrv := httptest.NewServer(cataloghttp.NewRouter(
		catSvc,
		"internal_p6",
		func(c context.Context) error { return catPool.Ping(c) },
		log,
		cataloghttp.WithDropStartsAt(futureDrop),
	))
	t.Cleanup(catSrv.Close)

	// 1. Verify Haversine nearest-available dark store excludes sold-out hub and sorts Bengaluru before Mumbai.
	nearResp, err := http.Get(catSrv.URL + "/api/stores/nearest-available?store_id=store_blr_krm&product_id=prod_drop&qty=1")
	if err != nil {
		t.Fatalf("nearest-available get: %v", err)
	}
	var nearOut struct {
		Matches []struct {
			Store struct {
				ID string `json:"id"`
			} `json:"store"`
			AvailableStock int64   `json:"available_stock"`
			DistanceKm     float64 `json:"distance_km"`
		} `json:"matches"`
	}
	_ = json.NewDecoder(nearResp.Body).Decode(&nearOut)
	_ = nearResp.Body.Close()
	if nearResp.StatusCode != http.StatusOK || len(nearOut.Matches) != 2 {
		t.Fatalf("expected 2 stocked dark stores, got status=%d matches=%+v", nearResp.StatusCode, nearOut)
	}
	if nearOut.Matches[0].Store.ID != "store_blr_ind" || nearOut.Matches[1].Store.ID != "store_mum_bnd" {
		t.Fatalf("expected Indiranagar before Bandra, got %+v", nearOut.Matches)
	}
	if nearOut.Matches[0].DistanceKm >= nearOut.Matches[1].DistanceKm || nearOut.Matches[0].DistanceKm > 10 {
		t.Fatalf("unexpected Haversine distances: %+v", nearOut.Matches)
	}

	// 2. Verify catalog products advertise drop_starts_at when configured.
	catListResp, err := http.Get(catSrv.URL + "/api/stores/store_blr_ind/products")
	if err != nil {
		t.Fatalf("catalog products get: %v", err)
	}
	var catList map[string]any
	_ = json.NewDecoder(catListResp.Body).Decode(&catList)
	_ = catListResp.Body.Close()
	if catListResp.StatusCode != http.StatusOK || catList["drop_starts_at"] == "" || catList["drop_starts_at"] == nil {
		t.Fatalf("expected drop_starts_at in catalog payload, got %+v", catList)
	}

	// Seed inventory rows matching store_blr_krm (0) and store_blr_ind (12).
	invStore := invpg.NewStore(invPool)
	if _, err := invStore.ResetEvalStock(ctx, "store_blr_krm", "prod_drop", 0, "p6-seed-1"); err != nil {
		t.Fatalf("seed inv krm: %v", err)
	}
	if _, err := invStore.ResetEvalStock(ctx, "store_blr_ind", "prod_drop", 12, "p6-seed-2"); err != nil {
		t.Fatalf("seed inv ind: %v", err)
	}

	invSvc := invapp.NewService(invStore, 5*time.Minute, 15*time.Minute, func() string { return "res_" + uuid.NewString() }).
		WithDropPolicy(futureDrop, 2)
	invSrv := httptest.NewServer(invhttp.NewRouter(invSvc, tokens, "internal_p6", func(c context.Context) error { return invPool.Ping(c) }, log))
	t.Cleanup(invSrv.Close)

	mintGuest := func(name string) string {
		resp, err := http.Post(authSrv.URL+"/api/auth/guest", "application/json", strings.NewReader(fmt.Sprintf(`{"name":%q}`, name)))
		if err != nil {
			t.Fatalf("mint guest %s: %v", name, err)
		}
		var out struct {
			Token string `json:"token"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&out)
		_ = resp.Body.Close()
		return out.Token
	}
	user1Token := mintGuest("Shopper One")
	user2Token := mintGuest("Shopper Two")

	// 3. Pre-drop countdown rejection (DROP_NOT_LIVE).
	preRes := mustJSON(t, http.DefaultClient, http.MethodPost, invSrv.URL+"/api/cart/reserve", user1Token, "", map[string]any{
		"store_id":   "store_blr_ind",
		"product_id": "prod_drop",
		"qty":        1,
	})
	if preRes.StatusCode != http.StatusConflict || !bytes.Contains(preRes.Body, []byte("DROP_NOT_LIVE")) {
		t.Fatalf("expected 409 DROP_NOT_LIVE before drop window, got %d %s", preRes.StatusCode, preRes.Body)
	}

	// Open drop window and enforce PER_USER_RESERVE_CAP = 2 atomically under concurrency.
	invSvc.WithDropPolicy(time.Now().UTC().Add(-time.Second), 2)

	var okCount, capCount atomic.Int64
	var wg sync.WaitGroup
	for range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := mustJSON(t, http.DefaultClient, http.MethodPost, invSrv.URL+"/api/cart/reserve", user1Token, "", map[string]any{
				"store_id":   "store_blr_ind",
				"product_id": "prod_drop",
				"qty":        1,
			})
			switch r.StatusCode {
			case http.StatusCreated:
				okCount.Add(1)
			case http.StatusConflict:
				if bytes.Contains(r.Body, []byte("PER_USER_CAP_EXCEEDED")) {
					capCount.Add(1)
				}
			}
		}()
	}
	wg.Wait()

	if okCount.Load() != 2 || capCount.Load() != 8 {
		t.Fatalf("expected per-user cap=2 (2 ok, 8 PER_USER_CAP_EXCEEDED), got ok=%d cap=%d", okCount.Load(), capCount.Load())
	}

	// Second distinct customer still reserves successfully against remaining stock.
	u2Res := mustJSON(t, http.DefaultClient, http.MethodPost, invSrv.URL+"/api/cart/reserve", user2Token, "", map[string]any{
		"store_id":   "store_blr_ind",
		"product_id": "prod_drop",
		"qty":        1,
	})
	if u2Res.StatusCode != http.StatusCreated {
		t.Fatalf("expected second user to reserve cleanly, got %d %s", u2Res.StatusCode, u2Res.Body)
	}

	// 4. Mock Prometheus/Loki/Tempo telemetry backend + Ops HTTP /restock-suggestions & /analyze + ops-mcp server.
	mockTel := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/api/v1/query":
			q := r.URL.Query().Get("query")
			switch {
			case strings.Contains(q, "up{"):
				_, _ = io.WriteString(w, `{"status":"success","data":{"result":[{"metric":{"instance":"order:8083","service":"order"},"value":[1735000000,"1"]}]}}`)
			case strings.Contains(q, "http_requests_total") && strings.Contains(q, `status=~"409|429|5.."`):
				_, _ = io.WriteString(w, `{"status":"success","data":{"result":[{"metric":{"service":"order","status":"409"},"value":[1735000000,"1.85"]}]}}`)
			case strings.Contains(q, "http_requests_total"):
				_, _ = io.WriteString(w, `{"status":"success","data":{"result":[{"metric":{"service":"order"},"value":[1735000000,"320.0"]}]}}`)
			case strings.Contains(q, "0.95"):
				_, _ = io.WriteString(w, `{"status":"success","data":{"result":[{"metric":{"service":"order"},"value":[1735000000,"940.0"]}]}}`)
			case strings.Contains(q, "0.50"):
				_, _ = io.WriteString(w, `{"status":"success","data":{"result":[{"metric":{"service":"order"},"value":[1735000000,"45.0"]}]}}`)
			case strings.Contains(q, "0.99"):
				_, _ = io.WriteString(w, `{"status":"success","data":{"result":[{"metric":{"service":"order"},"value":[1735000000,"1280.0"]}]}}`)
			case strings.Contains(q, "db_pool_acquired_conns"):
				_, _ = io.WriteString(w, `{"status":"success","data":{"result":[{"metric":{"service":"inventory"},"value":[1735000000,"0.94"]}]}}`)
			default:
				_, _ = io.WriteString(w, `{"status":"success","data":{"result":[]}}`)
			}
		case r.URL.Path == "/loki/api/v1/query_range":
			_, _ = io.WriteString(w, `{"status":"success","data":{"result":[{"stream":{"compose_service":"order"},"values":[["1735000000000000000","{\"level\":\"error\",\"service\":\"order\",\"message\":\"reserve_conflict_INSUFFICIENT_STOCK\",\"correlation_id\":\"corr_p6_99\",\"trace_id\":\"trace_p6_99\"}"]]}]}}`)
		case r.URL.Path == "/api/search":
			_, _ = io.WriteString(w, `{"traces":[{"traceID":"trace_p6_99","rootServiceName":"order","rootTraceName":"POST /api/checkout","durationMs":940}]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(mockTel.Close)

	opsSvc := opsapp.NewService(
		reconciliation.NewAuditor(invPool, ordPool, catPool),
		opspg.NewTelemetryStore(invPool, ordPool, catPool, nil),
		nil,
	)
	telClients := opstel.NewClients(mockTel.URL, mockTel.URL, mockTel.URL)
	eng := analyzer.NewEngine(telClients, opsSvc)
	opsSrv := httptest.NewServer(opshttp.NewRouter(opsSvc, tokens, func(c context.Context) error { return invPool.Ping(c) }, log, opshttp.WithAnalyzer(eng)))
	t.Cleanup(opsSrv.Close)

	adminLogin := mustJSON(t, http.DefaultClient, http.MethodPost, authSrv.URL+"/api/auth/login", "", "", map[string]string{
		"email":    "ops-p6@blinkut.local",
		"password": "blinkut-ops-p6",
	})
	var adminSession struct {
		Token string `json:"token"`
	}
	_ = json.Unmarshal(adminLogin.Body, &adminSession)
	if adminLogin.StatusCode != http.StatusOK || adminSession.Token == "" {
		t.Fatalf("admin login failed: %d %s", adminLogin.StatusCode, adminLogin.Body)
	}

	// Verify sales-velocity restock suggestions.
	restockRes := mustJSON(t, http.DefaultClient, http.MethodGet, opsSrv.URL+"/api/admin/ops/restock-suggestions?window_minutes=60", adminSession.Token, "", nil)
	if restockRes.StatusCode != http.StatusOK || !bytes.Contains(restockRes.Body, []byte("prod_drop")) || !bytes.Contains(restockRes.Body, []byte("DEPLETED_STOCKOUT")) {
		t.Fatalf("unexpected restock suggestions: %d %s", restockRes.StatusCode, restockRes.Body)
	}

	// Verify grounded POST /api/admin/ops/analyze cites exact measured metrics.
	analyzeRes := mustJSON(t, http.DefaultClient, http.MethodPost, opsSrv.URL+"/api/admin/ops/analyze", adminSession.Token, "", map[string]string{
		"question": "Why did checkout errors spike?",
		"window":   "15m",
	})
	if analyzeRes.StatusCode != http.StatusOK {
		t.Fatalf("analyze failed: %d %s", analyzeRes.StatusCode, analyzeRes.Body)
	}
	var report analyzer.IncidentReport
	if err := json.Unmarshal(analyzeRes.Body, &report); err != nil {
		t.Fatalf("decode incident report: %v", err)
	}
	joinedReport := strings.Join(append(append(report.Observed, report.LikelyCauses...), report.SuggestedActions...), " ")
	for _, ev := range report.Evidence {
		joinedReport += " " + ev.Source + " " + ev.Detail
	}
	for _, needle := range []string{"940", "1.85", "94%", "corr_p6_99"} {
		if !strings.Contains(joinedReport, needle) {
			t.Fatalf("expected grounded report to cite measured %q, got %+v", needle, report)
		}
	}

	// Verify ops-mcp HTTP JSON-RPC server exposes 12 read-only tools and runs analyze_incident.
	mcpSrv := httptest.NewServer(mcp.NewServer(opsSvc, telClients, eng).ServeHTTP())
	t.Cleanup(mcpSrv.Close)

	listTools := mustJSON(t, http.DefaultClient, http.MethodPost, mcpSrv.URL+"/mcp", "", "", map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/list",
	})
	var rpcList struct {
		Result struct {
			Tools []struct {
				Name string `json:"name"`
			} `json:"tools"`
		} `json:"result"`
	}
	_ = json.Unmarshal(listTools.Body, &rpcList)
	if listTools.StatusCode != http.StatusOK || len(rpcList.Result.Tools) != 12 {
		t.Fatalf("expected 12 read-only MCP tools, got %d (%s)", len(rpcList.Result.Tools), listTools.Body)
	}

	callAnalyze := mustJSON(t, http.DefaultClient, http.MethodPost, mcpSrv.URL+"/mcp", "", "", map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "analyze_incident",
			"arguments": map[string]string{
				"question": "Why is checkout latency increasing?",
				"window":   "15m",
			},
		},
	})
	if callAnalyze.StatusCode != http.StatusOK || !bytes.Contains(callAnalyze.Body, []byte("trace_p6_99")) {
		t.Fatalf("expected MCP analyze_incident result with trace_p6_99, got %d %s", callAnalyze.StatusCode, callAnalyze.Body)
	}
}

func TestPhase6_LiveGatewayNearestRestockAndAIAnalyze(t *testing.T) {
	gateway := strings.TrimRight(strings.TrimSpace(os.Getenv("BLINKUT_GATEWAY_URL")), "/")
	if gateway == "" {
		t.Skip("set BLINKUT_GATEWAY_URL (e.g. http://localhost:8080) to verify live Phase 6 gateway endpoints")
	}

	client := &http.Client{Timeout: 10 * time.Second}

	// 1. Live Haversine nearest-available dark store query.
	nearResp, err := client.Get(gateway + "/api/stores/nearest-available?store_id=store_001&product_id=prod_001&qty=1")
	if err != nil {
		t.Fatalf("live nearest-available: %v", err)
	}
	nearBody, _ := io.ReadAll(nearResp.Body)
	_ = nearResp.Body.Close()
	if nearResp.StatusCode != http.StatusOK || !bytes.Contains(nearBody, []byte(`"matches"`)) {
		t.Fatalf("unexpected live nearest-available (%d): %s", nearResp.StatusCode, string(nearBody))
	}

	// 2. Admin login + live sales-velocity restock & grounded AI Ops analyzer.
	adminEmail := envOrDefault("ADMIN_EMAIL", "ops@blinkut.local")
	adminPassword := envOrDefault("ADMIN_PASSWORD", "blinkut-ops-dev")
	loginResp := mustJSON(t, client, http.MethodPost, gateway+"/api/auth/login", "", "", map[string]string{
		"email":    adminEmail,
		"password": adminPassword,
	})
	var adminSession struct {
		Token string `json:"token"`
	}
	_ = json.Unmarshal(loginResp.Body, &adminSession)
	if loginResp.StatusCode != http.StatusOK || adminSession.Token == "" {
		t.Fatalf("live admin login (%d): %s", loginResp.StatusCode, loginResp.Body)
	}

	restockRes := mustJSON(t, client, http.MethodGet, gateway+"/api/admin/ops/restock-suggestions?window_minutes=60", adminSession.Token, "", nil)
	if restockRes.StatusCode != http.StatusOK || !bytes.Contains(restockRes.Body, []byte(`"suggestions"`)) {
		t.Fatalf("live restock-suggestions (%d): %s", restockRes.StatusCode, restockRes.Body)
	}

	analyzeRes := mustJSON(t, client, http.MethodPost, gateway+"/api/admin/ops/analyze", adminSession.Token, "", map[string]string{
		"question": "Why did checkout errors spike?",
		"window":   "15m",
	})
	if analyzeRes.StatusCode != http.StatusOK || !bytes.Contains(analyzeRes.Body, []byte(`"observed"`)) || !bytes.Contains(analyzeRes.Body, []byte(`"evidence"`)) {
		t.Fatalf("live analyze (%d): %s", analyzeRes.StatusCode, analyzeRes.Body)
	}
}
