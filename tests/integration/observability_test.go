package integration_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	authapp "github.com/blinkut/blinkut/internal/auth/application"
	authpg "github.com/blinkut/blinkut/internal/auth/repository/postgres"
	authhttp "github.com/blinkut/blinkut/internal/auth/transport/http"
	catalogapp "github.com/blinkut/blinkut/internal/catalog/application"
	"github.com/blinkut/blinkut/internal/catalog/cachestore"
	catalogpg "github.com/blinkut/blinkut/internal/catalog/repository/postgres"
	cataloghttp "github.com/blinkut/blinkut/internal/catalog/transport/http"
	"github.com/blinkut/blinkut/pkg/auth"
	"github.com/blinkut/blinkut/pkg/cache"
	"github.com/blinkut/blinkut/pkg/telemetry"
)

type sseFrame struct {
	Event string
	Data  string
}

func readNextSSEFrame(ctx context.Context, r io.Reader) (sseFrame, error) {
	ch := make(chan sseFrame, 1)
	errCh := make(chan error, 1)

	go func() {
		scanner := bufio.NewScanner(r)
		var eventName string
		var dataLines []string
		for scanner.Scan() {
			line := scanner.Text()
			if line == "" {
				if len(dataLines) > 0 {
					ch <- sseFrame{
						Event: eventName,
						Data:  strings.Join(dataLines, "\n"),
					}
					return
				}
				eventName = ""
				continue
			}
			if strings.HasPrefix(line, ":") {
				continue
			}
			if v, ok := strings.CutPrefix(line, "event:"); ok {
				eventName = strings.TrimSpace(v)
				continue
			}
			if v, ok := strings.CutPrefix(line, "data:"); ok {
				dataLines = append(dataLines, strings.TrimSpace(v))
			}
		}
		if err := scanner.Err(); err != nil {
			errCh <- err
			return
		}
		errCh <- io.EOF
	}()

	select {
	case <-ctx.Done():
		return sseFrame{}, ctx.Err()
	case err := <-errCh:
		return sseFrame{}, err
	case frame := <-ch:
		return frame, nil
	}
}

func TestPhase4_GuestAuthDocsMetricsAndSSE(t *testing.T) {
	authPool, catPool, _, _ := openFourServicePools(t)
	_, redisClient := startRedisTestContainer(t)

	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	tokens, err := auth.NewTokenManager("integration_jwt_secret_key_123456", time.Hour)
	if err != nil {
		t.Fatalf("token manager: %v", err)
	}

	authSvc := authapp.NewAuthService(authpg.NewStore(authPool), tokens)
	authSrv := httptest.NewServer(authhttp.NewRouter(authSvc, nil, func(c context.Context) error { return authPool.Ping(c) }, log))
	t.Cleanup(authSrv.Close)

	stockCache := cachestore.NewRedisStockCache(redisClient, 30*time.Second, time.Second, log)
	catSvc := catalogapp.NewCatalogService(catalogpg.NewStore(catPool)).
		WithCache(stockCache, cache.NewCoalescedLoader(16))
	catSrv := httptest.NewServer(cataloghttp.NewRouter(catSvc, "internal_p4_token", func(c context.Context) error { return catPool.Ping(c) }, log))
	t.Cleanup(catSrv.Close)

	telemetry.RegisterPoolCollector("catalog_p4_test", catPool)

	// 1. Verify POST /api/auth/guest issues a valid customer JWT.
	guestResp, err := http.Post(authSrv.URL+"/api/auth/guest", "application/json", strings.NewReader(`{"name":"Aarav Shopper"}`))
	if err != nil {
		t.Fatalf("guest session request: %v", err)
	}
	defer guestResp.Body.Close()
	if guestResp.StatusCode != http.StatusCreated {
		body, _ := io.ReadAll(guestResp.Body)
		t.Fatalf("expected 201 from guest auth, got %d: %s", guestResp.StatusCode, string(body))
	}
	if guestResp.Header.Get("X-Trace-ID") == "" || guestResp.Header.Get("X-Correlation-ID") == "" {
		t.Fatalf("expected trace and correlation response headers on guest response")
	}

	var guestBody struct {
		User struct {
			ID   string `json:"id"`
			Role string `json:"role"`
		} `json:"user"`
		Token string `json:"token"`
	}
	if err := json.NewDecoder(guestResp.Body).Decode(&guestBody); err != nil {
		t.Fatalf("decode guest response: %v", err)
	}
	claims, err := tokens.Verify(guestBody.Token)
	if err != nil {
		t.Fatalf("verify issued guest token: %v", err)
	}
	if claims.UserID != guestBody.User.ID || claims.Role != "customer" {
		t.Fatalf("unexpected guest claims: %+v", claims)
	}

	// 2. Verify /docs, /docs/openapi.yaml, and /docs/asyncapi.yaml.
	for _, check := range []struct {
		path    string
		snippet string
	}{
		{path: "/docs", snippet: "Blinkut API"},
		{path: "/docs/openapi.yaml", snippet: "openapi: 3"},
		{path: "/docs/asyncapi.yaml", snippet: "asyncapi:"},
	} {
		resp, err := http.Get(catSrv.URL + check.path)
		if err != nil {
			t.Fatalf("get %s: %v", check.path, err)
		}
		raw, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK || !strings.Contains(string(raw), check.snippet) {
			t.Fatalf("unexpected docs response for %s (status=%d): %s", check.path, resp.StatusCode, string(raw))
		}
	}

	// 3. Seed catalog pair and verify SSE snapshot + live stock_update push on invalidation.
	ctx := context.Background()
	if err := catSvc.SeedEvalPair(ctx, "store_sse_1", "prod_sse_1", 25, 1); err != nil {
		t.Fatalf("seed eval pair: %v", err)
	}

	streamCtx, cancelStream := context.WithTimeout(ctx, 10*time.Second)
	defer cancelStream()
	sseReq, err := http.NewRequestWithContext(streamCtx, http.MethodGet, catSrv.URL+"/api/stores/store_sse_1/events", nil)
	if err != nil {
		t.Fatalf("build sse request: %v", err)
	}
	sseResp, err := http.DefaultClient.Do(sseReq)
	if err != nil {
		t.Fatalf("open sse stream: %v", err)
	}
	defer sseResp.Body.Close()
	if sseResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on SSE stream, got %d", sseResp.StatusCode)
	}

	firstFrame, err := readNextSSEFrame(streamCtx, sseResp.Body)
	if err != nil {
		t.Fatalf("read initial SSE snapshot: %v", err)
	}
	if firstFrame.Event != "snapshot" || !strings.Contains(firstFrame.Data, `"available_stock":25`) {
		t.Fatalf("unexpected initial SSE frame: %+v", firstFrame)
	}

	// Give the subscriber goroutine a brief moment before triggering Pub/Sub invalidation.
	time.Sleep(150 * time.Millisecond)
	if err := catSvc.ApplyStockProjection(ctx, "store_sse_1", "prod_sse_1", 18, 2); err != nil {
		t.Fatalf("apply stock projection: %v", err)
	}

	secondFrame, err := readNextSSEFrame(streamCtx, sseResp.Body)
	if err != nil {
		t.Fatalf("read live SSE update: %v", err)
	}
	if secondFrame.Event != "stock_update" || !strings.Contains(secondFrame.Data, `"available_stock":18`) {
		t.Fatalf("unexpected SSE update frame: %+v", secondFrame)
	}

	// 4. Hit catalog products endpoint to emit RED/cache metrics, then verify /metrics exposition.
	prodResp, err := http.Get(catSrv.URL + "/api/stores/store_sse_1/products")
	if err != nil {
		t.Fatalf("get store products: %v", err)
	}
	_ = prodResp.Body.Close()

	metricsResp, err := http.Get(catSrv.URL + "/metrics")
	if err != nil {
		t.Fatalf("get metrics: %v", err)
	}
	defer metricsResp.Body.Close()
	metricsRaw, _ := io.ReadAll(metricsResp.Body)
	metricsText := string(metricsRaw)
	for _, metricName := range []string{
		"http_requests_total",
		"http_request_duration_seconds",
		"catalog_cache_requests_total",
		`db_pool_acquired_conns{service="catalog_p4_test"}`,
	} {
		if !strings.Contains(metricsText, metricName) {
			t.Fatalf("expected Prometheus metric %q in /metrics output", metricName)
		}
	}
}

func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func TestPhase4_LiveObservabilityStackAndGateway(t *testing.T) {
	gateway := strings.TrimRight(strings.TrimSpace(os.Getenv("BLINKUT_GATEWAY_URL")), "/")
	if gateway == "" {
		t.Skip("set BLINKUT_GATEWAY_URL (e.g. http://localhost:8080) to verify the live Compose stack")
	}

	promURL := strings.TrimRight(envOrDefault("PROMETHEUS_URL", "http://localhost:59090"), "/")
	lokiURL := strings.TrimRight(envOrDefault("LOKI_URL", "http://localhost:53100"), "/")
	tempoURL := strings.TrimRight(envOrDefault("TEMPO_URL", "http://localhost:53200"), "/")
	grafanaURL := strings.TrimRight(envOrDefault("GRAFANA_URL", "http://localhost:3001"), "/")

	client := &http.Client{Timeout: 10 * time.Second}

	// 1. Storefront SSR UI at `/` and API docs at `/docs`.
	for _, tc := range []struct {
		url     string
		snippet string
	}{
		{url: gateway + "/", snippet: "Festival drop, zero oversell"},
		{url: gateway + "/docs", snippet: "Blinkut API"},
		{url: gateway + "/docs/openapi.yaml", snippet: "openapi: 3"},
		{url: gateway + "/docs/asyncapi.yaml", snippet: "asyncapi:"},
	} {
		resp, err := client.Get(tc.url)
		if err != nil {
			t.Fatalf("get %s: %v", tc.url, err)
		}
		raw, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK || !strings.Contains(string(raw), tc.snippet) {
			t.Fatalf("unexpected response on %s (%d): snippet %q missing", tc.url, resp.StatusCode, tc.snippet)
		}
	}

	// 2. Drive real traced traffic through gateway: eval setup -> guest auth -> reserve -> checkout -> webhook -> confirmed.
	setupBody := `{"store_id":"store_obs_live","product_id":"prod_obs_live","stock":50,"users":1}`
	setupResp, err := client.Post(gateway+"/api/eval/setup", "application/json", strings.NewReader(setupBody))
	if err != nil {
		t.Fatalf("eval setup: %v", err)
	}
	_ = setupResp.Body.Close()
	if setupResp.StatusCode != http.StatusOK {
		t.Fatalf("eval setup status %d", setupResp.StatusCode)
	}

	guestResp, err := client.Post(gateway+"/api/auth/guest", "application/json", strings.NewReader(`{"name":"Obs Probe"}`))
	if err != nil {
		t.Fatalf("guest auth: %v", err)
	}
	var guestOut struct {
		Token string `json:"token"`
	}
	_ = json.NewDecoder(guestResp.Body).Decode(&guestOut)
	_ = guestResp.Body.Close()
	if guestResp.StatusCode != http.StatusCreated || guestOut.Token == "" {
		t.Fatalf("unexpected guest auth status %d", guestResp.StatusCode)
	}

	reserveReq, _ := http.NewRequest(http.MethodPost, gateway+"/api/cart/reserve", strings.NewReader(`{"store_id":"store_obs_live","product_id":"prod_obs_live","qty":1}`))
	reserveReq.Header.Set("Authorization", "Bearer "+guestOut.Token)
	reserveReq.Header.Set("Content-Type", "application/json")
	reserveResp, err := client.Do(reserveReq)
	if err != nil {
		t.Fatalf("reserve: %v", err)
	}
	var reserveOut struct {
		ReservationID string `json:"reservation_id"`
	}
	_ = json.NewDecoder(reserveResp.Body).Decode(&reserveOut)
	_ = reserveResp.Body.Close()
	if reserveResp.StatusCode != http.StatusCreated || reserveOut.ReservationID == "" {
		t.Fatalf("unexpected reserve status %d", reserveResp.StatusCode)
	}

	checkoutReq, _ := http.NewRequest(http.MethodPost, gateway+"/api/checkout", strings.NewReader(fmt.Sprintf(`{"reservation_id":%q}`, reserveOut.ReservationID)))
	checkoutReq.Header.Set("Authorization", "Bearer "+guestOut.Token)
	checkoutReq.Header.Set("Content-Type", "application/json")
	checkoutReq.Header.Set("Idempotency-Key", "obs-probe-"+reserveOut.ReservationID)
	checkoutResp, err := client.Do(checkoutReq)
	if err != nil {
		t.Fatalf("checkout: %v", err)
	}
	var orderOut struct {
		ID string `json:"id"`
	}
	_ = json.NewDecoder(checkoutResp.Body).Decode(&orderOut)
	_ = checkoutResp.Body.Close()
	if checkoutResp.StatusCode != http.StatusCreated || orderOut.ID == "" {
		t.Fatalf("unexpected checkout status %d", checkoutResp.StatusCode)
	}

	whPayload := fmt.Sprintf(`{"event_id":"evt_obs_%d","payment_id":"pay_obs_%d","order_id":%q,"status":"SUCCEEDED"}`,
		time.Now().UnixNano(), time.Now().UnixNano(), orderOut.ID)
	ts := fmt.Sprintf("%d", time.Now().Unix())
	mac := hmac.New(sha256.New, []byte(envOrDefault("PAYMENT_WEBHOOK_SECRET", "whsec_aiopen_r2_test")))
	mac.Write([]byte(ts + "." + whPayload))
	sig := hex.EncodeToString(mac.Sum(nil))

	whReq, _ := http.NewRequest(http.MethodPost, gateway+"/api/payments/webhook", bytes.NewBufferString(whPayload))
	whReq.Header.Set("Content-Type", "application/json")
	whReq.Header.Set("X-Signature", fmt.Sprintf("t=%s,v1=%s", ts, sig))
	whResp, err := client.Do(whReq)
	if err != nil {
		t.Fatalf("webhook: %v", err)
	}
	_ = whResp.Body.Close()
	if whResp.StatusCode != http.StatusOK {
		t.Fatalf("unexpected webhook status %d", whResp.StatusCode)
	}

	// 3. Verify Prometheus targets (catalog, inventory, order, auth + all workers + redpanda) are UP.
	deadline := time.Now().Add(30 * time.Second)
	var upTargets int
	for {
		resp, err := client.Get(promURL + "/api/v1/targets")
		if err == nil {
			var payload struct {
				Data struct {
					ActiveTargets []struct {
						Labels map[string]string `json:"labels"`
						Health string            `json:"health"`
					} `json:"activeTargets"`
				} `json:"data"`
			}
			_ = json.NewDecoder(resp.Body).Decode(&payload)
			_ = resp.Body.Close()

			upTargets = 0
			for _, tgt := range payload.Data.ActiveTargets {
				if tgt.Health == "up" {
					upTargets++
				}
			}
			if upTargets >= 9 && len(payload.Data.ActiveTargets) >= 9 {
				allUp := true
				for _, tgt := range payload.Data.ActiveTargets {
					if tgt.Labels["job"] == "blinkut-apis" || tgt.Labels["job"] == "blinkut-workers" {
						if tgt.Health != "up" {
							allUp = false
							break
						}
					}
				}
				if allUp {
					break
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("prometheus did not report all blinkut targets up within 30s (upTargets=%d)", upTargets)
		}
		time.Sleep(2 * time.Second)
	}

	promQueryResp, err := client.Get(promURL + "/api/v1/query?query=http_requests_total")
	if err != nil {
		t.Fatalf("prometheus query: %v", err)
	}
	var promQuery struct {
		Status string `json:"status"`
		Data   struct {
			Result []any `json:"result"`
		} `json:"data"`
	}
	_ = json.NewDecoder(promQueryResp.Body).Decode(&promQuery)
	_ = promQueryResp.Body.Close()
	if promQuery.Status != "success" || len(promQuery.Data.Result) == 0 {
		t.Fatalf("expected non-empty http_requests_total query result in Prometheus")
	}

	// 3b. Verify live SSE endpoint streams initial snapshot over Traefik without middleware buffering errors.
	sseCtx, cancelSSE := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelSSE()
	sseReq, _ := http.NewRequestWithContext(sseCtx, http.MethodGet, gateway+"/api/stores/store_obs_live/events", nil)
	sseResp, err := (&http.Client{}).Do(sseReq)
	if err != nil {
		t.Fatalf("gateway sse: %v", err)
	}
	if sseResp.StatusCode != http.StatusOK {
		_ = sseResp.Body.Close()
		t.Fatalf("expected 200 on gateway SSE stream, got %d", sseResp.StatusCode)
	}
	sseFrameOut, err := readNextSSEFrame(sseCtx, sseResp.Body)
	_ = sseResp.Body.Close()
	if err != nil || sseFrameOut.Event != "snapshot" {
		t.Fatalf("expected snapshot SSE event through gateway, got frame=%+v err=%v", sseFrameOut, err)
	}

	// 4. Verify Loki readiness (may warm up briefly after boot) and ingested structured labels.
	lokiDeadline := time.Now().Add(30 * time.Second)
	for {
		lokiReadyResp, err := client.Get(lokiURL + "/ready")
		if err == nil {
			_ = lokiReadyResp.Body.Close()
			if lokiReadyResp.StatusCode == http.StatusOK {
				break
			}
		}
		if time.Now().After(lokiDeadline) {
			t.Fatalf("loki /ready did not return 200 OK within 30s")
		}
		time.Sleep(2 * time.Second)
	}

	lokiLabelsResp, err := client.Get(lokiURL + "/loki/api/v1/labels")
	if err != nil {
		t.Fatalf("loki labels: %v", err)
	}
	lokiLabelsRaw, _ := io.ReadAll(lokiLabelsResp.Body)
	_ = lokiLabelsResp.Body.Close()
	if lokiLabelsResp.StatusCode != http.StatusOK || !strings.Contains(string(lokiLabelsRaw), `"service"`) {
		t.Fatalf("expected structured service label in Loki labels, got (%d): %s", lokiLabelsResp.StatusCode, string(lokiLabelsRaw))
	}

	// 5. Verify Tempo readiness (may warm up briefly during block flush) + traces indexed.
	tempoDeadline := time.Now().Add(30 * time.Second)
	for {
		tempoReadyResp, err := client.Get(tempoURL + "/ready")
		if err == nil {
			_ = tempoReadyResp.Body.Close()
			if tempoReadyResp.StatusCode == http.StatusOK {
				break
			}
		}
		if time.Now().After(tempoDeadline) {
			t.Fatalf("tempo /ready did not return 200 OK within 30s")
		}
		time.Sleep(2 * time.Second)
	}

	traceDeadline := time.Now().Add(20 * time.Second)
	foundTrace := false
	for {
		resp, err := client.Get(tempoURL + "/api/search?limit=5")
		if err == nil {
			var searchOut struct {
				Traces []any `json:"traces"`
			}
			_ = json.NewDecoder(resp.Body).Decode(&searchOut)
			_ = resp.Body.Close()
			if len(searchOut.Traces) > 0 {
				foundTrace = true
				break
			}
		}
		if time.Now().After(traceDeadline) {
			break
		}
		time.Sleep(2 * time.Second)
	}
	if !foundTrace {
		t.Fatalf("expected at least one OTel trace indexed in Tempo")
	}

	// 6. Verify Grafana health + provisioned dashboard.
	gfHealthResp, err := client.Get(grafanaURL + "/api/health")
	if err != nil {
		t.Fatalf("grafana health: %v", err)
	}
	_ = gfHealthResp.Body.Close()
	if gfHealthResp.StatusCode != http.StatusOK {
		t.Fatalf("grafana /api/health status %d", gfHealthResp.StatusCode)
	}

	gfDashResp, err := client.Get(grafanaURL + "/api/dashboards/uid/blinkut-platform-overview")
	if err != nil {
		t.Fatalf("grafana dashboard: %v", err)
	}
	_ = gfDashResp.Body.Close()
	if gfDashResp.StatusCode != http.StatusOK {
		t.Fatalf("expected provisioned Grafana dashboard blinkut-platform-overview, got %d", gfDashResp.StatusCode)
	}
}
