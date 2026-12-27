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
	"testing"
	"time"

	authapp "github.com/blinkut/blinkut/internal/auth/application"
	authpg "github.com/blinkut/blinkut/internal/auth/repository/postgres"
	authhttp "github.com/blinkut/blinkut/internal/auth/transport/http"
	invapp "github.com/blinkut/blinkut/internal/inventory/application"
	invpg "github.com/blinkut/blinkut/internal/inventory/repository/postgres"
	invhttp "github.com/blinkut/blinkut/internal/inventory/transport/http"
	opsapp "github.com/blinkut/blinkut/internal/ops/application"
	opspg "github.com/blinkut/blinkut/internal/ops/repository/postgres"
	opshttp "github.com/blinkut/blinkut/internal/ops/transport/http"
	"github.com/blinkut/blinkut/internal/reconciliation"
	"github.com/blinkut/blinkut/pkg/auth"
	"github.com/blinkut/blinkut/pkg/broker"
	"github.com/google/uuid"
)

type testRedpandaDLQ struct {
	brokers []string
	group   string
}

func (d *testRedpandaDLQ) InspectAll(ctx context.Context, limitPerTopic int) ([]broker.DLQTopicSummary, error) {
	return broker.InspectAllDLQs(ctx, d.brokers, d.group, limitPerTopic)
}

func (d *testRedpandaDLQ) Replay(ctx context.Context, topic, eventID string, limit int, dryRun bool) (int, error) {
	return broker.ReplayDLQ(ctx, d.brokers, topic, d.group, eventID, limit, dryRun)
}

func TestPhase5_AdminEnsureRestockAndOpsAuthGuard(t *testing.T) {
	authPool, catPool, invPool, ordPool := openFourServicePools(t)
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	tokens, err := auth.NewTokenManager("integration_jwt_secret_key_123456", time.Hour)
	if err != nil {
		t.Fatalf("token manager: %v", err)
	}

	authSvc := authapp.NewAuthService(authpg.NewStore(authPool), tokens)
	ctx := context.Background()
	if err := authSvc.EnsureAdmin(ctx, "ops-test@blinkut.local", "Ops Lead", "blinkut-ops-pw-123"); err != nil {
		t.Fatalf("ensure admin first call: %v", err)
	}
	// Idempotent second call must succeed cleanly.
	if err := authSvc.EnsureAdmin(ctx, "ops-test@blinkut.local", "Ops Lead", "blinkut-ops-pw-123"); err != nil {
		t.Fatalf("ensure admin second call: %v", err)
	}

	authSrv := httptest.NewServer(authhttp.NewRouter(authSvc, nil, func(c context.Context) error { return authPool.Ping(c) }, log))
	t.Cleanup(authSrv.Close)

	invSvc := invapp.NewService(invpg.NewStore(invPool), 5*time.Minute, 15*time.Minute, func() string { return "res_" + uuid.NewString() })
	invSrv := httptest.NewServer(invhttp.NewRouter(invSvc, tokens, "internal_p5_token", func(c context.Context) error { return invPool.Ping(c) }, log))
	t.Cleanup(invSrv.Close)

	opsSvc := opsapp.NewService(
		reconciliation.NewAuditor(invPool, ordPool, catPool),
		opspg.NewTelemetryStore(invPool, ordPool, catPool, nil),
		nil,
	)
	opsSrv := httptest.NewServer(opshttp.NewRouter(opsSvc, tokens, func(c context.Context) error { return invPool.Ping(c) }, log))
	t.Cleanup(opsSrv.Close)

	// 1. Admin login issues role=admin JWT.
	loginResp, err := http.Post(authSrv.URL+"/api/auth/login", "application/json",
		strings.NewReader(`{"email":"ops-test@blinkut.local","password":"blinkut-ops-pw-123"}`))
	if err != nil {
		t.Fatalf("admin login: %v", err)
	}
	var adminAuth struct {
		User struct {
			Role string `json:"role"`
		} `json:"user"`
		Token string `json:"token"`
	}
	_ = json.NewDecoder(loginResp.Body).Decode(&adminAuth)
	_ = loginResp.Body.Close()
	if loginResp.StatusCode != http.StatusOK || adminAuth.User.Role != "admin" {
		t.Fatalf("expected 200 role=admin, got status=%d user=%+v", loginResp.StatusCode, adminAuth)
	}

	// 2. Customer guest token must be rejected with 403 on ops and restock endpoints.
	guestResp, err := http.Post(authSrv.URL+"/api/auth/guest", "application/json", strings.NewReader(`{"name":"Shopper"}`))
	if err != nil {
		t.Fatalf("guest login: %v", err)
	}
	var guestAuth struct {
		Token string `json:"token"`
	}
	_ = json.NewDecoder(guestResp.Body).Decode(&guestAuth)
	_ = guestResp.Body.Close()

	for _, guardReq := range []struct {
		method string
		url    string
		body   string
	}{
		{method: http.MethodGet, url: opsSrv.URL + "/api/admin/ops/overview"},
		{method: http.MethodPost, url: invSrv.URL + "/api/admin/inventory/restock", body: `{"store_id":"s1","product_id":"p1","qty":5}`},
	} {
		req, _ := http.NewRequest(guardReq.method, guardReq.url, strings.NewReader(guardReq.body))
		req.Header.Set("Authorization", "Bearer "+guestAuth.Token)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("guard check %s: %v", guardReq.url, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden {
			t.Fatalf("expected 403 for shopper on %s, got %d", guardReq.url, resp.StatusCode)
		}
	}

	// 3. Admin restock increments inventory_db and ops overview/inventory report it accurately.
	restockReq, _ := http.NewRequest(http.MethodPost, invSrv.URL+"/api/admin/inventory/restock",
		strings.NewReader(`{"store_id":"store_p5_1","product_id":"prod_p5_1","qty":30}`))
	restockReq.Header.Set("Authorization", "Bearer "+adminAuth.Token)
	restockReq.Header.Set("Content-Type", "application/json")
	restockResp, err := http.DefaultClient.Do(restockReq)
	if err != nil {
		t.Fatalf("admin restock: %v", err)
	}
	_ = restockResp.Body.Close()
	if restockResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on restock, got %d", restockResp.StatusCode)
	}

	invReq, _ := http.NewRequest(http.MethodGet, opsSrv.URL+"/api/admin/ops/inventory?store_id=store_p5_1", nil)
	invReq.Header.Set("Authorization", "Bearer "+adminAuth.Token)
	invResp, err := http.DefaultClient.Do(invReq)
	if err != nil {
		t.Fatalf("ops inventory: %v", err)
	}
	var invOut struct {
		Items []opsapp.InventoryRow `json:"items"`
	}
	_ = json.NewDecoder(invResp.Body).Decode(&invOut)
	_ = invResp.Body.Close()
	if invResp.StatusCode != http.StatusOK || len(invOut.Items) != 1 || invOut.Items[0].AvailableStock != 30 {
		t.Fatalf("unexpected ops inventory result (%d): %+v", invResp.StatusCode, invOut)
	}
}

func TestPhase5_OpsDLQInspectAndReplayWithRedpanda(t *testing.T) {
	inf := openPhase2Infra(t)
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	tokens, err := auth.NewTokenManager("integration_jwt_secret_key_123456", time.Hour)
	if err != nil {
		t.Fatalf("token manager: %v", err)
	}
	adminJWT, err := tokens.Issue("usr_admin_p5", "admin")
	if err != nil {
		t.Fatalf("issue admin jwt: %v", err)
	}

	dlqGroup := "dlq-ops-test-" + uuid.NewString()[:8]
	opsSvc := opsapp.NewService(
		reconciliation.NewAuditor(inf.invPool, inf.ordPool, inf.catPool),
		opspg.NewTelemetryStore(inf.invPool, inf.ordPool, inf.catPool, inf.notPool),
		&testRedpandaDLQ{brokers: inf.brokers, group: dlqGroup},
	)
	opsSrv := httptest.NewServer(opshttp.NewRouter(opsSvc, tokens, func(c context.Context) error { return inf.invPool.Ping(c) }, log))
	t.Cleanup(opsSrv.Close)

	// Publish one DLQ envelope onto notification.events.v1.dlq.
	dlqEnv := broker.DLQEnvelope{
		OriginalEventID: "evt_dlq_p5_1",
		OriginalTopic:   broker.TopicNotificationEvents,
		PartitionKey:    "ord_p5_1",
		Consumer:        "notification-worker",
		Attempts:        5,
		ErrorCode:       "PROVIDER_TIMEOUT",
		ErrorMessage:    "simulated smtp timeout",
		FailedAt:        time.Now().UTC(),
		OriginalPayload: json.RawMessage(`{"event_id":"evt_dlq_p5_1","order_id":"ord_p5_1"}`),
	}
	rawEnv, _ := json.Marshal(dlqEnv)
	if err := inf.producer.PublishBatch(context.Background(), []broker.Message{{
		Topic: broker.DLQTopic(broker.TopicNotificationEvents),
		Key:   "ord_p5_1",
		Value: rawEnv,
	}}); err != nil {
		t.Fatalf("seed dlq message: %v", err)
	}

	// Inspect DLQ endpoint reports the seeded failed event.
	dlqReq, _ := http.NewRequest(http.MethodGet, opsSrv.URL+"/api/admin/ops/dlq", nil)
	dlqReq.Header.Set("Authorization", "Bearer "+adminJWT)
	dlqResp, err := http.DefaultClient.Do(dlqReq)
	if err != nil {
		t.Fatalf("get dlq: %v", err)
	}
	var dlqOut struct {
		Topics []broker.DLQTopicSummary `json:"topics"`
	}
	_ = json.NewDecoder(dlqResp.Body).Decode(&dlqOut)
	_ = dlqResp.Body.Close()

	var notifPending int64
	var seenID string
	for _, topic := range dlqOut.Topics {
		if topic.Topic == broker.DLQTopic(broker.TopicNotificationEvents) {
			notifPending = topic.PendingCount
			if len(topic.Records) > 0 {
				seenID = topic.Records[0].Envelope.OriginalEventID
			}
		}
	}
	if notifPending != 1 || seenID != "evt_dlq_p5_1" {
		t.Fatalf("expected pending=1 and event evt_dlq_p5_1, got pending=%d seenID=%q", notifPending, seenID)
	}

	// Dry-run replay leaves message pending; live replay commits offset and clears pending backlog.
	for _, tc := range []struct {
		dryRun      bool
		wantPending int64
	}{
		{dryRun: true, wantPending: 1},
		{dryRun: false, wantPending: 0},
	} {
		body := fmt.Sprintf(`{"topic":%q,"limit":50,"dry_run":%v}`, broker.DLQTopic(broker.TopicNotificationEvents), tc.dryRun)
		repReq, _ := http.NewRequest(http.MethodPost, opsSrv.URL+"/api/admin/ops/dlq/replay", bytes.NewBufferString(body))
		repReq.Header.Set("Authorization", "Bearer "+adminJWT)
		repReq.Header.Set("Content-Type", "application/json")
		repResp, err := http.DefaultClient.Do(repReq)
		if err != nil {
			t.Fatalf("replay request (dry=%v): %v", tc.dryRun, err)
		}
		var repOut opsapp.ReplayResult
		_ = json.NewDecoder(repResp.Body).Decode(&repOut)
		_ = repResp.Body.Close()
		if repResp.StatusCode != http.StatusOK || repOut.Replayed != 1 {
			t.Fatalf("unexpected replay result (%d): %+v", repResp.StatusCode, repOut)
		}

		checkReq, _ := http.NewRequest(http.MethodGet, opsSrv.URL+"/api/admin/ops/dlq", nil)
		checkReq.Header.Set("Authorization", "Bearer "+adminJWT)
		checkResp, err := http.DefaultClient.Do(checkReq)
		if err != nil {
			t.Fatalf("recheck dlq: %v", err)
		}
		var after broker.DLQTopicSummary
		var list struct {
			Topics []broker.DLQTopicSummary `json:"topics"`
		}
		_ = json.NewDecoder(checkResp.Body).Decode(&list)
		_ = checkResp.Body.Close()
		for _, item := range list.Topics {
			if item.Topic == broker.DLQTopic(broker.TopicNotificationEvents) {
				after = item
			}
		}
		if after.PendingCount != tc.wantPending {
			t.Fatalf("after dryRun=%v pending=%d, want %d", tc.dryRun, after.PendingCount, tc.wantPending)
		}
	}
}

func TestPhase5_LiveGatewayOpsAndFrontend(t *testing.T) {
	gateway := strings.TrimRight(strings.TrimSpace(os.Getenv("BLINKUT_GATEWAY_URL")), "/")
	if gateway == "" {
		t.Skip("set BLINKUT_GATEWAY_URL (e.g. http://localhost:8080) to verify live /ops UI and admin endpoints")
	}

	client := &http.Client{Timeout: 10 * time.Second}

	// 1. Operations UI /ops page renders cleanly behind Traefik.
	opsPageResp, err := client.Get(gateway + "/ops")
	if err != nil {
		t.Fatalf("get /ops: %v", err)
	}
	opsHTML, _ := io.ReadAll(opsPageResp.Body)
	_ = opsPageResp.Body.Close()
	if opsPageResp.StatusCode != http.StatusOK || !strings.Contains(string(opsHTML), "Blinkut operations desk") {
		t.Fatalf("unexpected /ops page status=%d", opsPageResp.StatusCode)
	}

	// 2. Admin login using seeded local operator credentials.
	adminEmail := envOrDefault("ADMIN_EMAIL", "ops@blinkut.local")
	adminPassword := envOrDefault("ADMIN_PASSWORD", "blinkut-ops-dev")
	loginBody, _ := json.Marshal(map[string]string{
		"email":    adminEmail,
		"password": adminPassword,
	})
	loginResp, err := client.Post(gateway+"/api/auth/login", "application/json", bytes.NewReader(loginBody))
	if err != nil {
		t.Fatalf("live admin login: %v", err)
	}
	var adminSession struct {
		User struct {
			Role string `json:"role"`
		} `json:"user"`
		Token string `json:"token"`
	}
	_ = json.NewDecoder(loginResp.Body).Decode(&adminSession)
	_ = loginResp.Body.Close()
	if loginResp.StatusCode != http.StatusOK || adminSession.User.Role != "admin" || adminSession.Token == "" {
		t.Fatalf("live admin login failed (%d): %+v", loginResp.StatusCode, adminSession)
	}

	// 3. Reconcile, overview, and store inventory inspection via gateway.
	recReq, _ := http.NewRequest(http.MethodPost, gateway+"/api/admin/ops/reconcile", nil)
	recReq.Header.Set("Authorization", "Bearer "+adminSession.Token)
	recResp, err := client.Do(recReq)
	if err != nil {
		t.Fatalf("live reconcile: %v", err)
	}
	var rep reconciliation.Report
	_ = json.NewDecoder(recResp.Body).Decode(&rep)
	_ = recResp.Body.Close()
	if recResp.StatusCode != http.StatusOK || rep.InvariantViolations != 0 || rep.TotalInventoryRows == 0 {
		t.Fatalf("unexpected live reconcile (%d): %+v", recResp.StatusCode, rep)
	}

	ovReq, _ := http.NewRequest(http.MethodGet, gateway+"/api/admin/ops/overview", nil)
	ovReq.Header.Set("Authorization", "Bearer "+adminSession.Token)
	ovResp, err := client.Do(ovReq)
	if err != nil {
		t.Fatalf("live ops overview: %v", err)
	}
	var ov opsapp.Overview
	_ = json.NewDecoder(ovResp.Body).Decode(&ov)
	_ = ovResp.Body.Close()
	if ovResp.StatusCode != http.StatusOK || len(ov.Outbox) < 3 || len(ov.DLQ) != 5 {
		t.Fatalf("unexpected live ops overview (%d): outbox=%d dlq=%d", ovResp.StatusCode, len(ov.Outbox), len(ov.DLQ))
	}
}
