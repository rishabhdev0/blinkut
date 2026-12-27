package telemetry_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/blinkut/blinkut/pkg/telemetry"
	"github.com/go-chi/chi/v5"
)

func TestInitTracingAndHTTPMiddlewareRecordsREDMetrics(t *testing.T) {
	shutdown, err := telemetry.InitTracing(context.Background(), "test-svc", "", nil)
	if err != nil {
		t.Fatalf("InitTracing: %v", err)
	}
	defer func() { _ = shutdown(context.Background()) }()

	r := chi.NewRouter()
	r.Use(telemetry.HTTPMiddleware("test-svc"))
	r.Get("/api/stores/{storeId}/products", func(w http.ResponseWriter, r *http.Request) {
		if tid := telemetry.TraceIDFromContext(r.Context()); tid == "" {
			t.Fatal("expected valid trace ID in context")
		}
		w.WriteHeader(http.StatusOK)
	})
	r.Handle("/metrics", telemetry.MetricsHandler())

	req := httptest.NewRequest(http.MethodGet, "/api/stores/store_001/products", nil)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d, want 200", rec.Code)
	}
	if rec.Header().Get("X-Trace-ID") == "" {
		t.Fatal("expected X-Trace-ID header")
	}

	mReq := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	mRec := httptest.NewRecorder()
	r.ServeHTTP(mRec, mReq)
	body := mRec.Body.String()
	if !strings.Contains(body, `http_requests_total{method="GET",route="/api/stores/{storeId}/products",service="test-svc",status="200"}`) {
		t.Fatalf("expected Prometheus RED counter for normalized Chi route, got:\n%s", body)
	}
}
