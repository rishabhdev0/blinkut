package middleware_test

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/blinkut/blinkut/pkg/auth"
	mw "github.com/blinkut/blinkut/pkg/middleware"
)

func TestMiddlewareAuthAndCorrelation(t *testing.T) {
	tokens, err := auth.NewTokenManager("test_middleware_jwt_secret_12345", time.Hour)
	if err != nil {
		t.Fatalf("NewTokenManager: %v", err)
	}
	custToken, _ := tokens.Issue("u1", "customer")
	adminToken, _ := tokens.Issue("a1", "admin")

	protected := mw.Correlation(mw.RequireJWT(tokens)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		claims, ok := auth.ClaimsFromContext(r.Context())
		if !ok || claims.UserID == "" {
			t.Fatal("expected claims in context")
		}
		w.WriteHeader(http.StatusOK)
	})))

	t.Run("missing bearer returns 401 and sets correlation headers", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/api/cart/reserve", nil)
		rec := httptest.NewRecorder()
		protected.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("status = %d, want 401", rec.Code)
		}
		if rec.Header().Get(mw.HeaderCorrelationID) == "" {
			t.Fatal("expected X-Correlation-ID header")
		}
	})

	t.Run("valid customer jwt passes", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/api/cart/reserve", nil)
		req.Header.Set("Authorization", "Bearer "+custToken)
		req.Header.Set(mw.HeaderCorrelationID, "cid-custom")
		rec := httptest.NewRecorder()
		protected.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK || rec.Header().Get(mw.HeaderCorrelationID) != "cid-custom" {
			t.Fatalf("status = %d cid = %s", rec.Code, rec.Header().Get(mw.HeaderCorrelationID))
		}
	})

	t.Run("admin middleware rejects customer and allows admin", func(t *testing.T) {
		adminOnly := mw.RequireJWT(tokens)(mw.RequireAdmin(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		})))

		req1 := httptest.NewRequest(http.MethodPost, "/api/admin/inventory/restock", nil)
		req1.Header.Set("Authorization", "Bearer "+custToken)
		rec1 := httptest.NewRecorder()
		adminOnly.ServeHTTP(rec1, req1)
		if rec1.Code != http.StatusForbidden {
			t.Fatalf("expected 403 for customer, got %d", rec1.Code)
		}

		req2 := httptest.NewRequest(http.MethodPost, "/api/admin/inventory/restock", nil)
		req2.Header.Set("Authorization", "Bearer "+adminToken)
		rec2 := httptest.NewRecorder()
		adminOnly.ServeHTTP(rec2, req2)
		if rec2.Code != http.StatusOK {
			t.Fatalf("expected 200 for admin, got %d", rec2.Code)
		}
	})

	t.Run("internal token middleware", func(t *testing.T) {
		internal := mw.RequireInternalToken("secret-int")(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		req := httptest.NewRequest(http.MethodPost, "/internal/eval/reset", nil)
		rec := httptest.NewRecorder()
		internal.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("expected 401 without internal token, got %d", rec.Code)
		}

		req2 := httptest.NewRequest(http.MethodPost, "/internal/eval/reset", nil)
		req2.Header.Set(mw.HeaderInternalToken, "secret-int")
		rec2 := httptest.NewRecorder()
		internal.ServeHTTP(rec2, req2)
		if rec2.Code != http.StatusOK {
			t.Fatalf("expected 200 with internal token, got %d", rec2.Code)
		}
	})
}
