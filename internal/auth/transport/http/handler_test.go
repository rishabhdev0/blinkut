package http_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	authapp "github.com/blinkut/blinkut/internal/auth/application"
	"github.com/blinkut/blinkut/internal/auth/domain"
	authhttp "github.com/blinkut/blinkut/internal/auth/transport/http"
	"github.com/blinkut/blinkut/pkg/auth"
)

type stubAuthStore struct{}

func (stubAuthStore) CreateUser(_ context.Context, user domain.User) (domain.User, error) {
	return user, nil
}

func (stubAuthStore) GetUserByEmail(context.Context, string) (domain.User, error) {
	return domain.User{}, context.DeadlineExceeded
}

func (stubAuthStore) GetUserByID(context.Context, string) (domain.User, error) {
	return domain.User{}, context.DeadlineExceeded
}

func TestDemoCredentialsGating(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	tokens, err := auth.NewTokenManager("test_secret_1234567890", time.Hour)
	if err != nil {
		t.Fatalf("NewTokenManager: %v", err)
	}
	svc := authapp.NewAuthService(stubAuthStore{}, tokens)
	ready := func(context.Context) error { return nil }

	t.Run("disabled outside eval mode exposes zero secrets", func(t *testing.T) {
		router := authhttp.NewRouter(svc, nil, ready, log, authhttp.WithDemoCredentials(false, "ops@blinkut.local", "secret-pass"))
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/api/auth/demo-credentials", nil)
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
		var out map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if demo, _ := out["demo_mode"].(bool); demo {
			t.Fatalf("expected demo_mode=false when disabled, got %+v", out)
		}
		if _, leaked := out["password"]; leaked {
			t.Fatalf("expected password field absent when demo mode disabled, got %+v", out)
		}
	})

	t.Run("enabled in eval mode returns configured credentials with no-store cache", func(t *testing.T) {
		router := authhttp.NewRouter(svc, nil, ready, log, authhttp.WithDemoCredentials(true, "ops@blinkut.local", "blinkut-ops-dev"))
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/api/auth/demo-credentials", nil)
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
		if cc := rec.Header().Get("Cache-Control"); cc != "no-store" {
			t.Fatalf("Cache-Control = %q, want no-store", cc)
		}
		var out map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if demo, _ := out["demo_mode"].(bool); !demo {
			t.Fatalf("expected demo_mode=true, got %+v", out)
		}
		if out["email"] != "ops@blinkut.local" || out["password"] != "blinkut-ops-dev" {
			t.Fatalf("unexpected demo credentials payload: %+v", out)
		}
	})
}
