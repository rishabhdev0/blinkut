package errors_test

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	apperr "github.com/blinkut/blinkut/pkg/errors"
)

func TestWriteHTTP(t *testing.T) {
	t.Run("429 includes Retry-After integer header", func(t *testing.T) {
		rec := httptest.NewRecorder()
		apperr.WriteHTTP(rec, apperr.TooManyRequests("RATE_LIMITED", "slow down", 3))
		if rec.Code != http.StatusTooManyRequests {
			t.Fatalf("code = %d, want 429", rec.Code)
		}
		if rec.Header().Get("Retry-After") != "3" {
			t.Fatalf("Retry-After = %q, want 3", rec.Header().Get("Retry-After"))
		}
	})

	t.Run("untyped error hides internal details", func(t *testing.T) {
		rec := httptest.NewRecorder()
		apperr.WriteHTTP(rec, errors.New("secret postgres password leaked"))
		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("code = %d, want 500", rec.Code)
		}
		if strings.Contains(rec.Body.String(), "secret") {
			t.Fatalf("internal error leaked into HTTP body: %s", rec.Body.String())
		}
	})
}
