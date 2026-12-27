// Package middleware provides HTTP correlation, logging, auth, and timeout middlewares.
package middleware

import (
	"crypto/subtle"
	"log/slog"
	"net"
	"net/http"
	"runtime/debug"
	"strings"
	"time"

	"github.com/blinkut/blinkut/pkg/auth"
	apperr "github.com/blinkut/blinkut/pkg/errors"
	"github.com/blinkut/blinkut/pkg/logger"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel/trace"
)

const (
	HeaderCorrelationID = "X-Correlation-ID"
	HeaderTraceID       = "X-Trace-ID"
	HeaderInternalToken = "X-Internal-Token"
)

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

// Flush delegates streaming flushes to the underlying ResponseWriter for SSE handlers.
func (r *statusRecorder) Flush() {
	if fl, ok := r.ResponseWriter.(http.Flusher); ok {
		fl.Flush()
	}
}

// Unwrap exposes the underlying ResponseWriter to http.ResponseController.
func (r *statusRecorder) Unwrap() http.ResponseWriter {
	return r.ResponseWriter
}

// Correlation propagates or generates X-Correlation-ID and links OTel trace_id when active.
func Correlation(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cid := strings.TrimSpace(r.Header.Get(HeaderCorrelationID))
		if cid == "" {
			cid = "req_" + uuid.NewString()
		}
		tid := ""
		if sc := trace.SpanContextFromContext(r.Context()); sc.IsValid() {
			tid = sc.TraceID().String()
		}
		if tid == "" {
			tid = strings.TrimSpace(r.Header.Get(HeaderTraceID))
		}
		if tid == "" {
			tid = uuid.NewString()
		}
		w.Header().Set(HeaderCorrelationID, cid)
		w.Header().Set(HeaderTraceID, tid)
		ctx := logger.WithCorrelation(r.Context(), cid, tid)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// RequestLogger writes structured access logs without exposing secrets or auth headers.
func RequestLogger(log *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
			next.ServeHTTP(rec, r)

			level := slog.LevelInfo
			if rec.status >= 500 {
				level = slog.LevelError
			} else if rec.status >= 400 {
				level = slog.LevelWarn
			}
			logger.FromContext(r.Context(), log).Log(
				r.Context(),
				level,
				"http_request",
				slog.String("method", r.Method),
				slog.String("path", r.URL.Path),
				slog.Int("status", rec.status),
				slog.Int64("duration_ms", time.Since(start).Milliseconds()),
			)
		})
	}
}

// Recoverer catches handler panics and returns a 500 JSON error.
func Recoverer(log *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer func() {
				if rec := recover(); rec != nil {
					logger.FromContext(r.Context(), log).Error(
						"http_panic_recovered",
						slog.Any("panic", rec),
						slog.String("stack", string(debug.Stack())),
					)
					apperr.WriteHTTP(w, apperr.Internal(nil))
				}
			}()
			next.ServeHTTP(w, r)
		})
	}
}

// RequireJWT validates the Bearer JWT header and attaches Claims to context.
func RequireJWT(tokens *auth.TokenManager) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			authz := strings.TrimSpace(r.Header.Get("Authorization"))
			const prefix = "Bearer "
			if !strings.HasPrefix(authz, prefix) {
				apperr.WriteHTTP(w, apperr.Unauthorized("UNAUTHORIZED", "Missing Bearer token."))
				return
			}
			token := strings.TrimSpace(strings.TrimPrefix(authz, prefix))
			claims, err := tokens.Verify(token)
			if err != nil {
				apperr.WriteHTTP(w, apperr.Unauthorized("INVALID_TOKEN", "Invalid or expired token."))
				return
			}
			ctx := auth.WithClaims(r.Context(), claims)
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

// RequireAdmin ensures verified JWT claims carry the "admin" role.
func RequireAdmin(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		claims, ok := auth.ClaimsFromContext(r.Context())
		if !ok || claims.Role != "admin" {
			apperr.WriteHTTP(w, apperr.Forbidden("FORBIDDEN", "Admin role required."))
			return
		}
		next.ServeHTTP(w, r)
	})
}

// RequireInternalToken guards service-to-service endpoints with a constant-time token check.
func RequireInternalToken(expected string) func(http.Handler) http.Handler {
	expectedBytes := []byte(expected)
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			provided := []byte(r.Header.Get(HeaderInternalToken))
			if len(expectedBytes) == 0 || subtle.ConstantTimeCompare(provided, expectedBytes) != 1 {
				apperr.WriteHTTP(w, apperr.Unauthorized("INVALID_INTERNAL_TOKEN", "Invalid internal service token."))
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

// ClientIP extracts the caller IP from X-Real-IP, X-Forwarded-For, or RemoteAddr.
func ClientIP(r *http.Request) string {
	if realIP := strings.TrimSpace(r.Header.Get("X-Real-IP")); realIP != "" {
		return realIP
	}
	if xff := strings.TrimSpace(r.Header.Get("X-Forwarded-For")); xff != "" {
		first, _, _ := strings.Cut(xff, ",")
		if trimmed := strings.TrimSpace(first); trimmed != "" {
			return trimmed
		}
	}
	host, _, err := net.SplitHostPort(strings.TrimSpace(r.RemoteAddr))
	if err == nil && host != "" {
		return host
	}
	return strings.TrimSpace(r.RemoteAddr)
}
