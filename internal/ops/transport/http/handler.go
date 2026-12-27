// Package http exposes admin-only operational monitoring, reconciliation, and DLQ replay endpoints.
package http

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strconv"

	"github.com/blinkut/blinkut/internal/ops/analyzer"
	"github.com/blinkut/blinkut/internal/ops/application"
	"github.com/blinkut/blinkut/internal/ops/simulator"
	"github.com/blinkut/blinkut/pkg/auth"
	"github.com/blinkut/blinkut/pkg/cache"
	apperr "github.com/blinkut/blinkut/pkg/errors"
	mw "github.com/blinkut/blinkut/pkg/middleware"
	"github.com/blinkut/blinkut/pkg/telemetry"
	"github.com/go-chi/chi/v5"
)

// IncidentAnalyzer answers natural-language operational questions strictly from live telemetry.
type IncidentAnalyzer interface {
	Analyze(ctx context.Context, question, window string) (analyzer.IncidentReport, error)
}

// DrillSimulator runs flash-drop concurrency bursts and controlled DLQ replay drills.
type DrillSimulator interface {
	RunFlashDropBurst(ctx context.Context, in simulator.BurstRequest) (simulator.BurstResult, error)
	InjectDLQPoison(ctx context.Context, in simulator.DLQInjectRequest) (simulator.DLQInjectResult, error)
}

type routerConfig struct {
	analyzer  IncidentAnalyzer
	simulator DrillSimulator
	limiter   *cache.RateLimiter
}

// RouterOption configures optional dependencies on the Ops HTTP router.
type RouterOption func(*routerConfig)

// WithAnalyzer attaches a telemetry-grounded AI Ops analyzer to POST /api/admin/ops/analyze.
func WithAnalyzer(a IncidentAnalyzer) RouterOption {
	return func(cfg *routerConfig) {
		cfg.analyzer = a
	}
}

// WithSimulator attaches flash-drop concurrency burst and DLQ injection handlers.
func WithSimulator(sim DrillSimulator) RouterOption {
	return func(cfg *routerConfig) {
		cfg.simulator = sim
	}
}

// WithRateLimiter attaches Redis-backed rate limiting to admin control-plane mutations.
func WithRateLimiter(limiter *cache.RateLimiter) RouterOption {
	return func(cfg *routerConfig) {
		cfg.limiter = limiter
	}
}

// NewRouter builds the Chi HTTP handler for the Ops Control Plane API.
func NewRouter(
	svc *application.Service,
	tokens *auth.TokenManager,
	readyCheck func(context.Context) error,
	log *slog.Logger,
	opts ...RouterOption,
) http.Handler {
	var cfg routerConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	r := chi.NewRouter()
	r.Use(mw.Recoverer(log))
	r.Use(telemetry.HTTPMiddleware("ops"))
	r.Use(mw.Correlation)
	r.Use(mw.RequestLogger(log))

	r.Handle("/metrics", telemetry.MetricsHandler())
	r.Get("/health/live", func(w http.ResponseWriter, _ *http.Request) {
		apperr.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	r.Get("/health/ready", func(w http.ResponseWriter, req *http.Request) {
		if err := readyCheck(req.Context()); err != nil {
			apperr.WriteHTTP(w, apperr.ServiceUnavailable("NOT_READY", "Operations stores unavailable.", err))
			return
		}
		apperr.WriteJSON(w, http.StatusOK, map[string]string{"status": "ready"})
	})

	allowAdminAction := func(w http.ResponseWriter, req *http.Request, op string, rule cache.RateRule) bool {
		if cfg.limiter == nil || rule.Capacity <= 0 {
			return true
		}
		claims, _ := auth.ClaimsFromContext(req.Context())
		dec, err := cfg.limiter.Allow(req.Context(), cache.RateKeyUser(claims.UserID+":"+mw.ClientIP(req), op), rule)
		if err != nil && log != nil {
			log.Debug("ops_rate_limit_fallback", slog.String("op", op), slog.String("error", err.Error()))
		}
		if !dec.Allowed {
			apperr.WriteHTTP(w, apperr.TooManyRequests("OPS_RATE_LIMITED", "Too many operational mutations requested. Retry shortly.", dec.RetryAfterSeconds))
			return false
		}
		return true
	}

	r.Group(func(ar chi.Router) {
		ar.Use(mw.RequireJWT(tokens))
		ar.Use(mw.RequireAdmin)

		ar.Get("/api/admin/ops/overview", func(w http.ResponseWriter, req *http.Request) {
			ov, err := svc.Overview(req.Context())
			if err != nil {
				apperr.WriteHTTP(w, err)
				return
			}
			apperr.WriteJSON(w, http.StatusOK, ov)
		})

		ar.Post("/api/admin/ops/reconcile", func(w http.ResponseWriter, req *http.Request) {
			if !allowAdminAction(w, req, "ops_reconcile", cache.RateRule{Capacity: 15, RefillPerSec: 0.5, Cost: 1}) {
				return
			}
			rep, err := svc.Reconcile(req.Context())
			if err != nil {
				apperr.WriteHTTP(w, err)
				return
			}
			apperr.WriteJSON(w, http.StatusOK, rep)
		})

		ar.Get("/api/admin/ops/inventory", func(w http.ResponseWriter, req *http.Request) {
			storeID := req.URL.Query().Get("store_id")
			limit := parseQueryInt32(req, "limit", 50)
			rows, err := svc.ListStoreInventory(req.Context(), storeID, limit)
			if err != nil {
				apperr.WriteHTTP(w, err)
				return
			}
			apperr.WriteJSON(w, http.StatusOK, map[string]any{
				"store_id": storeID,
				"items":    rows,
			})
		})

		ar.Get("/api/admin/ops/restock-suggestions", func(w http.ResponseWriter, req *http.Request) {
			storeID := req.URL.Query().Get("store_id")
			windowMin := int(parseQueryInt32(req, "window_minutes", 60))
			limit := parseQueryInt32(req, "limit", 20)
			items, err := svc.RestockSuggestions(req.Context(), storeID, windowMin, limit)
			if err != nil {
				apperr.WriteHTTP(w, err)
				return
			}
			apperr.WriteJSON(w, http.StatusOK, map[string]any{
				"window_minutes": windowMin,
				"suggestions":    items,
			})
		})

		ar.Get("/api/admin/ops/dlq", func(w http.ResponseWriter, req *http.Request) {
			limit := int(parseQueryInt32(req, "limit", 20))
			items, err := svc.ListDLQ(req.Context(), limit)
			if err != nil {
				apperr.WriteHTTP(w, err)
				return
			}
			apperr.WriteJSON(w, http.StatusOK, map[string]any{"topics": items})
		})

		ar.Post("/api/admin/ops/dlq/replay", func(w http.ResponseWriter, req *http.Request) {
			if !allowAdminAction(w, req, "ops_dlq_replay", cache.RateRule{Capacity: 10, RefillPerSec: 0.25, Cost: 1}) {
				return
			}
			var in application.ReplayInput
			if err := json.NewDecoder(req.Body).Decode(&in); err != nil {
				apperr.WriteHTTP(w, apperr.BadRequest("INVALID_JSON", "Malformed JSON request body."))
				return
			}
			res, err := svc.ReplayDLQ(req.Context(), in)
			if err != nil {
				apperr.WriteHTTP(w, err)
				return
			}
			apperr.WriteJSON(w, http.StatusOK, res)
		})

		ar.Post("/api/admin/ops/analyze", func(w http.ResponseWriter, req *http.Request) {
			if cfg.analyzer == nil {
				apperr.WriteHTTP(w, apperr.ServiceUnavailable("ANALYZER_UNAVAILABLE", "Telemetry analyzer is not configured.", nil))
				return
			}
			var in struct {
				Question string `json:"question"`
				Window   string `json:"window"`
			}
			if err := json.NewDecoder(req.Body).Decode(&in); err != nil {
				apperr.WriteHTTP(w, apperr.BadRequest("INVALID_JSON", "Malformed JSON request body."))
				return
			}
			rep, err := cfg.analyzer.Analyze(req.Context(), in.Question, in.Window)
			if err != nil {
				apperr.WriteHTTP(w, err)
				return
			}
			apperr.WriteJSON(w, http.StatusOK, rep)
		})

		ar.Get("/api/admin/ops/notifications", func(w http.ResponseWriter, req *http.Request) {
			channel := req.URL.Query().Get("channel")
			status := req.URL.Query().Get("status")
			limit := parseQueryInt32(req, "limit", 25)
			feed, err := svc.ListNotifications(req.Context(), channel, status, limit)
			if err != nil {
				apperr.WriteHTTP(w, err)
				return
			}
			apperr.WriteJSON(w, http.StatusOK, feed)
		})

		ar.Post("/api/admin/ops/simulate/burst", func(w http.ResponseWriter, req *http.Request) {
			if cfg.simulator == nil {
				apperr.WriteHTTP(w, apperr.ServiceUnavailable("SIMULATOR_UNAVAILABLE", "Flash-drop simulator is not configured.", nil))
				return
			}
			if !allowAdminAction(w, req, "ops_sim_burst", cache.RateRule{Capacity: 6, RefillPerSec: 0.15, Cost: 1}) {
				return
			}
			var in simulator.BurstRequest
			if err := json.NewDecoder(req.Body).Decode(&in); err != nil {
				apperr.WriteHTTP(w, apperr.BadRequest("INVALID_JSON", "Malformed JSON request body."))
				return
			}
			res, err := cfg.simulator.RunFlashDropBurst(req.Context(), in)
			if err != nil {
				apperr.WriteHTTP(w, err)
				return
			}
			apperr.WriteJSON(w, http.StatusOK, res)
		})

		ar.Post("/api/admin/ops/simulate/dlq", func(w http.ResponseWriter, req *http.Request) {
			if cfg.simulator == nil {
				apperr.WriteHTTP(w, apperr.ServiceUnavailable("SIMULATOR_UNAVAILABLE", "DLQ simulator is not configured.", nil))
				return
			}
			if !allowAdminAction(w, req, "ops_sim_dlq", cache.RateRule{Capacity: 8, RefillPerSec: 0.25, Cost: 1}) {
				return
			}
			var in simulator.DLQInjectRequest
			if err := json.NewDecoder(req.Body).Decode(&in); err != nil {
				apperr.WriteHTTP(w, apperr.BadRequest("INVALID_JSON", "Malformed JSON request body."))
				return
			}
			res, err := cfg.simulator.InjectDLQPoison(req.Context(), in)
			if err != nil {
				apperr.WriteHTTP(w, err)
				return
			}
			apperr.WriteJSON(w, http.StatusCreated, res)
		})
	})

	return r
}

func parseQueryInt32(r *http.Request, key string, fallback int32) int32 {
	raw := r.URL.Query().Get(key)
	if raw == "" {
		return fallback
	}
	v, err := strconv.ParseInt(raw, 10, 32)
	if err != nil {
		return fallback
	}
	return int32(v)
}
