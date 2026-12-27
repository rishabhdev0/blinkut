// Package http exposes Auth and gated Eval Setup endpoints over Chi.
package http

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"

	"github.com/blinkut/blinkut/internal/auth/application"
	evalapp "github.com/blinkut/blinkut/internal/evaluation/application"
	"github.com/blinkut/blinkut/pkg/cache"
	apperr "github.com/blinkut/blinkut/pkg/errors"
	mw "github.com/blinkut/blinkut/pkg/middleware"
	"github.com/blinkut/blinkut/pkg/telemetry"
	"github.com/go-chi/chi/v5"
)

// RouterOption configures optional rate limiting and gated demo metadata on Auth routes.
type RouterOption func(*routerConfig)

type routerConfig struct {
	limiter      *cache.RateLimiter
	demoEnabled  bool
	demoEmail    string
	demoPassword string
}

// WithRateLimiter attaches Redis-backed IP throttling to login, register, and guest endpoints.
func WithRateLimiter(limiter *cache.RateLimiter) RouterOption {
	return func(c *routerConfig) {
		c.limiter = limiter
	}
}

// WithDemoCredentials exposes operator demo credentials via GET /api/auth/demo-credentials only when enabled.
func WithDemoCredentials(enabled bool, email, password string) RouterOption {
	return func(c *routerConfig) {
		c.demoEnabled = enabled
		c.demoEmail = email
		c.demoPassword = password
	}
}

// NewRouter builds the HTTP handler for Auth Service and optional Eval Setup.
func NewRouter(
	authSvc *application.AuthService,
	evalSvc *evalapp.SetupService,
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
	r.Use(telemetry.HTTPMiddleware("auth"))
	r.Use(mw.Correlation)
	r.Use(mw.RequestLogger(log))

	r.Handle("/metrics", telemetry.MetricsHandler())
	r.Get("/health/live", func(w http.ResponseWriter, _ *http.Request) {
		apperr.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	r.Get("/health/ready", func(w http.ResponseWriter, req *http.Request) {
		if err := readyCheck(req.Context()); err != nil {
			apperr.WriteHTTP(w, apperr.ServiceUnavailable("NOT_READY", "Database unavailable.", err))
			return
		}
		apperr.WriteJSON(w, http.StatusOK, map[string]string{"status": "ready"})
	})

	allowAuthIP := func(w http.ResponseWriter, req *http.Request, op string, rule cache.RateRule) bool {
		if cfg.limiter == nil || rule.Capacity <= 0 {
			return true
		}
		dec, err := cfg.limiter.Allow(req.Context(), cache.RateKeyIP(mw.ClientIP(req), op), rule)
		if err != nil && log != nil {
			log.Debug("auth_rate_limit_fallback", slog.String("op", op), slog.String("error", err.Error()))
		}
		if !dec.Allowed {
			apperr.WriteHTTP(w, apperr.TooManyRequests("AUTH_RATE_LIMITED", "Too many authentication requests. Retry shortly.", dec.RetryAfterSeconds))
			return false
		}
		return true
	}

	r.Post("/api/auth/register", func(w http.ResponseWriter, req *http.Request) {
		if !allowAuthIP(w, req, "register", cache.RateRule{Capacity: 6, RefillPerSec: 0.1, Cost: 1}) {
			return
		}
		var in application.RegisterInput
		if err := json.NewDecoder(req.Body).Decode(&in); err != nil {
			apperr.WriteHTTP(w, apperr.BadRequest("INVALID_JSON", "Malformed JSON request body."))
			return
		}
		res, err := authSvc.Register(req.Context(), in)
		if err != nil {
			apperr.WriteHTTP(w, err)
			return
		}
		apperr.WriteJSON(w, http.StatusCreated, res)
	})

	r.Post("/api/auth/login", func(w http.ResponseWriter, req *http.Request) {
		if !allowAuthIP(w, req, "login", cache.RateRule{Capacity: 15, RefillPerSec: 0.25, Cost: 1}) {
			return
		}
		var in application.LoginInput
		if err := json.NewDecoder(req.Body).Decode(&in); err != nil {
			apperr.WriteHTTP(w, apperr.BadRequest("INVALID_JSON", "Malformed JSON request body."))
			return
		}
		res, err := authSvc.Login(req.Context(), in)
		if err != nil {
			apperr.WriteHTTP(w, err)
			return
		}
		apperr.WriteJSON(w, http.StatusOK, res)
	})

	r.Post("/api/auth/guest", func(w http.ResponseWriter, req *http.Request) {
		if !allowAuthIP(w, req, "guest", cache.RateRule{Capacity: 20, RefillPerSec: 1.0, Cost: 1}) {
			return
		}
		var in struct {
			Name string `json:"name"`
		}
		_ = json.NewDecoder(req.Body).Decode(&in)
		res, err := authSvc.GuestSession(req.Context(), in.Name)
		if err != nil {
			apperr.WriteHTTP(w, err)
			return
		}
		apperr.WriteJSON(w, http.StatusCreated, res)
	})

	r.Get("/api/auth/demo-credentials", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Pragma", "no-cache")
		if !cfg.demoEnabled || cfg.demoEmail == "" || cfg.demoPassword == "" {
			apperr.WriteJSON(w, http.StatusOK, map[string]any{
				"demo_mode": false,
			})
			return
		}
		apperr.WriteJSON(w, http.StatusOK, map[string]any{
			"demo_mode": true,
			"email":     cfg.demoEmail,
			"password":  cfg.demoPassword,
			"role":      "admin",
			"limits": map[string]int{
				"login_rate_per_min": 15,
				"max_burst_requests": 200,
				"max_restock_delta":  10000,
			},
			"note": "Evaluation demo mode active. Mutations are capped and rate-limited.",
		})
	})

	if evalSvc != nil {
		r.Post("/api/eval/setup", func(w http.ResponseWriter, req *http.Request) {
			var in evalapp.SetupInput
			if err := json.NewDecoder(req.Body).Decode(&in); err != nil {
				apperr.WriteHTTP(w, apperr.BadRequest("INVALID_JSON", "Malformed JSON request body."))
				return
			}
			res, err := evalSvc.Setup(req.Context(), in)
			if err != nil {
				apperr.WriteHTTP(w, err)
				return
			}
			apperr.WriteJSON(w, http.StatusOK, res)
		})
	}

	return r
}
