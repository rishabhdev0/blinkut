// Package http exposes Order checkout, order status, and HMAC-verified payment webhook endpoints.
package http

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/blinkut/blinkut/internal/order/application"
	"github.com/blinkut/blinkut/internal/order/payment"
	"github.com/blinkut/blinkut/pkg/auth"
	"github.com/blinkut/blinkut/pkg/cache"
	apperr "github.com/blinkut/blinkut/pkg/errors"
	"github.com/blinkut/blinkut/pkg/logger"
	mw "github.com/blinkut/blinkut/pkg/middleware"
	"github.com/blinkut/blinkut/pkg/resilience"
	"github.com/blinkut/blinkut/pkg/telemetry"
	"github.com/go-chi/chi/v5"
)

// RouterOption configures optional routes and load shedding on the Order Service router.
type RouterOption func(*routerConfig)

type routerConfig struct {
	internalToken string
	enableEval    bool
	limiter       *cache.RateLimiter
	checkoutRule  cache.RateRule
	bulkhead      *resilience.Bulkhead
}

// WithInternalEval mounts internal evaluation reset routes guarded by internalToken.
func WithInternalEval(internalToken string, enabled bool) RouterOption {
	return func(c *routerConfig) {
		c.internalToken = internalToken
		c.enableEval = enabled
	}
}

// WithProtection attaches per-user checkout throttling and concurrency load shedding.
func WithProtection(limiter *cache.RateLimiter, rule cache.RateRule, bulkhead *resilience.Bulkhead) RouterOption {
	return func(c *routerConfig) {
		c.limiter = limiter
		c.checkoutRule = rule
		c.bulkhead = bulkhead
	}
}

// NewRouter builds the Chi HTTP handler for Order Service.
func NewRouter(
	svc *application.CheckoutService,
	tokens *auth.TokenManager,
	webhookSecret string,
	webhookTolerance time.Duration,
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
	r.Use(telemetry.HTTPMiddleware("order"))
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

	r.Group(func(pr chi.Router) {
		pr.Use(mw.RequireJWT(tokens))

		pr.Post("/api/checkout", func(w http.ResponseWriter, req *http.Request) {
			claims, _ := auth.ClaimsFromContext(req.Context())
			idemKey := req.Header.Get("Idempotency-Key")
			var in application.CheckoutInput
			if err := json.NewDecoder(req.Body).Decode(&in); err != nil {
				apperr.WriteHTTP(w, apperr.BadRequest("INVALID_JSON", "Malformed JSON request body."))
				return
			}
			if cfg.limiter != nil && cfg.checkoutRule.Capacity > 0 {
				dec, rlErr := cfg.limiter.Allow(req.Context(), cache.RateKeyUser(claims.UserID, "checkout"), cfg.checkoutRule)
				if rlErr != nil && log != nil {
					log.Debug("checkout_rate_limit_fallback", slog.String("error", rlErr.Error()))
				}
				if !dec.Allowed {
					telemetry.RecordCheckoutStarted("rate_limited")
					apperr.WriteHTTP(w, apperr.TooManyRequests("RATE_LIMITED", "Too many checkout requests. Please retry shortly.", dec.RetryAfterSeconds))
					return
				}
			}
			if cfg.bulkhead != nil {
				rel, ok := cfg.bulkhead.Acquire(req.Context())
				if !ok {
					telemetry.RecordCheckoutStarted("shed")
					apperr.WriteHTTP(w, apperr.TooManyRequests("CHECKOUT_BUSY", "Checkout capacity saturated. Please retry.", 1))
					return
				}
				defer rel()
			}
			status, rawBody, err := svc.Checkout(req.Context(), claims.UserID, idemKey, in, logger.CorrelationID(req.Context()))
			if err != nil {
				var appErr *apperr.AppError
				if errors.As(err, &appErr) && appErr.HTTPStatus == http.StatusConflict {
					telemetry.RecordCheckoutStarted("conflict")
				} else {
					telemetry.RecordCheckoutStarted("error")
				}
				apperr.WriteHTTP(w, err)
				return
			}
			telemetry.RecordCheckoutStarted("ok")
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			_, _ = w.Write(rawBody)
		})

		pr.Get("/api/orders", func(w http.ResponseWriter, req *http.Request) {
			claims, _ := auth.ClaimsFromContext(req.Context())
			limit := int32(20)
			if rawLimit := req.URL.Query().Get("limit"); rawLimit != "" {
				if parsed, err := strconv.ParseInt(rawLimit, 10, 32); err == nil && parsed > 0 {
					limit = int32(parsed)
				}
			}
			orders, err := svc.ListOrders(req.Context(), claims.UserID, limit)
			if err != nil {
				apperr.WriteHTTP(w, err)
				return
			}
			apperr.WriteJSON(w, http.StatusOK, map[string]any{"orders": orders})
		})

		pr.Get("/api/orders/{id}", func(w http.ResponseWriter, req *http.Request) {
			claims, _ := auth.ClaimsFromContext(req.Context())
			order, err := svc.GetOrder(req.Context(), chi.URLParam(req, "id"), claims.UserID)
			if err != nil {
				apperr.WriteHTTP(w, err)
				return
			}
			apperr.WriteJSON(w, http.StatusOK, order)
		})
	})

	// Payment webhook uses HMAC X-Signature instead of user JWT.
	r.Post("/api/payments/webhook", func(w http.ResponseWriter, req *http.Request) {
		rawBody, err := io.ReadAll(io.LimitReader(req.Body, 1<<20))
		if err != nil {
			apperr.WriteHTTP(w, apperr.BadRequest("INVALID_BODY", "Unable to read webhook payload."))
			return
		}
		sigHeader := req.Header.Get("X-Signature")
		if err := payment.VerifySignature(webhookSecret, sigHeader, rawBody, time.Now().UTC(), webhookTolerance); err != nil {
			apperr.WriteHTTP(w, apperr.Unauthorized("INVALID_WEBHOOK_SIGNATURE", err.Error()))
			return
		}

		var in application.WebhookInput
		if err := json.Unmarshal(rawBody, &in); err != nil {
			apperr.WriteHTTP(w, apperr.BadRequest("INVALID_JSON", "Malformed webhook JSON payload."))
			return
		}
		if err := svc.HandlePaymentWebhook(req.Context(), rawBody, in, sigHeader, logger.CorrelationID(req.Context())); err != nil {
			apperr.WriteHTTP(w, err)
			return
		}
		apperr.WriteJSON(w, http.StatusOK, map[string]bool{"received": true})
	})

	if cfg.enableEval && cfg.internalToken != "" {
		r.Route("/internal", func(ir chi.Router) {
			ir.Use(mw.RequireInternalToken(cfg.internalToken))

			ir.Post("/eval/reset", func(w http.ResponseWriter, req *http.Request) {
				var in struct {
					StoreID   string `json:"store_id"`
					ProductID string `json:"product_id"`
				}
				if err := json.NewDecoder(req.Body).Decode(&in); err != nil {
					apperr.WriteHTTP(w, apperr.BadRequest("INVALID_JSON", "Malformed JSON request body."))
					return
				}
				if err := svc.ResetEvalOrders(req.Context(), in.StoreID, in.ProductID); err != nil {
					apperr.WriteHTTP(w, err)
					return
				}
				apperr.WriteJSON(w, http.StatusOK, map[string]bool{"reset": true})
			})
		})
	}

	return r
}
