// Package http exposes Inventory reservation endpoints and internal saga endpoints.
package http

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"sort"
	"strconv"
	"strings"

	"github.com/blinkut/blinkut/internal/inventory/application"
	"github.com/blinkut/blinkut/pkg/auth"
	"github.com/blinkut/blinkut/pkg/cache"
	apperr "github.com/blinkut/blinkut/pkg/errors"
	"github.com/blinkut/blinkut/pkg/logger"
	mw "github.com/blinkut/blinkut/pkg/middleware"
	"github.com/blinkut/blinkut/pkg/telemetry"
	"github.com/go-chi/chi/v5"
)

// RouterOption configures optional high-traffic protection on Inventory routes.
type RouterOption func(*routerConfig)

type routerConfig struct {
	limiter     *cache.RateLimiter
	reserveRule cache.RateRule
	waitingRoom *cache.WaitingRoom
}

// WithProtection attaches per-user token-bucket throttling and flash waiting-room admission control.
func WithProtection(limiter *cache.RateLimiter, rule cache.RateRule, waitingRoom *cache.WaitingRoom) RouterOption {
	return func(c *routerConfig) {
		c.limiter = limiter
		c.reserveRule = rule
		c.waitingRoom = waitingRoom
	}
}

// NewRouter builds the Chi HTTP handler for Inventory Service.
func NewRouter(
	svc *application.Service,
	tokens *auth.TokenManager,
	internalToken string,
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
	r.Use(telemetry.HTTPMiddleware("inventory"))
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

		pr.Post("/api/cart/reserve", func(w http.ResponseWriter, req *http.Request) {
			claims, _ := auth.ClaimsFromContext(req.Context())
			var in struct {
				StoreID   string `json:"store_id"`
				ProductID string `json:"product_id"`
				Qty       int64  `json:"qty"`
				Items     []struct {
					ProductID string `json:"product_id"`
					Qty       int64  `json:"qty"`
				} `json:"items"`
			}
			if err := json.NewDecoder(req.Body).Decode(&in); err != nil {
				apperr.WriteHTTP(w, apperr.BadRequest("INVALID_JSON", "Malformed JSON request body."))
				return
			}

			var items []application.ReserveItem
			if len(in.Items) > 0 {
				items = make([]application.ReserveItem, 0, len(in.Items))
				for _, it := range in.Items {
					items = append(items, application.ReserveItem{
						ProductID: strings.TrimSpace(it.ProductID),
						Quantity:  it.Qty,
					})
				}
			} else {
				items = []application.ReserveItem{{
					ProductID: strings.TrimSpace(in.ProductID),
					Quantity:  in.Qty,
				}}
			}

			if cfg.limiter != nil && cfg.reserveRule.Capacity > 0 {
				dec, rlErr := cfg.limiter.Allow(req.Context(), cache.RateKeyUser(claims.UserID, "reserve"), cfg.reserveRule)
				if rlErr != nil && log != nil {
					log.Debug("inventory_rate_limit_fallback", slog.String("error", rlErr.Error()))
				}
				if !dec.Allowed {
					telemetry.RecordReservationAttempt("rate_limited")
					apperr.WriteHTTP(w, apperr.TooManyRequests("RATE_LIMITED", "Too many reservation requests. Please retry shortly.", dec.RetryAfterSeconds))
					return
				}
			}

			var releases []func()
			releaseAll := func() {
				for i := len(releases) - 1; i >= 0; i-- {
					releases[i]()
				}
			}
			defer releaseAll()

			if cfg.waitingRoom != nil {
				storeID := strings.TrimSpace(in.StoreID)
				distinct := make(map[string]struct{}, len(items))
				skuIDs := make([]string, 0, len(items))
				for _, it := range items {
					if it.ProductID == "" {
						continue
					}
					if _, seen := distinct[it.ProductID]; !seen {
						distinct[it.ProductID] = struct{}{}
						skuIDs = append(skuIDs, it.ProductID)
					}
				}
				sort.Strings(skuIDs)

				for _, pid := range skuIDs {
					ticket, relFn, wrErr := cfg.waitingRoom.Enter(req.Context(), storeID, pid, claims.UserID)
					if wrErr != nil && log != nil {
						log.Debug("waiting_room_fallback", slog.String("error", wrErr.Error()))
					}
					if !ticket.Admitted {
						telemetry.RecordReservationAttempt("waiting_room")
						retryAfter := ticket.RetryAfterSeconds
						if retryAfter < 1 {
							retryAfter = 1
						}
						w.Header().Set("Retry-After", strconv.Itoa(retryAfter))
						apperr.WriteJSON(w, http.StatusTooManyRequests, map[string]any{
							"code":                "WAITING_ROOM_ACTIVE",
							"message":             "Flash drop queue active. Retry after backoff.",
							"queue_position":      ticket.QueuePosition,
							"queue_depth":         ticket.QueueDepth,
							"active_inflight":     ticket.ActiveInflight,
							"retry_after_seconds": retryAfter,
						})
						return
					}
					if relFn != nil {
						releases = append(releases, relFn)
					}
				}
			}

			res, _, err := svc.ReserveBasket(req.Context(), claims.UserID, in.StoreID, items, logger.CorrelationID(req.Context()), req.Header.Get("Idempotency-Key"))
			if err != nil {
				var appErr *apperr.AppError
				if errors.As(err, &appErr) && appErr.HTTPStatus == http.StatusConflict {
					telemetry.RecordReservationAttempt("conflict")
				} else {
					telemetry.RecordReservationAttempt("error")
				}
				apperr.WriteHTTP(w, err)
				return
			}
			telemetry.RecordReservationAttempt("ok")
			apperr.WriteJSON(w, http.StatusCreated, map[string]any{
				"reservation_id": res.ID,
				"store_id":       res.StoreID,
				"qty":            res.Quantity,
				"status":         res.Status,
				"expires_at":     res.ExpiresAt,
				"items":          res.Items,
			})
		})

		pr.Get("/api/cart/waiting-room", func(w http.ResponseWriter, req *http.Request) {
			claims, _ := auth.ClaimsFromContext(req.Context())
			storeID := strings.TrimSpace(req.URL.Query().Get("store_id"))
			productID := strings.TrimSpace(req.URL.Query().Get("product_id"))
			if storeID == "" || productID == "" {
				apperr.WriteHTTP(w, apperr.BadRequest("INVALID_INPUT", "store_id and product_id query params are required."))
				return
			}
			if cfg.waitingRoom == nil {
				apperr.WriteJSON(w, http.StatusOK, cache.AdmissionTicket{Admitted: true})
				return
			}
			ticket, err := cfg.waitingRoom.Status(req.Context(), storeID, productID, claims.UserID)
			if err != nil {
				apperr.WriteJSON(w, http.StatusOK, cache.AdmissionTicket{Admitted: true})
				return
			}
			apperr.WriteJSON(w, http.StatusOK, ticket)
		})

		pr.Get("/api/cart/reservations/{id}", func(w http.ResponseWriter, req *http.Request) {
			claims, _ := auth.ClaimsFromContext(req.Context())
			res, err := svc.GetReservation(req.Context(), chi.URLParam(req, "id"), claims.UserID)
			if err != nil {
				apperr.WriteHTTP(w, err)
				return
			}
			apperr.WriteJSON(w, http.StatusOK, res)
		})

		pr.Delete("/api/cart/reservations/{id}", func(w http.ResponseWriter, req *http.Request) {
			claims, _ := auth.ClaimsFromContext(req.Context())
			res, _, err := svc.ReleaseReservation(req.Context(), chi.URLParam(req, "id"), claims.UserID, logger.CorrelationID(req.Context()))
			if err != nil {
				apperr.WriteHTTP(w, err)
				return
			}
			apperr.WriteJSON(w, http.StatusOK, res)
		})

		pr.Group(func(ar chi.Router) {
			ar.Use(mw.RequireAdmin)

			ar.Post("/api/admin/inventory/restock", func(w http.ResponseWriter, req *http.Request) {
				var in struct {
					StoreID   string `json:"store_id"`
					ProductID string `json:"product_id"`
					Qty       int64  `json:"qty"`
				}
				if err := json.NewDecoder(req.Body).Decode(&in); err != nil {
					apperr.WriteHTTP(w, apperr.BadRequest("INVALID_JSON", "Malformed JSON request body."))
					return
				}
				inv, err := svc.Restock(req.Context(), in.StoreID, in.ProductID, in.Qty, logger.CorrelationID(req.Context()))
				if err != nil {
					apperr.WriteHTTP(w, err)
					return
				}
				apperr.WriteJSON(w, http.StatusOK, inv)
			})
		})
	})

	r.Route("/internal", func(ir chi.Router) {
		ir.Use(mw.RequireInternalToken(internalToken))

		ir.Post("/reservations/{id}/claim", func(w http.ResponseWriter, req *http.Request) {
			var in struct {
				UserID  string `json:"user_id"`
				OrderID string `json:"order_id"`
			}
			if err := json.NewDecoder(req.Body).Decode(&in); err != nil {
				apperr.WriteHTTP(w, apperr.BadRequest("INVALID_JSON", "Malformed JSON request body."))
				return
			}
			res, err := svc.ClaimForCommit(req.Context(), chi.URLParam(req, "id"), in.UserID, in.OrderID)
			if err != nil {
				apperr.WriteHTTP(w, err)
				return
			}
			apperr.WriteJSON(w, http.StatusOK, res)
		})

		ir.Post("/reservations/{id}/confirm", func(w http.ResponseWriter, req *http.Request) {
			var in struct {
				OrderID string `json:"order_id"`
			}
			if err := json.NewDecoder(req.Body).Decode(&in); err != nil {
				apperr.WriteHTTP(w, apperr.BadRequest("INVALID_JSON", "Malformed JSON request body."))
				return
			}
			res, _, err := svc.ConfirmReservation(req.Context(), chi.URLParam(req, "id"), in.OrderID, logger.CorrelationID(req.Context()))
			if err != nil {
				apperr.WriteHTTP(w, err)
				return
			}
			apperr.WriteJSON(w, http.StatusOK, res)
		})

		ir.Post("/reservations/{id}/release", func(w http.ResponseWriter, req *http.Request) {
			res, _, err := svc.ReleaseReservation(req.Context(), chi.URLParam(req, "id"), "", logger.CorrelationID(req.Context()))
			if err != nil {
				apperr.WriteHTTP(w, err)
				return
			}
			apperr.WriteJSON(w, http.StatusOK, res)
		})

		ir.Post("/eval/reset", func(w http.ResponseWriter, req *http.Request) {
			var in struct {
				StoreID   string `json:"store_id"`
				ProductID string `json:"product_id"`
				Stock     int64  `json:"stock"`
			}
			if err := json.NewDecoder(req.Body).Decode(&in); err != nil {
				apperr.WriteHTTP(w, apperr.BadRequest("INVALID_JSON", "Malformed JSON request body."))
				return
			}
			inv, err := svc.ResetEvalStock(req.Context(), in.StoreID, in.ProductID, in.Stock, logger.CorrelationID(req.Context()))
			if err != nil {
				apperr.WriteHTTP(w, err)
				return
			}
			if cfg.waitingRoom != nil {
				_ = cfg.waitingRoom.Clear(req.Context(), strings.TrimSpace(in.StoreID), strings.TrimSpace(in.ProductID))
			}
			apperr.WriteJSON(w, http.StatusOK, inv)
		})

		ir.Get("/invariants", func(w http.ResponseWriter, req *http.Request) {
			violations, err := svc.ListInvariantViolations(req.Context())
			if err != nil {
				apperr.WriteHTTP(w, err)
				return
			}
			apperr.WriteJSON(w, http.StatusOK, map[string]any{
				"violations": violations,
				"count":      len(violations),
			})
		})
	})

	return r
}
