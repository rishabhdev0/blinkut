// Package http exposes Catalog CQRS endpoints and internal seeding routes.
package http

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/blinkut/blinkut/internal/catalog/application"
	"github.com/blinkut/blinkut/pkg/cache"
	apperr "github.com/blinkut/blinkut/pkg/errors"
	mw "github.com/blinkut/blinkut/pkg/middleware"
	"github.com/blinkut/blinkut/pkg/telemetry"
	"github.com/go-chi/chi/v5"
)

// RouterOption configures optional high-traffic protection on Catalog routes.
type RouterOption func(*routerConfig)

type routerConfig struct {
	limiter      *cache.RateLimiter
	catalogRule  cache.RateRule
	dropStartsAt *time.Time
}

// WithRateLimit enforces per-caller token-bucket throttling on public catalog read routes.
func WithRateLimit(limiter *cache.RateLimiter, rule cache.RateRule) RouterOption {
	return func(c *routerConfig) {
		c.limiter = limiter
		c.catalogRule = rule
	}
}

// WithDropStartsAt publishes a festival drop start timestamp for storefront countdown banners.
func WithDropStartsAt(ts time.Time) RouterOption {
	return func(c *routerConfig) {
		if !ts.IsZero() {
			t := ts.UTC()
			c.dropStartsAt = &t
		}
	}
}

// NewRouter builds the Chi HTTP handler for Catalog Service.
func NewRouter(
	svc *application.CatalogService,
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
	r.Use(telemetry.HTTPMiddleware("catalog"))
	r.Use(mw.Correlation)
	r.Use(mw.RequestLogger(log))

	r.Handle("/metrics", telemetry.MetricsHandler())
	registerDocsRoutes(r)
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
		if cfg.limiter != nil && cfg.catalogRule.Capacity > 0 {
			pr.Use(catalogRateMiddleware(cfg.limiter, cfg.catalogRule, log))
		}

		pr.Get("/api/stores", func(w http.ResponseWriter, req *http.Request) {
			limit := parseQueryInt32(req, "limit", 50)
			offset := parseQueryInt32(req, "offset", 0)
			stores, err := svc.ListStores(req.Context(), limit, offset)
			if err != nil {
				apperr.WriteHTTP(w, err)
				return
			}
			apperr.WriteJSON(w, http.StatusOK, map[string]any{"stores": stores})
		})

		pr.Get("/api/stores/nearest-available", func(w http.ResponseWriter, req *http.Request) {
			storeID := req.URL.Query().Get("store_id")
			productID := req.URL.Query().Get("product_id")
			qty := int64(parseQueryInt32(req, "qty", 1))
			limit := parseQueryInt32(req, "limit", 5)

			var latPtr, lngPtr *float64
			if rawLat, rawLng := req.URL.Query().Get("lat"), req.URL.Query().Get("lng"); rawLat != "" && rawLng != "" {
				latVal, errLat := strconv.ParseFloat(rawLat, 64)
				lngVal, errLng := strconv.ParseFloat(rawLng, 64)
				if errLat == nil && errLng == nil {
					latPtr = &latVal
					lngPtr = &lngVal
				}
			}

			matches, err := svc.NearestAvailableStores(req.Context(), storeID, productID, qty, latPtr, lngPtr, limit)
			if err != nil {
				apperr.WriteHTTP(w, err)
				return
			}
			apperr.WriteJSON(w, http.StatusOK, map[string]any{
				"origin_store_id": storeID,
				"product_id":      productID,
				"qty":             qty,
				"matches":         matches,
			})
		})

		pr.Get("/api/stores/{storeId}/products", func(w http.ResponseWriter, req *http.Request) {
			storeID := chi.URLParam(req, "storeId")
			limit := parseQueryInt32(req, "limit", 100)
			offset := parseQueryInt32(req, "offset", 0)
			products, err := svc.ListStoreProducts(req.Context(), storeID, limit, offset)
			if err != nil {
				apperr.WriteHTTP(w, err)
				return
			}
			payload := map[string]any{
				"store_id": storeID,
				"products": products,
			}
			if cfg.dropStartsAt != nil {
				payload["drop_starts_at"] = cfg.dropStartsAt.Format(time.RFC3339)
			}
			apperr.WriteJSON(w, http.StatusOK, payload)
		})
	})

	r.Get("/api/stores/{storeId}/events", func(w http.ResponseWriter, req *http.Request) {
		storeID := chi.URLParam(req, "storeId")
		products, err := svc.ListStoreProducts(req.Context(), storeID, 100, 0)
		if err != nil {
			apperr.WriteHTTP(w, err)
			return
		}

		flusher, ok := w.(http.Flusher)
		if !ok {
			apperr.WriteHTTP(w, apperr.Internal(fmt.Errorf("streaming unsupported")))
			return
		}
		// Disable Go http.Server WriteTimeout solely on long-lived SSE stream responses.
		_ = http.NewResponseController(w).SetWriteDeadline(time.Time{})

		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")
		w.Header().Set("X-Accel-Buffering", "no")
		w.WriteHeader(http.StatusOK)

		writeSSE(w, flusher, "snapshot", map[string]any{
			"store_id": storeID,
			"products": products,
		})

		updates, cleanup, subErr := svc.SubscribeStoreUpdates(req.Context(), storeID)
		if cleanup != nil {
			defer cleanup()
		}
		pollInterval := 15 * time.Second
		if subErr != nil || updates == nil {
			pollInterval = 4 * time.Second
		}
		ticker := time.NewTicker(pollInterval)
		defer ticker.Stop()

		for {
			select {
			case <-req.Context().Done():
				return
			case _, active := <-updates:
				if !active {
					updates = nil
					continue
				}
				fresh, fetchErr := svc.ListStoreProducts(req.Context(), storeID, 100, 0)
				if fetchErr == nil {
					writeSSE(w, flusher, "stock_update", map[string]any{
						"store_id": storeID,
						"products": fresh,
					})
				}
			case <-ticker.C:
				if updates == nil {
					fresh, fetchErr := svc.ListStoreProducts(req.Context(), storeID, 100, 0)
					if fetchErr == nil {
						writeSSE(w, flusher, "stock_update", map[string]any{
							"store_id": storeID,
							"products": fresh,
						})
					}
				} else {
					_, _ = fmt.Fprint(w, ": ping\n\n")
					flusher.Flush()
				}
			}
		}
	})

	r.Route("/internal", func(ir chi.Router) {
		ir.Use(mw.RequireInternalToken(internalToken))

		ir.Get("/stores/{storeId}/products/{productId}", func(w http.ResponseWriter, req *http.Request) {
			storeID := chi.URLParam(req, "storeId")
			productID := chi.URLParam(req, "productId")
			item, err := svc.GetStoreProduct(req.Context(), storeID, productID)
			if err != nil {
				apperr.WriteHTTP(w, err)
				return
			}
			apperr.WriteJSON(w, http.StatusOK, item)
		})

		ir.Post("/eval/seed", func(w http.ResponseWriter, req *http.Request) {
			var in struct {
				StoreID      string `json:"store_id"`
				ProductID    string `json:"product_id"`
				Stock        int64  `json:"stock"`
				StockVersion int64  `json:"stock_version"`
			}
			if err := json.NewDecoder(req.Body).Decode(&in); err != nil {
				apperr.WriteHTTP(w, apperr.BadRequest("INVALID_JSON", "Malformed JSON request body."))
				return
			}
			if err := svc.SeedEvalPair(req.Context(), in.StoreID, in.ProductID, in.Stock, in.StockVersion); err != nil {
				apperr.WriteHTTP(w, err)
				return
			}
			apperr.WriteJSON(w, http.StatusOK, map[string]string{"status": "seeded"})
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

func writeSSE(w http.ResponseWriter, flusher http.Flusher, eventName string, payload any) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return
	}
	_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", eventName, raw)
	flusher.Flush()
}

func catalogRateMiddleware(limiter *cache.RateLimiter, rule cache.RateRule, log *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			key := cache.RateKeyIP(mw.ClientIP(r), "catalog")
			dec, err := limiter.Allow(r.Context(), key, rule)
			if err != nil && log != nil {
				log.Debug("catalog_rate_limit_fallback", slog.String("error", err.Error()))
			}
			if !dec.Allowed {
				apperr.WriteHTTP(w, apperr.TooManyRequests("CATALOG_RATE_LIMITED", "Too many catalog requests.", dec.RetryAfterSeconds))
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}
