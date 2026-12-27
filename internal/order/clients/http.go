// Package clients provides internal HTTP clients used by Order Service to invoke Inventory and Catalog.
package clients

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/blinkut/blinkut/internal/order/application"
	apperr "github.com/blinkut/blinkut/pkg/errors"
	"github.com/blinkut/blinkut/pkg/logger"
	mw "github.com/blinkut/blinkut/pkg/middleware"
	"github.com/blinkut/blinkut/pkg/resilience"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

func newPooledHTTPClient() *http.Client {
	return &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        256,
			MaxIdleConnsPerHost: 128,
			IdleConnTimeout:     60 * time.Second,
		},
	}
}

func isInfraFailure(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) {
		return false
	}
	var appErr *apperr.AppError
	if errors.As(err, &appErr) {
		return appErr.HTTPStatus >= 500
	}
	return true
}

func newDependencyBreaker(name string) *resilience.CircuitBreaker {
	return resilience.NewCircuitBreaker(resilience.BreakerConfig{
		Name:              name,
		FailureThreshold:  5,
		OpenTimeout:       5 * time.Second,
		HalfOpenMaxProbes: 1,
		ShouldTrip:        isInfraFailure,
	})
}

// InventoryClient invokes Inventory Service internal endpoints.
type InventoryClient struct {
	baseURL       string
	internalToken string
	httpClient    *http.Client
	breaker       *resilience.CircuitBreaker
}

// NewInventoryClient constructs an InventoryClient.
func NewInventoryClient(baseURL, internalToken string) *InventoryClient {
	return &InventoryClient{
		baseURL:       strings.TrimRight(baseURL, "/"),
		internalToken: internalToken,
		httpClient:    newPooledHTTPClient(),
		breaker:       newDependencyBreaker("inventory-http"),
	}
}

// ClaimForCommit marks reservationID as COMMITTING for orderID.
func (c *InventoryClient) ClaimForCommit(ctx context.Context, reservationID, userID, orderID string) (application.ClaimedReservation, error) {
	body, err := json.Marshal(map[string]string{
		"user_id":  userID,
		"order_id": orderID,
	})
	if err != nil {
		return application.ClaimedReservation{}, fmt.Errorf("marshal claim: %w", err)
	}

	var out application.ClaimedReservation
	err = c.execute(ctx, "INVENTORY_UNAVAILABLE", func(execCtx context.Context) error {
		req, err := http.NewRequestWithContext(execCtx, http.MethodPost, fmt.Sprintf("%s/internal/reservations/%s/claim", c.baseURL, reservationID), bytes.NewReader(body))
		if err != nil {
			return fmt.Errorf("build claim request: %w", err)
		}
		attachHeaders(execCtx, req, c.internalToken)

		resp, err := c.httpClient.Do(req)
		if err != nil {
			return apperr.ServiceUnavailable("INVENTORY_UNAVAILABLE", "Inventory service unreachable.", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode >= 400 {
			return decodeRemoteError(resp)
		}

		var rawOut struct {
			ReservationID string `json:"reservation_id"`
			UserID        string `json:"user_id"`
			StoreID       string `json:"store_id"`
			ProductID     string `json:"product_id"`
			Quantity      int64  `json:"qty"`
			Items         []struct {
				ProductID string `json:"product_id"`
				Quantity  int64  `json:"qty"`
			} `json:"items"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&rawOut); err != nil {
			return fmt.Errorf("decode claim response: %w", err)
		}
		items := make([]application.ClaimedItem, 0, len(rawOut.Items))
		for _, it := range rawOut.Items {
			items = append(items, application.ClaimedItem{
				ProductID: it.ProductID,
				Quantity:  it.Quantity,
			})
		}
		out = application.ClaimedReservation{
			ReservationID: rawOut.ReservationID,
			UserID:        rawOut.UserID,
			StoreID:       rawOut.StoreID,
			ProductID:     rawOut.ProductID,
			Quantity:      rawOut.Quantity,
			Items:         items,
		}
		return nil
	})
	return out, err
}

// ConfirmReservation converts reserved units to sold units in Inventory Service.
func (c *InventoryClient) ConfirmReservation(ctx context.Context, reservationID, orderID string) error {
	body, err := json.Marshal(map[string]string{"order_id": orderID})
	if err != nil {
		return fmt.Errorf("marshal confirm: %w", err)
	}
	return c.execute(ctx, "INVENTORY_UNAVAILABLE", func(execCtx context.Context) error {
		req, err := http.NewRequestWithContext(execCtx, http.MethodPost, fmt.Sprintf("%s/internal/reservations/%s/confirm", c.baseURL, reservationID), bytes.NewReader(body))
		if err != nil {
			return fmt.Errorf("build confirm request: %w", err)
		}
		attachHeaders(execCtx, req, c.internalToken)

		resp, err := c.httpClient.Do(req)
		if err != nil {
			return apperr.ServiceUnavailable("INVENTORY_UNAVAILABLE", "Inventory service unreachable.", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode >= 400 {
			return decodeRemoteError(resp)
		}
		return nil
	})
}

// ReleaseReservation releases reserved units back to available stock in Inventory Service.
func (c *InventoryClient) ReleaseReservation(ctx context.Context, reservationID string) error {
	return c.execute(ctx, "INVENTORY_UNAVAILABLE", func(execCtx context.Context) error {
		req, err := http.NewRequestWithContext(execCtx, http.MethodPost, fmt.Sprintf("%s/internal/reservations/%s/release", c.baseURL, reservationID), nil)
		if err != nil {
			return fmt.Errorf("build release request: %w", err)
		}
		attachHeaders(execCtx, req, c.internalToken)

		resp, err := c.httpClient.Do(req)
		if err != nil {
			return apperr.ServiceUnavailable("INVENTORY_UNAVAILABLE", "Inventory service unreachable.", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode >= 400 {
			return decodeRemoteError(resp)
		}
		return nil
	})
}

func (c *InventoryClient) execute(ctx context.Context, code string, fn func(context.Context) error) error {
	return executeWithBreaker(ctx, c.breaker, code, "Inventory service temporarily unavailable.", fn)
}

// CatalogClient retrieves authoritative server-side prices from Catalog Service.
type CatalogClient struct {
	baseURL       string
	internalToken string
	httpClient    *http.Client
	breaker       *resilience.CircuitBreaker
}

// NewCatalogClient constructs a CatalogClient.
func NewCatalogClient(baseURL, internalToken string) *CatalogClient {
	return &CatalogClient{
		baseURL:       strings.TrimRight(baseURL, "/"),
		internalToken: internalToken,
		httpClient:    newPooledHTTPClient(),
		breaker:       newDependencyBreaker("catalog-http"),
	}
}

// GetUnitPricePaise returns the authoritative server-side unit price in paise.
func (c *CatalogClient) GetUnitPricePaise(ctx context.Context, storeID, productID string) (int64, error) {
	var price int64
	err := executeWithBreaker(ctx, c.breaker, "CATALOG_UNAVAILABLE", "Catalog service temporarily unavailable.", func(execCtx context.Context) error {
		req, err := http.NewRequestWithContext(execCtx, http.MethodGet, fmt.Sprintf("%s/internal/stores/%s/products/%s", c.baseURL, storeID, productID), nil)
		if err != nil {
			return fmt.Errorf("build catalog price request: %w", err)
		}
		attachHeaders(execCtx, req, c.internalToken)

		resp, err := c.httpClient.Do(req)
		if err != nil {
			return apperr.ServiceUnavailable("CATALOG_UNAVAILABLE", "Catalog service unreachable.", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode >= 400 {
			return decodeRemoteError(resp)
		}
		var out struct {
			PricePaise int64 `json:"price_paise"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			return fmt.Errorf("decode catalog product: %w", err)
		}
		price = out.PricePaise
		return nil
	})
	return price, err
}

func executeWithBreaker(ctx context.Context, cb *resilience.CircuitBreaker, unavailableCode, msg string, fn func(context.Context) error) error {
	if cb == nil {
		return fn(ctx)
	}
	err := cb.Execute(ctx, fn)
	if errors.Is(err, resilience.ErrCircuitOpen) {
		return apperr.ServiceUnavailable(unavailableCode, msg, err)
	}
	return err
}

func attachHeaders(ctx context.Context, req *http.Request, token string) {
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(mw.HeaderInternalToken, token)
	otel.GetTextMapPropagator().Inject(ctx, propagation.HeaderCarrier(req.Header))
	if cid := logger.CorrelationID(ctx); cid != "" {
		req.Header.Set(mw.HeaderCorrelationID, cid)
	}
	if tid := logger.TraceID(ctx); tid != "" {
		req.Header.Set(mw.HeaderTraceID, tid)
	}
}

func decodeRemoteError(resp *http.Response) error {
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	var parsed struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	if json.Unmarshal(raw, &parsed) == nil && parsed.Code != "" {
		return &apperr.AppError{
			Code:       parsed.Code,
			Message:    parsed.Message,
			HTTPStatus: resp.StatusCode,
		}
	}
	return apperr.ServiceUnavailable("UPSTREAM_ERROR", fmt.Sprintf("upstream returned status %d", resp.StatusCode), nil)
}
