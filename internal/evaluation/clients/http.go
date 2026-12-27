// Package clients provides internal HTTP clients used by evaluation setup.
package clients

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	apperr "github.com/blinkut/blinkut/pkg/errors"
	"github.com/blinkut/blinkut/pkg/logger"
	mw "github.com/blinkut/blinkut/pkg/middleware"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

// InventoryClient calls Inventory Service's internal eval reset endpoint.
type InventoryClient struct {
	baseURL       string
	internalToken string
	httpClient    *http.Client
}

// NewInventoryClient constructs an InventoryClient.
func NewInventoryClient(baseURL, internalToken string) *InventoryClient {
	return &InventoryClient{
		baseURL:       strings.TrimRight(baseURL, "/"),
		internalToken: internalToken,
		httpClient:    &http.Client{Timeout: 5 * time.Second},
	}
}

// ResetEvalStock resets stock and active holds in Inventory Service and returns the new version.
func (c *InventoryClient) ResetEvalStock(ctx context.Context, storeID, productID string, stock int64) (int64, error) {
	body, err := json.Marshal(map[string]any{
		"store_id":   storeID,
		"product_id": productID,
		"stock":      stock,
	})
	if err != nil {
		return 0, fmt.Errorf("marshal eval reset: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/internal/eval/reset", bytes.NewReader(body))
	if err != nil {
		return 0, fmt.Errorf("build eval reset request: %w", err)
	}
	attachInternalHeaders(ctx, req, c.internalToken)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, apperr.ServiceUnavailable("INVENTORY_UNAVAILABLE", "Inventory service unreachable.", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		return 0, decodeRemoteError(resp)
	}
	var out struct {
		Version int64 `json:"version"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return 0, fmt.Errorf("decode eval reset response: %w", err)
	}
	return out.Version, nil
}

// CatalogClient calls Catalog Service's internal eval seed endpoint.
type CatalogClient struct {
	baseURL       string
	internalToken string
	httpClient    *http.Client
}

// NewCatalogClient constructs a CatalogClient.
func NewCatalogClient(baseURL, internalToken string) *CatalogClient {
	return &CatalogClient{
		baseURL:       strings.TrimRight(baseURL, "/"),
		internalToken: internalToken,
		httpClient:    &http.Client{Timeout: 5 * time.Second},
	}
}

// SeedEvalPair ensures store/product metadata and read-model stock exist in Catalog Service.
func (c *CatalogClient) SeedEvalPair(ctx context.Context, storeID, productID string, stock, stockVersion int64) error {
	body, err := json.Marshal(map[string]any{
		"store_id":      storeID,
		"product_id":    productID,
		"stock":         stock,
		"stock_version": stockVersion,
	})
	if err != nil {
		return fmt.Errorf("marshal eval seed: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/internal/eval/seed", bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build eval seed request: %w", err)
	}
	attachInternalHeaders(ctx, req, c.internalToken)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return apperr.ServiceUnavailable("CATALOG_UNAVAILABLE", "Catalog service unreachable.", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		return decodeRemoteError(resp)
	}
	return nil
}

// OrderClient calls Order Service's internal eval reset endpoint.
type OrderClient struct {
	baseURL       string
	internalToken string
	httpClient    *http.Client
}

// NewOrderClient constructs an OrderClient.
func NewOrderClient(baseURL, internalToken string) *OrderClient {
	return &OrderClient{
		baseURL:       strings.TrimRight(baseURL, "/"),
		internalToken: internalToken,
		httpClient:    &http.Client{Timeout: 5 * time.Second},
	}
}

// ResetEvalOrders removes prior test orders for a reset evaluation (store_id, product_id) pair.
func (c *OrderClient) ResetEvalOrders(ctx context.Context, storeID, productID string) error {
	body, err := json.Marshal(map[string]any{
		"store_id":   storeID,
		"product_id": productID,
	})
	if err != nil {
		return fmt.Errorf("marshal eval order reset: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/internal/eval/reset", bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build eval order reset request: %w", err)
	}
	attachInternalHeaders(ctx, req, c.internalToken)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return apperr.ServiceUnavailable("ORDER_UNAVAILABLE", "Order service unreachable.", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		return decodeRemoteError(resp)
	}
	return nil
}

func attachInternalHeaders(ctx context.Context, req *http.Request, token string) {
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
