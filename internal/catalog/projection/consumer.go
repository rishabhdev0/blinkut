// Package projection consumes inventory events idempotently to update catalog_db read models.
package projection

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"

	"github.com/blinkut/blinkut/pkg/broker"
	"github.com/blinkut/blinkut/pkg/outbox"
	"github.com/blinkut/blinkut/pkg/retry"
)

const ConsumerName = "projection-worker"

// Projector persists idempotent version-guarded catalog read updates.
type Projector interface {
	ApplyInventoryEvent(ctx context.Context, consumerName, eventID, storeID, productID string, stock, version int64) (bool, error)
}

// CacheInvalidator purges cached CQRS entries when projection stock advances.
type CacheInvalidator interface {
	InvalidatePair(ctx context.Context, storeID, productID string)
}

type inventoryEventPayload struct {
	StoreID        string `json:"store_id"`
	ProductID      string `json:"product_id"`
	AvailableStock int64  `json:"available_stock"`
	StockVersion   int64  `json:"stock_version"`
}

// Handler processes Redpanda inventory.events.v1 messages into catalog_db.
type Handler struct {
	projector   Projector
	invalidator CacheInvalidator
	log         *slog.Logger
}

// NewHandler constructs a projection Handler.
func NewHandler(projector Projector, log *slog.Logger) *Handler {
	return &Handler{projector: projector, log: log}
}

// WithCacheInvalidator configures optional immediate Redis invalidation upon projection commit.
func (h *Handler) WithCacheInvalidator(inv CacheInvalidator) *Handler {
	h.invalidator = inv
	return h
}

// HandleMessage decodes an inventory Event Envelope and applies it idempotently to catalog_db.
func (h *Handler) HandleMessage(ctx context.Context, msg broker.Message) error {
	var env outbox.Envelope
	if err := json.Unmarshal(msg.Value, &env); err != nil {
		return retry.Permanent(fmt.Errorf("decode inventory envelope: %w", err))
	}
	if strings.TrimSpace(env.EventID) == "" {
		return retry.Permanent(fmt.Errorf("missing event_id in envelope"))
	}

	var p inventoryEventPayload
	if err := json.Unmarshal(env.Payload, &p); err != nil {
		return retry.Permanent(fmt.Errorf("decode inventory payload: %w", err))
	}
	if strings.TrimSpace(p.StoreID) == "" || strings.TrimSpace(p.ProductID) == "" {
		return retry.Permanent(fmt.Errorf("missing store_id or product_id in inventory payload"))
	}
	if p.StockVersion <= 0 {
		p.StockVersion = env.AggregateVersion
	}

	applied, err := h.projector.ApplyInventoryEvent(
		ctx,
		ConsumerName,
		env.EventID,
		p.StoreID,
		p.ProductID,
		p.AvailableStock,
		p.StockVersion,
	)
	if err != nil {
		return err
	}
	if applied {
		if h.invalidator != nil {
			h.invalidator.InvalidatePair(ctx, p.StoreID, p.ProductID)
		}
		h.log.Debug("catalog_projection_updated",
			slog.String("event_id", env.EventID),
			slog.String("event_type", env.EventType),
			slog.String("store_id", p.StoreID),
			slog.String("product_id", p.ProductID),
			slog.Int64("available_stock", p.AvailableStock),
			slog.Int64("stock_version", p.StockVersion),
		)
	}
	return nil
}
