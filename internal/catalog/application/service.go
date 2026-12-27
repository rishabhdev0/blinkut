// Package application implements Catalog CQRS queries and seeding workflows.
package application

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/blinkut/blinkut/internal/catalog/domain"
	"github.com/blinkut/blinkut/pkg/cache"
	apperr "github.com/blinkut/blinkut/pkg/errors"
	"github.com/blinkut/blinkut/pkg/telemetry"
)

// StockCache defines store-versioned CQRS cache-aside operations.
type StockCache interface {
	StoreVersion(ctx context.Context, storeID string) int64
	GetStoreProducts(ctx context.Context, storeID string, ver int64, limit, offset int32) ([]domain.StoreProductView, bool)
	SetStoreProducts(ctx context.Context, storeID string, ver int64, limit, offset int32, items []domain.StoreProductView)
	GetStoreProduct(ctx context.Context, storeID, productID string, ver int64) (domain.StoreProductView, bool)
	SetStoreProduct(ctx context.Context, ver int64, item domain.StoreProductView)
	InvalidatePair(ctx context.Context, storeID, productID string)
}

// StoreEventSubscriber streams live store stock invalidation signals for SSE clients.
type StoreEventSubscriber interface {
	SubscribeStoreEvents(ctx context.Context, storeID string) (<-chan string, func(), error)
}

// NearestStoreFinder locates nearby dark stores holding available stock for fallback fulfillment.
type NearestStoreFinder interface {
	FindNearestAvailableStores(ctx context.Context, productID string, minQty int64, originLat, originLng float64, excludeStoreID string, limit int32) ([]domain.NearestStoreMatch, error)
}

// Repository defines persistence operations against catalog_db.
type Repository interface {
	UpsertStore(ctx context.Context, store domain.Store) (domain.Store, error)
	EnsureStore(ctx context.Context, store domain.Store) error
	GetStore(ctx context.Context, storeID string) (domain.Store, error)
	ListStores(ctx context.Context, limit, offset int32) ([]domain.Store, error)
	UpsertProduct(ctx context.Context, product domain.Product) (domain.Product, error)
	EnsureProduct(ctx context.Context, product domain.Product) error
	ForceUpsertStoreProduct(ctx context.Context, storeID, productID string, stock int64, availability string, version int64) error
	ProjectStoreProductStock(ctx context.Context, storeID, productID string, stock int64, availability string, version int64) error
	ListStoreProducts(ctx context.Context, storeID string, limit, offset int32) ([]domain.StoreProductView, error)
	GetStoreProduct(ctx context.Context, storeID, productID string) (domain.StoreProductView, error)
}

// CatalogService handles store/product reads and CQRS synchronization.
type CatalogService struct {
	repo      Repository
	cache     StockCache
	coalesced *cache.CoalescedLoader
}

// NewCatalogService constructs a CatalogService backed by repo with a bounded singleflight loader.
func NewCatalogService(repo Repository) *CatalogService {
	return &CatalogService{
		repo:      repo,
		coalesced: cache.NewCoalescedLoader(64),
	}
}

// WithCache attaches a Redis cache-aside store and bounded fallback loader.
func (s *CatalogService) WithCache(stockCache StockCache, loader *cache.CoalescedLoader) *CatalogService {
	s.cache = stockCache
	if loader != nil {
		s.coalesced = loader
	}
	return s
}

// ListStores returns active dark stores paginated by limit and offset.
func (s *CatalogService) ListStores(ctx context.Context, limit, offset int32) ([]domain.Store, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	if offset < 0 {
		offset = 0
	}
	stores, err := s.repo.ListStores(ctx, limit, offset)
	if err != nil {
		return nil, fmt.Errorf("list stores: %w", err)
	}
	return stores, nil
}

// ListStoreProducts returns the CQRS product catalog for storeID.
func (s *CatalogService) ListStoreProducts(ctx context.Context, storeID string, limit, offset int32) ([]domain.StoreProductView, error) {
	storeID = strings.TrimSpace(storeID)
	if storeID == "" {
		return nil, apperr.BadRequest("INVALID_STORE_ID", "storeId is required.")
	}
	if limit <= 0 || limit > 200 {
		limit = 100
	}
	if offset < 0 {
		offset = 0
	}

	var ver int64
	if s.cache != nil {
		ver = s.cache.StoreVersion(ctx, storeID)
		if cached, hit := s.cache.GetStoreProducts(ctx, storeID, ver, limit, offset); hit {
			telemetry.RecordCatalogCache("list", "hit")
			return cached, nil
		}
		telemetry.RecordCatalogCache("list", "miss")
	} else {
		telemetry.RecordCatalogCache("list", "fallback")
	}

	sfKey := fmt.Sprintf("list:%s:%d:%d:%d", storeID, ver, limit, offset)
	items, _, err := cache.Do(ctx, s.coalesced, sfKey, 3*time.Second, func(loadCtx context.Context) ([]domain.StoreProductView, error) {
		if _, err := s.repo.GetStore(loadCtx, storeID); err != nil {
			return nil, err
		}
		rows, err := s.repo.ListStoreProducts(loadCtx, storeID, limit, offset)
		if err != nil {
			return nil, fmt.Errorf("list store products: %w", err)
		}
		return rows, nil
	})
	if err != nil {
		if errors.Is(err, cache.ErrFallbackSaturated) {
			return nil, apperr.TooManyRequests("CATALOG_BUSY", "Catalog capacity temporarily saturated.", 1)
		}
		return nil, err
	}
	if s.cache != nil {
		s.cache.SetStoreProducts(ctx, storeID, ver, limit, offset, items)
	}
	return items, nil
}

// GetStoreProduct returns a single product view inside storeID, including authoritative server price.
func (s *CatalogService) GetStoreProduct(ctx context.Context, storeID, productID string) (domain.StoreProductView, error) {
	storeID = strings.TrimSpace(storeID)
	productID = strings.TrimSpace(productID)
	if storeID == "" || productID == "" {
		return domain.StoreProductView{}, apperr.BadRequest("INVALID_INPUT", "store_id and product_id are required.")
	}

	var ver int64
	if s.cache != nil {
		ver = s.cache.StoreVersion(ctx, storeID)
		if cached, hit := s.cache.GetStoreProduct(ctx, storeID, productID, ver); hit {
			telemetry.RecordCatalogCache("item", "hit")
			return cached, nil
		}
		telemetry.RecordCatalogCache("item", "miss")
	} else {
		telemetry.RecordCatalogCache("item", "fallback")
	}

	sfKey := fmt.Sprintf("item:%s:%s:%d", storeID, productID, ver)
	item, _, err := cache.Do(ctx, s.coalesced, sfKey, 3*time.Second, func(loadCtx context.Context) (domain.StoreProductView, error) {
		return s.repo.GetStoreProduct(loadCtx, storeID, productID)
	})
	if err != nil {
		if errors.Is(err, cache.ErrFallbackSaturated) {
			return domain.StoreProductView{}, apperr.TooManyRequests("CATALOG_BUSY", "Catalog capacity temporarily saturated.", 1)
		}
		return domain.StoreProductView{}, err
	}
	if s.cache != nil {
		s.cache.SetStoreProduct(ctx, ver, item)
	}
	return item, nil
}

// SeedEvalPair ensures storeID and productID exist in catalog_db and sets initial read-model stock.
func (s *CatalogService) SeedEvalPair(ctx context.Context, storeID, productID string, stock, version int64) error {
	storeID = strings.TrimSpace(storeID)
	productID = strings.TrimSpace(productID)
	if storeID == "" || productID == "" {
		return apperr.BadRequest("INVALID_INPUT", "store_id and product_id are required.")
	}
	if stock < 0 {
		return apperr.BadRequest("INVALID_STOCK", "stock cannot be negative.")
	}

	if err := s.repo.EnsureStore(ctx, domain.Store{
		ID:     storeID,
		Name:   "Dark Store " + storeID,
		City:   "Bengaluru",
		Zone:   "Eval Zone",
		Lat:    12.9716,
		Lng:    77.5946,
		Active: true,
	}); err != nil {
		return fmt.Errorf("ensure eval store: %w", err)
	}

	if err := s.repo.EnsureProduct(ctx, domain.Product{
		ID:         productID,
		Name:       "Drop Item " + productID,
		Category:   "Festival Drop",
		Unit:       "1 pack",
		PricePaise: 19900,
		IsHot:      true,
	}); err != nil {
		return fmt.Errorf("ensure eval product: %w", err)
	}

	availability := domain.ComputeAvailability(stock)
	if err := s.repo.ForceUpsertStoreProduct(ctx, storeID, productID, stock, availability, version); err != nil {
		return fmt.Errorf("force upsert store product: %w", err)
	}
	if s.cache != nil {
		s.cache.InvalidatePair(ctx, storeID, productID)
	}
	return nil
}

// ApplyStockProjection updates store_products when incoming version is newer.
func (s *CatalogService) ApplyStockProjection(ctx context.Context, storeID, productID string, stock, version int64) error {
	availability := domain.ComputeAvailability(stock)
	if err := s.repo.ProjectStoreProductStock(ctx, storeID, productID, stock, availability, version); err != nil {
		return fmt.Errorf("project store product stock: %w", err)
	}
	if s.cache != nil {
		s.cache.InvalidatePair(ctx, storeID, productID)
	}
	return nil
}

// SubscribeStoreUpdates attaches to live invalidation events when the backing cache supports Pub/Sub.
func (s *CatalogService) SubscribeStoreUpdates(ctx context.Context, storeID string) (<-chan string, func(), error) {
	sub, ok := s.cache.(StoreEventSubscriber)
	if !ok || sub == nil {
		return nil, func() {}, nil
	}
	return sub.SubscribeStoreEvents(ctx, storeID)
}

// NearestAvailableStores returns the closest active dark stores carrying at least qty units of productID.
func (s *CatalogService) NearestAvailableStores(
	ctx context.Context,
	originStoreID, productID string,
	qty int64,
	lat, lng *float64,
	limit int32,
) ([]domain.NearestStoreMatch, error) {
	productID = strings.TrimSpace(productID)
	originStoreID = strings.TrimSpace(originStoreID)
	if productID == "" {
		return nil, apperr.BadRequest("INVALID_INPUT", "product_id query parameter is required.")
	}
	if qty <= 0 {
		qty = 1
	}
	if limit <= 0 || limit > 20 {
		limit = 5
	}

	var originLat, originLng float64
	if lat != nil && lng != nil {
		originLat = *lat
		originLng = *lng
	} else {
		if originStoreID == "" {
			return nil, apperr.BadRequest("INVALID_INPUT", "store_id or lat/lng coordinates are required.")
		}
		store, err := s.repo.GetStore(ctx, originStoreID)
		if err != nil {
			return nil, err
		}
		originLat = store.Lat
		originLng = store.Lng
	}

	finder, ok := s.repo.(NearestStoreFinder)
	if !ok || finder == nil {
		return nil, apperr.ServiceUnavailable("NEAREST_UNSUPPORTED", "Nearest store lookup is unavailable on this repository.", nil)
	}
	matches, err := finder.FindNearestAvailableStores(ctx, productID, qty, originLat, originLng, originStoreID, limit)
	if err != nil {
		return nil, fmt.Errorf("nearest available stores: %w", err)
	}
	return matches, nil
}
