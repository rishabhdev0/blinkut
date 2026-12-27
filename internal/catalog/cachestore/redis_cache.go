// Package cachestore implements Catalog CQRS Redis cache-aside with store-versioned invalidation.
package cachestore

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/blinkut/blinkut/internal/catalog/domain"
	"github.com/blinkut/blinkut/pkg/cache"
)

const (
	defaultBaseTTL   = 30 * time.Second
	defaultMaxJitter = 5 * time.Second
)

type cachedProductEntry struct {
	StoreVersion int64                   `json:"store_version"`
	View         domain.StoreProductView `json:"view"`
}

// RedisStockCache caches catalog list pages and product items with jittered TTLs and O(1) store generation invalidation.
type RedisStockCache struct {
	client    *cache.Client
	baseTTL   time.Duration
	maxJitter time.Duration
	log       *slog.Logger
}

// NewRedisStockCache constructs a RedisStockCache.
func NewRedisStockCache(client *cache.Client, baseTTL, maxJitter time.Duration, log *slog.Logger) *RedisStockCache {
	if baseTTL <= 0 {
		baseTTL = defaultBaseTTL
	}
	if maxJitter < 0 {
		maxJitter = 0
	}
	return &RedisStockCache{
		client:    client,
		baseTTL:   baseTTL,
		maxJitter: maxJitter,
		log:       log,
	}
}

// StoreVersion reads the current invalidation generation for storeID.
func (c *RedisStockCache) StoreVersion(ctx context.Context, storeID string) int64 {
	if c == nil || c.client == nil {
		return 0
	}
	ver, err := c.client.GetVersion(ctx, storeVersionKey(storeID))
	if err != nil {
		return 0
	}
	return ver
}

// GetStoreProducts fetches cached store product list for version ver.
func (c *RedisStockCache) GetStoreProducts(ctx context.Context, storeID string, ver int64, limit, offset int32) ([]domain.StoreProductView, bool) {
	if c == nil || c.client == nil {
		return nil, false
	}
	raw, hit, err := c.client.Get(ctx, storeListKey(storeID, ver, limit, offset))
	if err != nil || !hit {
		return nil, false
	}
	var items []domain.StoreProductView
	if err := json.Unmarshal(raw, &items); err != nil {
		return nil, false
	}
	return items, true
}

// SetStoreProducts caches store product list under generation ver with jittered TTL.
func (c *RedisStockCache) SetStoreProducts(ctx context.Context, storeID string, ver int64, limit, offset int32, items []domain.StoreProductView) {
	if c == nil || c.client == nil {
		return
	}
	raw, err := json.Marshal(items)
	if err != nil {
		return
	}
	if err := c.client.SetWithJitter(ctx, storeListKey(storeID, ver, limit, offset), raw, c.baseTTL, c.maxJitter); err != nil && c.log != nil {
		c.log.Debug("catalog_cache_set_list_failed", slog.String("store_id", storeID), slog.String("error", err.Error()))
	}
}

// GetStoreProduct fetches a cached product view if its captured generation matches ver.
func (c *RedisStockCache) GetStoreProduct(ctx context.Context, storeID, productID string, ver int64) (domain.StoreProductView, bool) {
	if c == nil || c.client == nil {
		return domain.StoreProductView{}, false
	}
	raw, hit, err := c.client.Get(ctx, productKey(storeID, productID))
	if err != nil || !hit {
		return domain.StoreProductView{}, false
	}
	var entry cachedProductEntry
	if err := json.Unmarshal(raw, &entry); err != nil || entry.StoreVersion != ver {
		return domain.StoreProductView{}, false
	}
	return entry.View, true
}

// SetStoreProduct stores a single product view tagged with generation ver.
func (c *RedisStockCache) SetStoreProduct(ctx context.Context, ver int64, item domain.StoreProductView) {
	if c == nil || c.client == nil {
		return
	}
	raw, err := json.Marshal(cachedProductEntry{
		StoreVersion: ver,
		View:         item,
	})
	if err != nil {
		return
	}
	if err := c.client.SetWithJitter(ctx, productKey(item.StoreID, item.ProductID), raw, c.baseTTL, c.maxJitter); err != nil && c.log != nil {
		c.log.Debug("catalog_cache_set_product_failed", slog.String("store_id", item.StoreID), slog.String("product_id", item.ProductID), slog.String("error", err.Error()))
	}
}

// InvalidatePair bumps the store generation counter, deletes the item cache entry, and publishes an SSE notice.
func (c *RedisStockCache) InvalidatePair(ctx context.Context, storeID, productID string) {
	if c == nil || c.client == nil {
		return
	}
	if _, err := c.client.IncrVersion(ctx, storeVersionKey(storeID)); err != nil && c.log != nil {
		c.log.Debug("catalog_cache_incr_ver_failed", slog.String("store_id", storeID), slog.String("error", err.Error()))
	}
	if err := c.client.Delete(ctx, productKey(storeID, productID)); err != nil && c.log != nil {
		c.log.Debug("catalog_cache_del_product_failed", slog.String("store_id", storeID), slog.String("product_id", productID), slog.String("error", err.Error()))
	}
	notice, _ := json.Marshal(map[string]any{
		"store_id":   storeID,
		"product_id": productID,
		"updated_at": time.Now().UTC(),
	})
	_ = c.client.Publish(ctx, storeEventChannel(storeID), notice)
}

// SubscribeStoreEvents returns a channel of store stock change payloads and a cleanup func.
func (c *RedisStockCache) SubscribeStoreEvents(ctx context.Context, storeID string) (<-chan string, func(), error) {
	if c == nil || c.client == nil {
		return nil, nil, cache.ErrCircuitOpen
	}
	ps, err := c.client.Subscribe(ctx, storeEventChannel(storeID))
	if err != nil {
		return nil, nil, err
	}
	out := make(chan string, 16)
	subCtx, cancel := context.WithCancel(ctx)
	go func() {
		defer close(out)
		defer func() { _ = ps.Close() }()
		ch := ps.Channel()
		for {
			select {
			case <-subCtx.Done():
				return
			case msg, ok := <-ch:
				if !ok {
					return
				}
				select {
				case out <- msg.Payload:
				default:
				}
			}
		}
	}()
	return out, cancel, nil
}

func storeEventChannel(storeID string) string {
	return "catalog:sse:" + storeID
}

func storeVersionKey(storeID string) string {
	return "catalog:store:" + storeID + ":ver"
}

func storeListKey(storeID string, ver int64, limit, offset int32) string {
	page := int32(0)
	if limit > 0 {
		page = offset / limit
	}
	return fmt.Sprintf("catalog:store:%s:page:%d:l%d:o%d:v%d", storeID, page, limit, offset, ver)
}

func productKey(storeID, productID string) string {
	return "catalog:product:" + storeID + ":" + productID
}
