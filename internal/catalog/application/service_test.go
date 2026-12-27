package application_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/blinkut/blinkut/internal/catalog/application"
	"github.com/blinkut/blinkut/internal/catalog/domain"
	"github.com/blinkut/blinkut/pkg/cache"
	apperr "github.com/blinkut/blinkut/pkg/errors"
)

type fakeCatalogRepo struct {
	stores        map[string]domain.Store
	products      map[string]domain.Product
	storeProducts map[string]domain.StoreProductView
}

func newFakeCatalogRepo() *fakeCatalogRepo {
	return &fakeCatalogRepo{
		stores:        make(map[string]domain.Store),
		products:      make(map[string]domain.Product),
		storeProducts: make(map[string]domain.StoreProductView),
	}
}

func (f *fakeCatalogRepo) UpsertStore(_ context.Context, s domain.Store) (domain.Store, error) {
	f.stores[s.ID] = s
	return s, nil
}

func (f *fakeCatalogRepo) EnsureStore(_ context.Context, s domain.Store) error {
	if _, ok := f.stores[s.ID]; !ok {
		f.stores[s.ID] = s
	}
	return nil
}

func (f *fakeCatalogRepo) GetStore(_ context.Context, storeID string) (domain.Store, error) {
	s, ok := f.stores[storeID]
	if !ok {
		return domain.Store{}, apperr.NotFound("STORE_NOT_FOUND", "Store not found.")
	}
	return s, nil
}

func (f *fakeCatalogRepo) ListStores(_ context.Context, _, _ int32) ([]domain.Store, error) {
	out := make([]domain.Store, 0, len(f.stores))
	for _, s := range f.stores {
		out = append(out, s)
	}
	return out, nil
}

func (f *fakeCatalogRepo) UpsertProduct(_ context.Context, p domain.Product) (domain.Product, error) {
	f.products[p.ID] = p
	return p, nil
}

func (f *fakeCatalogRepo) EnsureProduct(_ context.Context, p domain.Product) error {
	if _, ok := f.products[p.ID]; !ok {
		f.products[p.ID] = p
	}
	return nil
}

func (f *fakeCatalogRepo) ForceUpsertStoreProduct(_ context.Context, storeID, productID string, stock int64, avail string, ver int64) error {
	p := f.products[productID]
	f.storeProducts[storeID+":"+productID] = domain.StoreProductView{
		StoreID:        storeID,
		ProductID:      productID,
		Name:           p.Name,
		PricePaise:     p.PricePaise,
		AvailableStock: stock,
		Availability:   avail,
		StockVersion:   ver,
	}
	return nil
}

func (f *fakeCatalogRepo) ProjectStoreProductStock(_ context.Context, storeID, productID string, stock int64, avail string, ver int64) error {
	k := storeID + ":" + productID
	cur := f.storeProducts[k]
	if cur.StockVersion >= ver {
		return nil
	}
	cur.AvailableStock = stock
	cur.Availability = avail
	cur.StockVersion = ver
	f.storeProducts[k] = cur
	return nil
}

func (f *fakeCatalogRepo) ListStoreProducts(_ context.Context, storeID string, _, _ int32) ([]domain.StoreProductView, error) {
	var out []domain.StoreProductView
	for _, sp := range f.storeProducts {
		if sp.StoreID == storeID {
			out = append(out, sp)
		}
	}
	return out, nil
}

func (f *fakeCatalogRepo) GetStoreProduct(_ context.Context, storeID, productID string) (domain.StoreProductView, error) {
	sp, ok := f.storeProducts[storeID+":"+productID]
	if !ok {
		return domain.StoreProductView{}, apperr.NotFound("PRODUCT_NOT_FOUND", "not found")
	}
	return sp, nil
}

func TestSeedEvalPairPreservesExistingProductMetadata(t *testing.T) {
	repo := newFakeCatalogRepo()
	_, _ = repo.UpsertProduct(context.Background(), domain.Product{
		ID:         "hot_01",
		Name:       "Alphonso Mango Crate",
		PricePaise: 69900,
	})

	svc := application.NewCatalogService(repo)
	if err := svc.SeedEvalPair(context.Background(), "store_eval", "hot_01", 4, 2); err != nil {
		t.Fatalf("SeedEvalPair: %v", err)
	}

	view, err := svc.GetStoreProduct(context.Background(), "store_eval", "hot_01")
	if err != nil {
		t.Fatalf("GetStoreProduct: %v", err)
	}
	if view.PricePaise != 69900 || view.Availability != domain.AvailabilityLowStock || view.AvailableStock != 4 {
		t.Fatalf("unexpected store product view: %+v", view)
	}

	// Stale version update must be ignored by projection
	if err := svc.ApplyStockProjection(context.Background(), "store_eval", "hot_01", 99, 1); err != nil {
		t.Fatalf("ApplyStockProjection: %v", err)
	}
	afterStale, _ := svc.GetStoreProduct(context.Background(), "store_eval", "hot_01")
	if afterStale.AvailableStock != 4 {
		t.Fatalf("stale projection overwrote stock: %+v", afterStale)
	}
}

func TestListStoreProductsMissingStoreReturns404(t *testing.T) {
	svc := application.NewCatalogService(newFakeCatalogRepo())
	if _, err := svc.ListStoreProducts(context.Background(), "missing", 10, 0); err == nil {
		t.Fatal("expected error for unknown store")
	}
}

type fakeStockCache struct {
	mu      sync.Mutex
	ver     map[string]int64
	lists   map[string][]domain.StoreProductView
	items   map[string]domain.StoreProductView
	listGet int
}

func newFakeStockCache() *fakeStockCache {
	return &fakeStockCache{
		ver:   make(map[string]int64),
		lists: make(map[string][]domain.StoreProductView),
		items: make(map[string]domain.StoreProductView),
	}
}

func (f *fakeStockCache) StoreVersion(_ context.Context, storeID string) int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.ver[storeID]
}

func (f *fakeStockCache) GetStoreProducts(_ context.Context, storeID string, ver int64, limit, offset int32) ([]domain.StoreProductView, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listGet++
	key := storeID + ":" + string(rune(ver)) + ":" + string(rune(limit)) + ":" + string(rune(offset))
	v, ok := f.lists[key]
	return v, ok
}

func (f *fakeStockCache) SetStoreProducts(_ context.Context, storeID string, ver int64, limit, offset int32, items []domain.StoreProductView) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := storeID + ":" + string(rune(ver)) + ":" + string(rune(limit)) + ":" + string(rune(offset))
	f.lists[key] = items
}

func (f *fakeStockCache) GetStoreProduct(_ context.Context, storeID, productID string, ver int64) (domain.StoreProductView, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.ver[storeID] != ver {
		return domain.StoreProductView{}, false
	}
	v, ok := f.items[storeID+":"+productID]
	return v, ok
}

func (f *fakeStockCache) SetStoreProduct(_ context.Context, _ int64, item domain.StoreProductView) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.items[item.StoreID+":"+item.ProductID] = item
}

func (f *fakeStockCache) InvalidatePair(_ context.Context, storeID, productID string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ver[storeID]++
	delete(f.items, storeID+":"+productID)
}

func TestCatalogServiceCacheHitAndProjectionInvalidation(t *testing.T) {
	repo := newFakeCatalogRepo()
	fc := newFakeStockCache()
	svc := application.NewCatalogService(repo).WithCache(fc, cache.NewCoalescedLoader(4))

	if err := svc.SeedEvalPair(context.Background(), "store_c1", "prod_c1", 10, 1); err != nil {
		t.Fatalf("SeedEvalPair: %v", err)
	}
	first, err := svc.ListStoreProducts(context.Background(), "store_c1", 50, 0)
	if err != nil || len(first) != 1 || first[0].AvailableStock != 10 {
		t.Fatalf("first ListStoreProducts = %+v err=%v", first, err)
	}

	// Mutate backing repo out-of-band without invalidation -> cache still serves 10.
	_ = repo.ProjectStoreProductStock(context.Background(), "store_c1", "prod_c1", 5, domain.AvailabilityLowStock, 2)
	second, err := svc.ListStoreProducts(context.Background(), "store_c1", 50, 0)
	if err != nil || len(second) != 1 || second[0].AvailableStock != 10 {
		t.Fatalf("expected warm cache hit returning 10, got %+v err=%v", second, err)
	}

	// ApplyStockProjection bumps generation -> next read refreshes from repo to 4.
	if err := svc.ApplyStockProjection(context.Background(), "store_c1", "prod_c1", 4, 3); err != nil {
		t.Fatalf("ApplyStockProjection: %v", err)
	}
	third, err := svc.ListStoreProducts(context.Background(), "store_c1", 50, 0)
	if err != nil || len(third) != 1 || third[0].AvailableStock != 4 {
		t.Fatalf("expected refreshed cache returning 4, got %+v err=%v", third, err)
	}
}

func TestCatalogFallbackBulkheadReturns429WhenSaturated(t *testing.T) {
	baseRepo := newFakeCatalogRepo()
	_, _ = baseRepo.UpsertStore(context.Background(), domain.Store{ID: "s1", Active: true})
	_, _ = baseRepo.UpsertStore(context.Background(), domain.Store{ID: "s2", Active: true})

	started := make(chan struct{})
	release := make(chan struct{})
	blockingRepo := &blockingCatalogRepo{
		fakeCatalogRepo: baseRepo,
		blockStore:      "s1",
		started:         started,
		release:         release,
	}

	svc := application.NewCatalogService(blockingRepo).WithCache(nil, cache.NewCoalescedLoader(1))
	go func() {
		_, _ = svc.ListStoreProducts(context.Background(), "s1", 10, 0)
	}()
	<-started

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err := svc.ListStoreProducts(ctx, "s2", 10, 0)
	close(release)

	var appErr *apperr.AppError
	if !errors.As(err, &appErr) || appErr.HTTPStatus != 429 || appErr.RetryAfter < 1 {
		t.Fatalf("expected 429 Retry-After AppError, got %v", err)
	}
}

type blockingCatalogRepo struct {
	*fakeCatalogRepo
	blockStore string
	started    chan struct{}
	release    chan struct{}
}

func (b *blockingCatalogRepo) ListStoreProducts(ctx context.Context, storeID string, limit, offset int32) ([]domain.StoreProductView, error) {
	if storeID == b.blockStore {
		close(b.started)
		<-b.release
	}
	return b.fakeCatalogRepo.ListStoreProducts(ctx, storeID, limit, offset)
}
