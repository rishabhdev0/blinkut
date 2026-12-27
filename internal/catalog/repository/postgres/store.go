// Package postgres implements catalog_db persistence using sqlc and pgx.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/blinkut/blinkut/internal/catalog/domain"
	"github.com/blinkut/blinkut/internal/catalog/repository/postgres/sqlcdb"
	"github.com/blinkut/blinkut/pkg/database"
	apperr "github.com/blinkut/blinkut/pkg/errors"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Store persists stores, products, and CQRS store-product read views in catalog_db.
type Store struct {
	pool *pgxpool.Pool
	q    *sqlcdb.Queries
}

// NewStore constructs a PostgreSQL-backed catalog Store.
func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{
		pool: pool,
		q:    sqlcdb.New(pool),
	}
}

// UpsertStore inserts or updates a dark store record.
func (s *Store) UpsertStore(ctx context.Context, st domain.Store) (domain.Store, error) {
	row, err := s.q.UpsertStore(ctx, sqlcdb.UpsertStoreParams{
		ID:     st.ID,
		Name:   st.Name,
		City:   st.City,
		Zone:   st.Zone,
		Lat:    st.Lat,
		Lng:    st.Lng,
		Active: st.Active,
	})
	if err != nil {
		return domain.Store{}, fmt.Errorf("upsert store: %w", err)
	}
	return toDomainStore(row), nil
}

// EnsureStore inserts a store only if its ID does not already exist.
func (s *Store) EnsureStore(ctx context.Context, st domain.Store) error {
	if err := s.q.EnsureStore(ctx, sqlcdb.EnsureStoreParams{
		ID:     st.ID,
		Name:   st.Name,
		City:   st.City,
		Zone:   st.Zone,
		Lat:    st.Lat,
		Lng:    st.Lng,
		Active: st.Active,
	}); err != nil {
		return fmt.Errorf("ensure store: %w", err)
	}
	return nil
}

// GetStore returns a single store by ID or NotFound.
func (s *Store) GetStore(ctx context.Context, storeID string) (domain.Store, error) {
	row, err := s.q.GetStore(ctx, storeID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.Store{}, apperr.NotFound("STORE_NOT_FOUND", "Store not found.")
		}
		return domain.Store{}, fmt.Errorf("get store: %w", err)
	}
	return toDomainStore(row), nil
}

// ListStores lists active dark stores ordered by ID.
func (s *Store) ListStores(ctx context.Context, limit, offset int32) ([]domain.Store, error) {
	rows, err := s.q.ListStores(ctx, sqlcdb.ListStoresParams{Limit: limit, Offset: offset})
	if err != nil {
		return nil, fmt.Errorf("list stores: %w", err)
	}
	out := make([]domain.Store, 0, len(rows))
	for _, r := range rows {
		out = append(out, toDomainStore(r))
	}
	return out, nil
}

// UpsertProduct inserts or updates a catalog product.
func (s *Store) UpsertProduct(ctx context.Context, p domain.Product) (domain.Product, error) {
	row, err := s.q.UpsertProduct(ctx, sqlcdb.UpsertProductParams{
		ID:         p.ID,
		Name:       p.Name,
		Category:   p.Category,
		Unit:       p.Unit,
		PricePaise: p.PricePaise,
		IsHot:      p.IsHot,
		ImageUrl:   p.ImageURL,
	})
	if err != nil {
		return domain.Product{}, fmt.Errorf("upsert product: %w", err)
	}
	return domain.Product{
		ID:         row.ID,
		Name:       row.Name,
		Category:   row.Category,
		Unit:       row.Unit,
		PricePaise: row.PricePaise,
		IsHot:      row.IsHot,
		ImageURL:   row.ImageUrl,
		CreatedAt:  row.CreatedAt,
	}, nil
}

// EnsureProduct inserts a product only if its ID does not already exist.
func (s *Store) EnsureProduct(ctx context.Context, p domain.Product) error {
	if err := s.q.EnsureProduct(ctx, sqlcdb.EnsureProductParams{
		ID:         p.ID,
		Name:       p.Name,
		Category:   p.Category,
		Unit:       p.Unit,
		PricePaise: p.PricePaise,
		IsHot:      p.IsHot,
		ImageUrl:   p.ImageURL,
	}); err != nil {
		return fmt.Errorf("ensure product: %w", err)
	}
	return nil
}

// ForceUpsertStoreProduct unconditionally sets store_products stock for seed/eval resets.
func (s *Store) ForceUpsertStoreProduct(ctx context.Context, storeID, productID string, stock int64, availability string, version int64) error {
	_, err := s.q.ForceUpsertStoreProduct(ctx, sqlcdb.ForceUpsertStoreProductParams{
		StoreID:        storeID,
		ProductID:      productID,
		AvailableStock: stock,
		Availability:   availability,
		StockVersion:   version,
	})
	if err != nil {
		return fmt.Errorf("force upsert store product: %w", err)
	}
	return nil
}

// ProjectStoreProductStock applies monotonic version-guarded stock updates.
func (s *Store) ProjectStoreProductStock(ctx context.Context, storeID, productID string, stock int64, availability string, version int64) error {
	if err := s.q.ProjectStoreProductStock(ctx, sqlcdb.ProjectStoreProductStockParams{
		StoreID:        storeID,
		ProductID:      productID,
		AvailableStock: stock,
		Availability:   availability,
		StockVersion:   version,
	}); err != nil {
		return fmt.Errorf("project store product stock: %w", err)
	}
	return nil
}

// ApplyInventoryEvent atomically records processed_events and updates store_products when newer.
func (s *Store) ApplyInventoryEvent(ctx context.Context, consumerName, eventID, storeID, productID string, stock, version int64) (bool, error) {
	applied := false
	err := database.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		q := s.q.WithTx(tx)

		inserted, err := q.InsertCatalogProcessedEvent(ctx, sqlcdb.InsertCatalogProcessedEventParams{
			ConsumerName: consumerName,
			EventID:      eventID,
		})
		if err != nil {
			return fmt.Errorf("insert processed event: %w", err)
		}
		if inserted == 0 {
			return nil
		}

		if err := q.EnsureStore(ctx, sqlcdb.EnsureStoreParams{
			ID:     storeID,
			Name:   "Dark Store " + storeID,
			City:   "Bengaluru",
			Zone:   "Projected Zone",
			Lat:    12.9716,
			Lng:    77.5946,
			Active: true,
		}); err != nil {
			return fmt.Errorf("ensure store during projection: %w", err)
		}
		if err := q.EnsureProduct(ctx, sqlcdb.EnsureProductParams{
			ID:         productID,
			Name:       "Drop Item " + productID,
			Category:   "Festival Drop",
			Unit:       "1 pack",
			PricePaise: 19900,
			IsHot:      true,
		}); err != nil {
			return fmt.Errorf("ensure product during projection: %w", err)
		}

		if err := q.ProjectStoreProductStock(ctx, sqlcdb.ProjectStoreProductStockParams{
			StoreID:        storeID,
			ProductID:      productID,
			AvailableStock: stock,
			Availability:   domain.ComputeAvailability(stock),
			StockVersion:   version,
		}); err != nil {
			return fmt.Errorf("project store product stock: %w", err)
		}

		applied = true
		return nil
	})
	if err != nil {
		return false, err
	}
	return applied, nil
}

// ListStoreProducts lists CQRS product views for storeID.
func (s *Store) ListStoreProducts(ctx context.Context, storeID string, limit, offset int32) ([]domain.StoreProductView, error) {
	rows, err := s.q.ListStoreProducts(ctx, sqlcdb.ListStoreProductsParams{
		StoreID: storeID,
		Limit:   limit,
		Offset:  offset,
	})
	if err != nil {
		return nil, fmt.Errorf("list store products: %w", err)
	}
	out := make([]domain.StoreProductView, 0, len(rows))
	for _, r := range rows {
		out = append(out, domain.StoreProductView{
			StoreID:        storeID,
			ProductID:      r.ProductID,
			Name:           r.Name,
			Category:       r.Category,
			Unit:           r.Unit,
			PricePaise:     r.PricePaise,
			Price:          float64(r.PricePaise) / 100.0,
			IsHot:          r.IsHot,
			ImageURL:       r.ImageUrl,
			AvailableStock: r.AvailableStock,
			Availability:   r.Availability,
			StockVersion:   r.StockVersion,
			UpdatedAt:      r.UpdatedAt,
		})
	}
	return out, nil
}

// GetStoreProduct returns one store product view or NotFound.
func (s *Store) GetStoreProduct(ctx context.Context, storeID, productID string) (domain.StoreProductView, error) {
	r, err := s.q.GetStoreProduct(ctx, sqlcdb.GetStoreProductParams{
		StoreID:   storeID,
		ProductID: productID,
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.StoreProductView{}, apperr.NotFound("PRODUCT_NOT_FOUND", "Product not found in store.")
		}
		return domain.StoreProductView{}, fmt.Errorf("get store product: %w", err)
	}
	return domain.StoreProductView{
		StoreID:        r.StoreID,
		ProductID:      r.ProductID,
		Name:           r.Name,
		Category:       r.Category,
		Unit:           r.Unit,
		PricePaise:     r.PricePaise,
		Price:          float64(r.PricePaise) / 100.0,
		IsHot:          r.IsHot,
		ImageURL:       r.ImageUrl,
		AvailableStock: r.AvailableStock,
		Availability:   r.Availability,
		StockVersion:   r.StockVersion,
		UpdatedAt:      r.UpdatedAt,
	}, nil
}

func toDomainStore(r sqlcdb.Store) domain.Store {
	return domain.Store{
		ID:        r.ID,
		Name:      r.Name,
		City:      r.City,
		Zone:      r.Zone,
		Lat:       r.Lat,
		Lng:       r.Lng,
		Active:    r.Active,
		CreatedAt: r.CreatedAt,
	}
}

// FindNearestAvailableStores returns active dark stores holding at least minQty of productID ordered by great-circle distance.
func (s *Store) FindNearestAvailableStores(
	ctx context.Context,
	productID string,
	minQty int64,
	originLat, originLng float64,
	excludeStoreID string,
	limit int32,
) ([]domain.NearestStoreMatch, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT
			s.id, s.name, s.city, s.zone, s.lat, s.lng, s.active, s.created_at,
			sp.product_id, sp.available_stock, sp.availability, sp.stock_version,
			(
				6371.0 * ACOS(LEAST(1.0, GREATEST(-1.0,
					COS(RADIANS($1)) * COS(RADIANS(s.lat)) * COS(RADIANS(s.lng) - RADIANS($2)) +
					SIN(RADIANS($1)) * SIN(RADIANS(s.lat))
				)))
			)::DOUBLE PRECISION AS distance_km
		FROM store_products sp
		JOIN stores s ON s.id = sp.store_id
		WHERE s.active = TRUE
		  AND sp.product_id = $3
		  AND sp.available_stock >= $4
		  AND ($5 = '' OR s.id <> $5)
		ORDER BY distance_km ASC, sp.available_stock DESC, s.id ASC
		LIMIT $6`,
		originLat, originLng, productID, minQty, excludeStoreID, limit,
	)
	if err != nil {
		return nil, fmt.Errorf("find nearest available stores: %w", err)
	}
	defer rows.Close()

	out := make([]domain.NearestStoreMatch, 0)
	for rows.Next() {
		var m domain.NearestStoreMatch
		if err := rows.Scan(
			&m.Store.ID,
			&m.Store.Name,
			&m.Store.City,
			&m.Store.Zone,
			&m.Store.Lat,
			&m.Store.Lng,
			&m.Store.Active,
			&m.Store.CreatedAt,
			&m.ProductID,
			&m.AvailableStock,
			&m.Availability,
			&m.StockVersion,
			&m.DistanceKm,
		); err != nil {
			return nil, fmt.Errorf("scan nearest available store: %w", err)
		}
		m.DistanceKm = math.Round(m.DistanceKm*100) / 100
		out = append(out, m)
	}
	return out, rows.Err()
}
