// Package seed deterministically populates 500 dark stores and 20 hot festival-drop SKUs (50,000 total drop units).
package seed

import (
	"context"
	"fmt"
	"math"

	"github.com/blinkut/blinkut/internal/catalog/domain"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	StoreCount       = 500
	HotProductCount  = 20
	HotUnitsPerStore = 5 // 500 stores * 20 hot SKUs * 5 = 50,000 festival drop units
	RegularSKUCount  = 10
	RegularUnitsEach = 40
)

type cityHub struct {
	city  string
	zones []string
	lat   float64
	lng   float64
}

var cityHubs = []cityHub{
	{city: "Bengaluru", zones: []string{"Koramangala", "Indiranagar", "HSR Layout", "Whitefield", "Jayanagar"}, lat: 12.9716, lng: 77.5946},
	{city: "Mumbai", zones: []string{"Bandra West", "Andheri East", "Powai", "Lower Parel", "Colaba"}, lat: 19.0760, lng: 72.8777},
	{city: "Delhi NCR", zones: []string{"Hauz Khas", "Cyber City", "Saket", "Noida Sec 18", "Connaught Place"}, lat: 28.6139, lng: 77.2090},
	{city: "Hyderabad", zones: []string{"Jubilee Hills", "Gachibowli", "Madhapur", "Banjara Hills", "Kondapur"}, lat: 17.3850, lng: 78.4867},
	{city: "Pune", zones: []string{"Koregaon Park", "Viman Nagar", "Baner", "Kothrud", "Wakad"}, lat: 18.5204, lng: 73.8567},
}

// BuildStores returns StoreCount deterministic dark stores distributed across Indian metro hubs.
func BuildStores() []domain.Store {
	stores := make([]domain.Store, 0, StoreCount)
	for i := 1; i <= StoreCount; i++ {
		hub := cityHubs[(i-1)%len(cityHubs)]
		zone := hub.zones[((i-1)/len(cityHubs))%len(hub.zones)]
		ring := float64((i-1)/25) * 0.008
		angle := float64(i%25) * (2 * math.Pi / 25.0)
		stores = append(stores, domain.Store{
			ID:     fmt.Sprintf("store_%03d", i),
			Name:   fmt.Sprintf("Blinkut %s Hub #%03d", zone, i),
			City:   hub.city,
			Zone:   zone,
			Lat:    hub.lat + ring*math.Cos(angle),
			Lng:    hub.lng + ring*math.Sin(angle),
			Active: true,
		})
	}
	return stores
}

// BuildProducts returns 20 hot festival-drop products plus 10 everyday quick-commerce essentials.
func BuildProducts() []domain.Product {
	hot := []struct {
		name  string
		cat   string
		unit  string
		price int64
	}{
		{"Artisan Alphonso Mango Crate", "Festival Fruit", "6 pcs", 69900},
		{"Mysore Pak Heritage Tin", "Sweets", "500 g", 44900},
		{"Filter Kaapi Brass Decoction Kit", "Beverages", "250 g + brewer", 59900},
		{"Kaju Katli Gold Leaf Box", "Sweets", "400 g", 64900},
		{"Terracotta Hand-Painted Diya Set", "Festive Decor", "12 pcs", 29900},
		{"Kashmiri Saffron Reserve Tin", "Pantry", "2 g", 79900},
		{"Masala Chai Spice Box", "Beverages", "300 g", 34900},
		{"Cold-Pressed Virgin Coconut Oil", "Pantry", "500 ml", 38900},
		{"Roasted Pistachio & Almond Jar", "Dry Fruits", "400 g", 74900},
		{"Belgian Dark Chocolate Modak Box", "Sweets", "12 pcs", 54900},
		{"Hand-Rolled Sandalwood Incense", "Festive Decor", "60 sticks", 19900},
		{"Single-Origin Nilgiri Oolong", "Beverages", "150 g", 42900},
		{"Ghee Soan Papdi Festive Pack", "Sweets", "500 g", 27900},
		{"Organic A2 Bilona Cow Ghee", "Dairy", "500 ml", 69900},
		{"Brass Pooja Thali Mini Set", "Festive Decor", "5 pcs", 89900},
		{"Crispy Namkeen Tasting Flight", "Snacks", "4 x 150 g", 32900},
		{"Spiced Rose & Almond Thandai", "Beverages", "750 ml", 39900},
		{"Handloom Cotton Table Runner", "Home", "1 pc", 79900},
		{"Cardamom & Honey Baklava Box", "Sweets", "300 g", 57900},
		{"Sparkling Kokum & Mint Cooler", "Beverages", "6 x 250 ml", 35900},
	}

	regular := []struct {
		name  string
		cat   string
		unit  string
		price int64
	}{
		{"Farm Fresh Toned Milk", "Dairy", "1 L", 6500},
		{"Sourdough Country Loaf", "Bakery", "400 g", 14500},
		{"Organic Brown Eggs", "Dairy", "6 pcs", 8900},
		{"Fresh Baby Spinach", "Produce", "200 g", 5900},
		{"Vine-Ripened Tomatoes", "Produce", "500 g", 4900},
		{"Classic Salted Butter", "Dairy", "100 g", 6200},
		{"Extra Virgin Olive Oil", "Pantry", "500 ml", 54900},
		{"Greek Strained Yogurt", "Dairy", "400 g", 12900},
		{"Arabica Cold Brew Concentrate", "Beverages", "500 ml", 29900},
		{"Himalayan Pink Salt Grinder", "Pantry", "200 g", 14900},
	}

	products := make([]domain.Product, 0, len(hot)+len(regular))
	for i, item := range hot {
		products = append(products, domain.Product{
			ID:         fmt.Sprintf("hot_%02d", i+1),
			Name:       item.name,
			Category:   item.cat,
			Unit:       item.unit,
			PricePaise: item.price,
			IsHot:      true,
		})
	}
	for i, item := range regular {
		products = append(products, domain.Product{
			ID:         fmt.Sprintf("sku_%02d", i+1),
			Name:       item.name,
			Category:   item.cat,
			Unit:       item.unit,
			PricePaise: item.price,
			IsHot:      false,
		})
	}
	return products
}

// Run idempotently seeds catalog_db and inventory_db with 500 stores and 30 SKUs (50,000 hot drop units).
func Run(ctx context.Context, catalogPool, inventoryPool *pgxpool.Pool) error {
	stores := BuildStores()
	products := BuildProducts()

	if err := seedCatalog(ctx, catalogPool, stores, products); err != nil {
		return err
	}
	if err := seedInventory(ctx, inventoryPool, stores, products); err != nil {
		return err
	}
	return nil
}

func seedCatalog(ctx context.Context, pool *pgxpool.Pool, stores []domain.Store, products []domain.Product) error {
	const batchSize = 500
	b := &pgx.Batch{}
	flush := func() error {
		if b.Len() == 0 {
			return nil
		}
		br := pool.SendBatch(ctx, b)
		for range b.Len() {
			if _, err := br.Exec(); err != nil {
				_ = br.Close()
				return fmt.Errorf("catalog seed batch exec: %w", err)
			}
		}
		b = &pgx.Batch{}
		return br.Close()
	}

	for _, s := range stores {
		b.Queue(`
			INSERT INTO stores (id, name, city, zone, lat, lng, active)
			VALUES ($1, $2, $3, $4, $5, $6, $7)
			ON CONFLICT (id) DO NOTHING
		`, s.ID, s.Name, s.City, s.Zone, s.Lat, s.Lng, s.Active)
		if b.Len() >= batchSize {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	for _, p := range products {
		b.Queue(`
			INSERT INTO products (id, name, category, unit, price_paise, is_hot, image_url)
			VALUES ($1, $2, $3, $4, $5, $6, $7)
			ON CONFLICT (id) DO NOTHING
		`, p.ID, p.Name, p.Category, p.Unit, p.PricePaise, p.IsHot, p.ImageURL)
	}
	if err := flush(); err != nil {
		return err
	}

	for _, s := range stores {
		for _, p := range products {
			stock := int64(RegularUnitsEach)
			avail := domain.AvailabilityInStock
			if p.IsHot {
				stock = HotUnitsPerStore
				avail = domain.AvailabilityLowStock
			}
			b.Queue(`
				INSERT INTO store_products (store_id, product_id, available_stock, availability, stock_version)
				VALUES ($1, $2, $3, $4, 1)
				ON CONFLICT (store_id, product_id) DO NOTHING
			`, s.ID, p.ID, stock, avail)
			if b.Len() >= batchSize {
				if err := flush(); err != nil {
					return err
				}
			}
		}
	}
	return flush()
}

func seedInventory(ctx context.Context, pool *pgxpool.Pool, stores []domain.Store, products []domain.Product) error {
	const batchSize = 500
	b := &pgx.Batch{}
	flush := func() error {
		if b.Len() == 0 {
			return nil
		}
		br := pool.SendBatch(ctx, b)
		for range b.Len() {
			if _, err := br.Exec(); err != nil {
				_ = br.Close()
				return fmt.Errorf("inventory seed batch exec: %w", err)
			}
		}
		b = &pgx.Batch{}
		return br.Close()
	}

	for _, s := range stores {
		for _, p := range products {
			stock := int64(RegularUnitsEach)
			if p.IsHot {
				stock = HotUnitsPerStore
			}
			b.Queue(`
				INSERT INTO inventory (store_id, product_id, total_stock, available_stock, reserved_stock, sold_stock, version)
				VALUES ($1, $2, $3, $3, 0, 0, 1)
				ON CONFLICT (store_id, product_id) DO NOTHING
			`, s.ID, p.ID, stock)
			if b.Len() >= batchSize {
				if err := flush(); err != nil {
					return err
				}
			}
		}
	}
	return flush()
}
