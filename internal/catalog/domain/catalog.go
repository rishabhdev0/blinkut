// Package domain models dark stores, catalog products, and read-side availability.
package domain

import "time"

const (
	AvailabilityInStock  = "IN_STOCK"
	AvailabilityLowStock = "LOW_STOCK"
	AvailabilitySoldOut  = "SOLD_OUT"
)

// Store represents a Blinkut dark store hub.
type Store struct {
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	City      string    `json:"city"`
	Zone      string    `json:"zone"`
	Lat       float64   `json:"lat"`
	Lng       float64   `json:"lng"`
	Active    bool      `json:"active"`
	CreatedAt time.Time `json:"created_at"`
}

// Product defines canonical catalog item metadata owned by Catalog Service.
type Product struct {
	ID         string    `json:"id"`
	Name       string    `json:"name"`
	Category   string    `json:"category"`
	Unit       string    `json:"unit"`
	PricePaise int64     `json:"price_paise"`
	IsHot      bool      `json:"is_hot"`
	ImageURL   string    `json:"image_url,omitempty"`
	CreatedAt  time.Time `json:"created_at"`
}

// StoreProductView is the CQRS read representation served on GET /api/stores/:storeId/products.
type StoreProductView struct {
	StoreID        string    `json:"store_id"`
	ProductID      string    `json:"product_id"`
	Name           string    `json:"name"`
	Category       string    `json:"category"`
	Unit           string    `json:"unit"`
	PricePaise     int64     `json:"price_paise"`
	Price          float64   `json:"price"`
	IsHot          bool      `json:"is_hot"`
	ImageURL       string    `json:"image_url,omitempty"`
	AvailableStock int64     `json:"available_stock"`
	Availability   string    `json:"availability"`
	StockVersion   int64     `json:"stock_version"`
	UpdatedAt      time.Time `json:"updated_at"`
}

// NearestStoreMatch identifies a nearby dark store holding available stock for a requested SKU.
type NearestStoreMatch struct {
	Store          Store   `json:"store"`
	ProductID      string  `json:"product_id"`
	AvailableStock int64   `json:"available_stock"`
	Availability   string  `json:"availability"`
	StockVersion   int64   `json:"stock_version"`
	DistanceKm     float64 `json:"distance_km"`
}

// ComputeAvailability maps stock quantity to the public availability tier.
func ComputeAvailability(stock int64) string {
	switch {
	case stock <= 0:
		return AvailabilitySoldOut
	case stock <= 5:
		return AvailabilityLowStock
	default:
		return AvailabilityInStock
	}
}
