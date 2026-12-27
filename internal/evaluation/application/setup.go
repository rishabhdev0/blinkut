// Package application implements the env-gated evaluation setup workflow.
package application

import (
	"context"
	"fmt"
	"strings"

	authapp "github.com/blinkut/blinkut/internal/auth/application"
	apperr "github.com/blinkut/blinkut/pkg/errors"
)

// InventoryResetter resets stock and clears active reservations in Inventory Service.
type InventoryResetter interface {
	ResetEvalStock(ctx context.Context, storeID, productID string, stock int64) (int64, error)
}

// CatalogSeeder seeds store, product, and read-model stock in Catalog Service.
type CatalogSeeder interface {
	SeedEvalPair(ctx context.Context, storeID, productID string, stock, stockVersion int64) error
}

// OrderResetter clears prior orders for an evaluation (store_id, product_id) pair.
type OrderResetter interface {
	ResetEvalOrders(ctx context.Context, storeID, productID string) error
}

// EvalUserIssuer mints valid JWTs for evaluation test runs.
type EvalUserIssuer interface {
	IssueEvalUsers(count int) ([]authapp.EvalUser, error)
}

// SetupInput matches POST /api/eval/setup contract.
type SetupInput struct {
	StoreID   string `json:"store_id"`
	ProductID string `json:"product_id"`
	Stock     int64  `json:"stock"`
	Users     int    `json:"users"`
}

// SetupResult matches POST /api/eval/setup response contract.
type SetupResult struct {
	Users []authapp.EvalUser `json:"users"`
}

// SetupService coordinates deterministic seeding across Inventory, Catalog, Order, and Auth.
type SetupService struct {
	inventory InventoryResetter
	catalog   CatalogSeeder
	orders    OrderResetter
	issuer    EvalUserIssuer
}

// NewSetupService constructs a SetupService.
func NewSetupService(inventory InventoryResetter, catalog CatalogSeeder, issuer EvalUserIssuer) *SetupService {
	return &SetupService{
		inventory: inventory,
		catalog:   catalog,
		issuer:    issuer,
	}
}

// WithOrderResetter configures Order Service cleanup when eval pairs are reset.
func (s *SetupService) WithOrderResetter(orders OrderResetter) *SetupService {
	s.orders = orders
	return s
}

// Setup resets inventory/orders for (store_id, product_id), syncs catalog read state, and issues user JWTs.
func (s *SetupService) Setup(ctx context.Context, in SetupInput) (SetupResult, error) {
	storeID := strings.TrimSpace(in.StoreID)
	productID := strings.TrimSpace(in.ProductID)
	if storeID == "" || productID == "" {
		return SetupResult{}, apperr.BadRequest("INVALID_EVAL_SETUP", "store_id and product_id are required.")
	}
	if in.Stock < 0 {
		return SetupResult{}, apperr.BadRequest("INVALID_STOCK", "stock must be >= 0.")
	}
	if in.Users < 0 || in.Users > 20000 {
		return SetupResult{}, apperr.BadRequest("INVALID_USERS", "users must be between 0 and 20000.")
	}

	if s.orders != nil {
		if err := s.orders.ResetEvalOrders(ctx, storeID, productID); err != nil {
			return SetupResult{}, fmt.Errorf("reset eval orders: %w", err)
		}
	}
	version, err := s.inventory.ResetEvalStock(ctx, storeID, productID, in.Stock)
	if err != nil {
		return SetupResult{}, fmt.Errorf("reset eval inventory: %w", err)
	}
	if err := s.catalog.SeedEvalPair(ctx, storeID, productID, in.Stock, version); err != nil {
		return SetupResult{}, fmt.Errorf("seed eval catalog: %w", err)
	}

	users, err := s.issuer.IssueEvalUsers(in.Users)
	if err != nil {
		return SetupResult{}, fmt.Errorf("issue eval users: %w", err)
	}
	return SetupResult{Users: users}, nil
}
