// Package application implements atomic inventory reservations, commits, releases, and expiry.
package application

import (
	"context"
	"sort"
	"strings"
	"time"

	"github.com/blinkut/blinkut/internal/inventory/domain"
	apperr "github.com/blinkut/blinkut/pkg/errors"
)

// Store defines atomic transactional operations against inventory_db.
type Store interface {
	ReserveStock(ctx context.Context, params ReserveParams) (domain.Reservation, domain.Inventory, error)
	ReserveBasket(ctx context.Context, params ReserveParams) (domain.Reservation, []domain.Inventory, error)
	ClaimForCommit(ctx context.Context, reservationID, userID, orderID string, committingTTL time.Duration) (domain.Reservation, error)
	ConfirmReservation(ctx context.Context, reservationID, orderID, correlationID string) (domain.Reservation, domain.Inventory, error)
	ReleaseReservation(ctx context.Context, reservationID, actorUserID, correlationID string) (domain.Reservation, domain.Inventory, error)
	GetReservation(ctx context.Context, reservationID string) (domain.Reservation, error)
	GetInventory(ctx context.Context, storeID, productID string) (domain.Inventory, error)
	ExpireBatch(ctx context.Context, batchSize int32) (int, error)
	ResetEvalStock(ctx context.Context, storeID, productID string, stock int64, correlationID string) (domain.Inventory, error)
	Restock(ctx context.Context, storeID, productID string, delta int64, correlationID string) (domain.Inventory, error)
	ListInvariantViolations(ctx context.Context) ([]domain.Inventory, error)
}

// ReserveItem specifies one SKU and quantity inside an atomic basket reservation.
type ReserveItem struct {
	ProductID string `json:"product_id"`
	Quantity  int64  `json:"qty"`
}

// ReserveParams carries validated inputs for a stock reservation transaction.
type ReserveParams struct {
	ReservationID    string
	UserID           string
	StoreID          string
	ProductID        string
	Quantity         int64
	Items            []ReserveItem
	TTL              time.Duration
	CorrelationID    string
	UserMaxActiveQty int64
	IdempotencyKey   string
}

// Service coordinates inventory operations and enforces input/ownership validation.
type Service struct {
	store         Store
	reserveTTL    time.Duration
	committingTTL time.Duration
	idGen         func() string
	dropStartsAt  time.Time
	maxUserQty    int64
}

// NewService constructs an Inventory Service.
func NewService(store Store, reserveTTL, committingTTL time.Duration, idGen func() string) *Service {
	if reserveTTL <= 0 {
		reserveTTL = 5 * time.Minute
	}
	if committingTTL <= 0 {
		committingTTL = 15 * time.Minute
	}
	return &Service{
		store:         store,
		reserveTTL:    reserveTTL,
		committingTTL: committingTTL,
		idGen:         idGen,
	}
}

// WithDropPolicy enforces an optional festival drop start window and per-user reservation cap.
func (s *Service) WithDropPolicy(dropStartsAt time.Time, maxUserQty int64) *Service {
	s.dropStartsAt = dropStartsAt.UTC()
	if maxUserQty > 0 {
		s.maxUserQty = maxUserQty
	}
	return s
}

// ReserveStock atomically reserves qty units for userID at (storeID, productID).
func (s *Service) ReserveStock(ctx context.Context, userID, storeID, productID string, qty int64, correlationID string, idemKey ...string) (domain.Reservation, domain.Inventory, error) {
	productID = strings.TrimSpace(productID)
	if strings.TrimSpace(storeID) == "" || productID == "" {
		if strings.TrimSpace(userID) == "" {
			return domain.Reservation{}, domain.Inventory{}, apperr.Unauthorized("UNAUTHORIZED", "Authenticated user required.")
		}
		return domain.Reservation{}, domain.Inventory{}, apperr.BadRequest("INVALID_INPUT", "store_id and product_id are required.")
	}
	res, invs, err := s.ReserveBasket(ctx, userID, storeID, []ReserveItem{{ProductID: productID, Quantity: qty}}, correlationID, idemKey...)
	if err != nil {
		return domain.Reservation{}, domain.Inventory{}, err
	}
	var primary domain.Inventory
	if len(invs) > 0 {
		primary = invs[0]
	}
	return res, primary, nil
}

// ReserveBasket atomically reserves one or more SKUs inside storeID in deterministic product_id order.
func (s *Service) ReserveBasket(ctx context.Context, userID, storeID string, rawItems []ReserveItem, correlationID string, idemKey ...string) (domain.Reservation, []domain.Inventory, error) {
	storeID = strings.TrimSpace(storeID)
	userID = strings.TrimSpace(userID)
	if userID == "" {
		return domain.Reservation{}, nil, apperr.Unauthorized("UNAUTHORIZED", "Authenticated user required.")
	}
	if storeID == "" || len(rawItems) == 0 {
		return domain.Reservation{}, nil, apperr.BadRequest("INVALID_INPUT", "store_id and at least one item are required.")
	}

	merged := make(map[string]int64, len(rawItems))
	for _, it := range rawItems {
		pid := strings.TrimSpace(it.ProductID)
		if pid == "" {
			return domain.Reservation{}, nil, apperr.BadRequest("INVALID_INPUT", "product_id is required for every reservation item.")
		}
		if it.Quantity <= 0 {
			return domain.Reservation{}, nil, apperr.BadRequest("INVALID_QUANTITY", "qty must be greater than 0.")
		}
		merged[pid] += it.Quantity
	}

	items := make([]ReserveItem, 0, len(merged))
	var totalQty int64
	for pid, q := range merged {
		items = append(items, ReserveItem{ProductID: pid, Quantity: q})
		totalQty += q
	}
	sort.Slice(items, func(i, j int) bool {
		return items[i].ProductID < items[j].ProductID
	})

	if !s.dropStartsAt.IsZero() && time.Now().UTC().Before(s.dropStartsAt) {
		return domain.Reservation{}, nil, apperr.Conflict("DROP_NOT_LIVE", "Festival drop countdown has not started yet.")
	}

	params := ReserveParams{
		ReservationID:    s.idGen(),
		UserID:           userID,
		StoreID:          storeID,
		ProductID:        items[0].ProductID,
		Quantity:         totalQty,
		Items:            items,
		TTL:              s.reserveTTL,
		CorrelationID:    correlationID,
		UserMaxActiveQty: s.maxUserQty,
	}
	if len(idemKey) > 0 {
		params.IdempotencyKey = strings.TrimSpace(idemKey[0])
	}
	return s.store.ReserveBasket(ctx, params)
}

// GetReservation returns reservation details when owned by actorUserID.
func (s *Service) GetReservation(ctx context.Context, reservationID, actorUserID string) (domain.Reservation, error) {
	reservationID = strings.TrimSpace(reservationID)
	if reservationID == "" {
		return domain.Reservation{}, apperr.BadRequest("INVALID_RESERVATION_ID", "reservation_id is required.")
	}
	res, err := s.store.GetReservation(ctx, reservationID)
	if err != nil {
		return domain.Reservation{}, err
	}
	if actorUserID != "" && res.UserID != actorUserID {
		return domain.Reservation{}, apperr.Forbidden("FORBIDDEN", "Reservation belongs to another user.")
	}
	return res, nil
}

// ClaimForCommit transitions an ACTIVE reservation to COMMITTING for orderID.
func (s *Service) ClaimForCommit(ctx context.Context, reservationID, userID, orderID string) (domain.Reservation, error) {
	reservationID = strings.TrimSpace(reservationID)
	orderID = strings.TrimSpace(orderID)
	if reservationID == "" || userID == "" || orderID == "" {
		return domain.Reservation{}, apperr.BadRequest("INVALID_CLAIM_INPUT", "reservation_id, user_id, and order_id are required.")
	}
	return s.store.ClaimForCommit(ctx, reservationID, userID, orderID, s.committingTTL)
}

// ConfirmReservation converts reserved units to sold units once payment succeeds.
func (s *Service) ConfirmReservation(ctx context.Context, reservationID, orderID, correlationID string) (domain.Reservation, domain.Inventory, error) {
	reservationID = strings.TrimSpace(reservationID)
	orderID = strings.TrimSpace(orderID)
	if reservationID == "" || orderID == "" {
		return domain.Reservation{}, domain.Inventory{}, apperr.BadRequest("INVALID_CONFIRM_INPUT", "reservation_id and order_id are required.")
	}
	return s.store.ConfirmReservation(ctx, reservationID, orderID, correlationID)
}

// ReleaseReservation returns reserved units back to available stock.
func (s *Service) ReleaseReservation(ctx context.Context, reservationID, actorUserID, correlationID string) (domain.Reservation, domain.Inventory, error) {
	reservationID = strings.TrimSpace(reservationID)
	if reservationID == "" {
		return domain.Reservation{}, domain.Inventory{}, apperr.BadRequest("INVALID_RESERVATION_ID", "reservation_id is required.")
	}
	return s.store.ReleaseReservation(ctx, reservationID, actorUserID, correlationID)
}

// ResetEvalStock atomically sets test stock for (storeID, productID) and clears stale holds.
func (s *Service) ResetEvalStock(ctx context.Context, storeID, productID string, stock int64, correlationID string) (domain.Inventory, error) {
	storeID = strings.TrimSpace(storeID)
	productID = strings.TrimSpace(productID)
	if storeID == "" || productID == "" {
		return domain.Inventory{}, apperr.BadRequest("INVALID_INPUT", "store_id and product_id are required.")
	}
	if stock < 0 {
		return domain.Inventory{}, apperr.BadRequest("INVALID_STOCK", "stock cannot be negative.")
	}
	return s.store.ResetEvalStock(ctx, storeID, productID, stock, correlationID)
}

// Restock adds delta units to total and available stock for (storeID, productID).
func (s *Service) Restock(ctx context.Context, storeID, productID string, delta int64, correlationID string) (domain.Inventory, error) {
	storeID = strings.TrimSpace(storeID)
	productID = strings.TrimSpace(productID)
	if storeID == "" || productID == "" {
		return domain.Inventory{}, apperr.BadRequest("INVALID_INPUT", "store_id and product_id are required.")
	}
	if delta <= 0 {
		return domain.Inventory{}, apperr.BadRequest("INVALID_RESTOCK_QTY", "quantity must be greater than 0.")
	}
	if delta > 10000 {
		return domain.Inventory{}, apperr.BadRequest("INVALID_RESTOCK_QTY", "quantity cannot exceed 10000 units per request.")
	}
	return s.store.Restock(ctx, storeID, productID, delta, correlationID)
}

// ExpireBatch releases up to batchSize expired ACTIVE or timed-out COMMITTING reservations.
func (s *Service) ExpireBatch(ctx context.Context, batchSize int32) (int, error) {
	if batchSize <= 0 {
		batchSize = 100
	}
	return s.store.ExpireBatch(ctx, batchSize)
}

// ListInvariantViolations returns any inventory rows violating the conservation equation.
func (s *Service) ListInvariantViolations(ctx context.Context) ([]domain.Inventory, error) {
	return s.store.ListInvariantViolations(ctx)
}
