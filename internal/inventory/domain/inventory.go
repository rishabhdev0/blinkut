// Package domain models inventory balances, reservations, and state transitions.
package domain

import (
	"fmt"
	"time"
)

const (
	ReservationActive     = "ACTIVE"
	ReservationCommitting = "COMMITTING"
	ReservationConfirmed  = "CONFIRMED"
	ReservationExpired    = "EXPIRED"
	ReservationReleased   = "RELEASED"
)

const (
	MovementSeed      = "SEED"
	MovementReserve   = "RESERVE"
	MovementConfirm   = "CONFIRM"
	MovementRelease   = "RELEASE"
	MovementExpire    = "EXPIRE"
	MovementRestock   = "RESTOCK"
	MovementEvalReset = "EVAL_RESET"
)

// Inventory tracks strongly consistent stock quantities for a (store_id, product_id) pair.
type Inventory struct {
	StoreID        string    `json:"store_id"`
	ProductID      string    `json:"product_id"`
	TotalStock     int64     `json:"total_stock"`
	AvailableStock int64     `json:"available_stock"`
	ReservedStock  int64     `json:"reserved_stock"`
	SoldStock      int64     `json:"sold_stock"`
	Version        int64     `json:"version"`
	UpdatedAt      time.Time `json:"updated_at"`
}

// HoldsInvariant reports whether total == available + reserved + sold and all counts are non-negative.
func (i Inventory) HoldsInvariant() bool {
	return i.TotalStock >= 0 &&
		i.AvailableStock >= 0 &&
		i.ReservedStock >= 0 &&
		i.SoldStock >= 0 &&
		i.TotalStock == i.AvailableStock+i.ReservedStock+i.SoldStock
}

// ReservationItem represents a single product line inside a reservation basket.
type ReservationItem struct {
	ProductID string `json:"product_id"`
	Quantity  int64  `json:"qty"`
}

// Reservation represents a time-bounded hold on inventory units.
type Reservation struct {
	ID                 string            `json:"reservation_id"`
	UserID             string            `json:"user_id"`
	StoreID            string            `json:"store_id"`
	ProductID          string            `json:"product_id"`
	Quantity           int64             `json:"qty"`
	Items              []ReservationItem `json:"items,omitempty"`
	Status             string            `json:"status"`
	OrderID            string            `json:"order_id,omitempty"`
	ExpiresAt          time.Time         `json:"expires_at"`
	CommittingDeadline *time.Time        `json:"committing_deadline,omitempty"`
	CreatedAt          time.Time         `json:"created_at"`
	UpdatedAt          time.Time         `json:"updated_at"`
}

// CanClaimForCommit checks whether a reservation may transition into COMMITTING for orderID.
func (r Reservation) CanClaimForCommit(orderID string, now time.Time) (alreadyClaimed bool, err error) {
	switch r.Status {
	case ReservationActive:
		if !r.ExpiresAt.After(now) {
			return false, fmt.Errorf("reservation expired at %s", r.ExpiresAt.Format(time.RFC3339))
		}
		return false, nil
	case ReservationCommitting:
		if r.OrderID == orderID {
			return true, nil
		}
		return false, fmt.Errorf("reservation already claimed by order %s", r.OrderID)
	default:
		return false, fmt.Errorf("cannot claim reservation in status %s", r.Status)
	}
}

// CanConfirm checks whether a reservation may transition into CONFIRMED for orderID.
func (r Reservation) CanConfirm(orderID string) (alreadyConfirmed bool, err error) {
	switch r.Status {
	case ReservationConfirmed:
		if r.OrderID == orderID || r.OrderID == "" {
			return true, nil
		}
		return false, fmt.Errorf("reservation already confirmed for order %s", r.OrderID)
	case ReservationCommitting:
		if r.OrderID != "" && r.OrderID != orderID {
			return false, fmt.Errorf("reservation belongs to order %s", r.OrderID)
		}
		return false, nil
	case ReservationActive:
		return false, nil
	default:
		return false, fmt.Errorf("cannot confirm reservation in status %s", r.Status)
	}
}

// CanRelease checks whether a reservation can be released back to available stock.
func (r Reservation) CanRelease() (alreadyReleased bool, err error) {
	switch r.Status {
	case ReservationReleased, ReservationExpired:
		return true, nil
	case ReservationActive, ReservationCommitting:
		return false, nil
	default:
		return false, fmt.Errorf("cannot release reservation in status %s", r.Status)
	}
}
