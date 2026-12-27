package domain_test

import (
	"testing"
	"time"

	"github.com/blinkut/blinkut/internal/inventory/domain"
)

func TestInventoryHoldsInvariant(t *testing.T) {
	tests := []struct {
		name string
		inv  domain.Inventory
		want bool
	}{
		{
			name: "valid balanced inventory",
			inv:  domain.Inventory{TotalStock: 1000, AvailableStock: 700, ReservedStock: 200, SoldStock: 100},
			want: true,
		},
		{
			name: "sum mismatch violates invariant",
			inv:  domain.Inventory{TotalStock: 1000, AvailableStock: 700, ReservedStock: 200, SoldStock: 101},
			want: false,
		},
		{
			name: "negative available violates invariant",
			inv:  domain.Inventory{TotalStock: 100, AvailableStock: -1, ReservedStock: 101, SoldStock: 0},
			want: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.inv.HoldsInvariant(); got != tc.want {
				t.Fatalf("HoldsInvariant() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestReservationStateTransitions(t *testing.T) {
	now := time.Now().UTC()

	t.Run("CanClaimForCommit", func(t *testing.T) {
		cases := []struct {
			name        string
			res         domain.Reservation
			orderID     string
			wantAlready bool
			wantErr     bool
		}{
			{
				name:    "active valid TTL",
				res:     domain.Reservation{Status: domain.ReservationActive, ExpiresAt: now.Add(time.Minute)},
				orderID: "ord_1",
			},
			{
				name:    "active expired TTL",
				res:     domain.Reservation{Status: domain.ReservationActive, ExpiresAt: now.Add(-time.Second)},
				orderID: "ord_1",
				wantErr: true,
			},
			{
				name:        "committing idempotent same order",
				res:         domain.Reservation{Status: domain.ReservationCommitting, OrderID: "ord_1"},
				orderID:     "ord_1",
				wantAlready: true,
			},
			{
				name:    "committing different order rejected",
				res:     domain.Reservation{Status: domain.ReservationCommitting, OrderID: "ord_2"},
				orderID: "ord_1",
				wantErr: true,
			},
			{
				name:    "expired rejected",
				res:     domain.Reservation{Status: domain.ReservationExpired},
				orderID: "ord_1",
				wantErr: true,
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				already, err := tc.res.CanClaimForCommit(tc.orderID, now)
				if (err != nil) != tc.wantErr {
					t.Fatalf("err = %v, wantErr = %v", err, tc.wantErr)
				}
				if already != tc.wantAlready {
					t.Fatalf("already = %v, want %v", already, tc.wantAlready)
				}
			})
		}
	})

	t.Run("CanConfirm", func(t *testing.T) {
		cases := []struct {
			name        string
			res         domain.Reservation
			orderID     string
			wantAlready bool
			wantErr     bool
		}{
			{
				name:    "committing matching order",
				res:     domain.Reservation{Status: domain.ReservationCommitting, OrderID: "ord_1"},
				orderID: "ord_1",
			},
			{
				name:        "confirmed idempotent",
				res:         domain.Reservation{Status: domain.ReservationConfirmed, OrderID: "ord_1"},
				orderID:     "ord_1",
				wantAlready: true,
			},
			{
				name:    "expired rejected",
				res:     domain.Reservation{Status: domain.ReservationExpired},
				orderID: "ord_1",
				wantErr: true,
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				already, err := tc.res.CanConfirm(tc.orderID)
				if (err != nil) != tc.wantErr {
					t.Fatalf("err = %v, wantErr = %v", err, tc.wantErr)
				}
				if already != tc.wantAlready {
					t.Fatalf("already = %v, want %v", already, tc.wantAlready)
				}
			})
		}
	})

	t.Run("CanRelease", func(t *testing.T) {
		cases := []struct {
			name        string
			status      string
			wantAlready bool
			wantErr     bool
		}{
			{name: "active", status: domain.ReservationActive},
			{name: "committing", status: domain.ReservationCommitting},
			{name: "already released", status: domain.ReservationReleased, wantAlready: true},
			{name: "already expired", status: domain.ReservationExpired, wantAlready: true},
			{name: "confirmed cannot release", status: domain.ReservationConfirmed, wantErr: true},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				already, err := (domain.Reservation{Status: tc.status}).CanRelease()
				if (err != nil) != tc.wantErr {
					t.Fatalf("err = %v, wantErr = %v", err, tc.wantErr)
				}
				if already != tc.wantAlready {
					t.Fatalf("already = %v, want %v", already, tc.wantAlready)
				}
			})
		}
	})
}
