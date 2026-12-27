// Package reconciliation audits inventory invariants, cross-service sales parity, and stale sagas.
package reconciliation

import (
	"context"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
)

// DriftFinding describes a mismatch detected during cross-service audit.
type DriftFinding struct {
	StoreID   string `json:"store_id"`
	ProductID string `json:"product_id"`
	Kind      string `json:"kind"`
	Expected  int64  `json:"expected"`
	Actual    int64  `json:"actual"`
}

// Report summarizes an inventory & order reconciliation run.
type Report struct {
	TotalInventoryRows  int            `json:"total_inventory_rows"`
	InvariantViolations int            `json:"invariant_violations"`
	ReservationDrifts   int            `json:"reservation_drifts"`
	SoldOrderDrifts     int            `json:"sold_order_drifts"`
	CatalogLaggingRows  int            `json:"catalog_lagging_rows"`
	Findings            []DriftFinding `json:"findings,omitempty"`
}

// Healthy reports whether zero invariant or cross-service drifts were found.
func (r Report) Healthy() bool {
	return r.InvariantViolations == 0 && r.ReservationDrifts == 0 && r.SoldOrderDrifts == 0
}

// Auditor compares inventory_db, order_db, and catalog_db read state without mutating stock.
type Auditor struct {
	invPool *pgxpool.Pool
	ordPool *pgxpool.Pool
	catPool *pgxpool.Pool
}

// NewAuditor constructs an Auditor across service databases.
func NewAuditor(invPool, ordPool, catPool *pgxpool.Pool) *Auditor {
	return &Auditor{invPool: invPool, ordPool: ordPool, catPool: catPool}
}

// Audit executes invariant, active-reservation parity, confirmed-order parity, and projection lag checks.
func (a *Auditor) Audit(ctx context.Context) (Report, error) {
	var rep Report

	if err := a.invPool.QueryRow(ctx, `SELECT COUNT(*) FROM inventory`).Scan(&rep.TotalInventoryRows); err != nil {
		return rep, fmt.Errorf("count inventory rows: %w", err)
	}

	// 1. Single-table conservation law: total = available + reserved + sold
	rows, err := a.invPool.Query(ctx, `
		SELECT store_id, product_id, total_stock, available_stock + reserved_stock + sold_stock AS sum_stock
		FROM inventory
		WHERE available_stock < 0
		   OR reserved_stock < 0
		   OR sold_stock < 0
		   OR total_stock <> (available_stock + reserved_stock + sold_stock)
	`)
	if err != nil {
		return rep, fmt.Errorf("query inventory invariants: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var f DriftFinding
		if err := rows.Scan(&f.StoreID, &f.ProductID, &f.Expected, &f.Actual); err != nil {
			return rep, fmt.Errorf("scan invariant finding: %w", err)
		}
		f.Kind = "INVENTORY_CONSERVATION_VIOLATION"
		rep.InvariantViolations++
		rep.Findings = append(rep.Findings, f)
	}
	if err := rows.Err(); err != nil {
		return rep, err
	}

	// 2. inventory.reserved_stock == SUM(ACTIVE + COMMITTING reservation_items)
	resRows, err := a.invPool.Query(ctx, `
		WITH active_items AS (
			SELECT
				r.store_id,
				COALESCE(ri.product_id, r.product_id) AS product_id,
				SUM(COALESCE(ri.quantity, r.quantity))::BIGINT AS active_sum
			FROM reservations r
			LEFT JOIN reservation_items ri
			  ON ri.reservation_id = r.id
			WHERE r.status IN ('ACTIVE', 'COMMITTING')
			GROUP BY r.store_id, COALESCE(ri.product_id, r.product_id)
		)
		SELECT i.store_id, i.product_id, i.reserved_stock, COALESCE(a.active_sum, 0)::BIGINT AS active_sum
		FROM inventory i
		LEFT JOIN active_items a
		  ON a.store_id = i.store_id
		 AND a.product_id = i.product_id
		WHERE i.reserved_stock <> COALESCE(a.active_sum, 0)
	`)
	if err != nil {
		return rep, fmt.Errorf("query reservation parity: %w", err)
	}
	defer resRows.Close()
	for resRows.Next() {
		var f DriftFinding
		if err := resRows.Scan(&f.StoreID, &f.ProductID, &f.Expected, &f.Actual); err != nil {
			return rep, fmt.Errorf("scan reservation drift: %w", err)
		}
		f.Kind = "RESERVED_STOCK_MISMATCH"
		rep.ReservationDrifts++
		rep.Findings = append(rep.Findings, f)
	}
	if err := resRows.Err(); err != nil {
		return rep, err
	}

	// 3. inventory.sold_stock vs confirmed order items across order_db (when orderPool provided)
	if a.ordPool != nil {
		confirmedByPair := make(map[string]int64)
		ordRows, err := a.ordPool.Query(ctx, `
			SELECT o.store_id, oi.product_id, COALESCE(SUM(oi.quantity), 0)::BIGINT
			FROM orders o
			JOIN order_items oi ON oi.order_id = o.id
			WHERE o.status = 'CONFIRMED'
			GROUP BY o.store_id, oi.product_id
		`)
		if err != nil {
			return rep, fmt.Errorf("query confirmed orders: %w", err)
		}
		defer ordRows.Close()
		for ordRows.Next() {
			var sid, pid string
			var qty int64
			if err := ordRows.Scan(&sid, &pid, &qty); err != nil {
				return rep, fmt.Errorf("scan confirmed orders: %w", err)
			}
			confirmedByPair[sid+":"+pid] = qty
		}
		if err := ordRows.Err(); err != nil {
			return rep, err
		}

		// Compare only against pairs with sold_stock > 0 or confirmed orders > 0
		soldRows, err := a.invPool.Query(ctx, `
			SELECT store_id, product_id, sold_stock
			FROM inventory
			WHERE sold_stock > 0
		`)
		if err != nil {
			return rep, fmt.Errorf("query sold inventory: %w", err)
		}
		defer soldRows.Close()
		for soldRows.Next() {
			var sid, pid string
			var sold int64
			if err := soldRows.Scan(&sid, &pid, &sold); err != nil {
				return rep, fmt.Errorf("scan sold inventory: %w", err)
			}
			ordQty := confirmedByPair[sid+":"+pid]
			delete(confirmedByPair, sid+":"+pid)
			if sold != ordQty {
				rep.SoldOrderDrifts++
				rep.Findings = append(rep.Findings, DriftFinding{
					StoreID:   sid,
					ProductID: pid,
					Kind:      "SOLD_VS_CONFIRMED_ORDERS_MISMATCH",
					Expected:  ordQty,
					Actual:    sold,
				})
			}
		}
		if err := soldRows.Err(); err != nil {
			return rep, err
		}
		for key, ordQty := range confirmedByPair {
			if ordQty <= 0 {
				continue
			}
			sid, pid, _ := strings.Cut(key, ":")
			rep.SoldOrderDrifts++
			rep.Findings = append(rep.Findings, DriftFinding{
				StoreID:   sid,
				ProductID: pid,
				Kind:      "SOLD_VS_CONFIRMED_ORDERS_MISMATCH",
				Expected:  ordQty,
				Actual:    0,
			})
		}
	}

	// 4. Optional projection freshness check against catalog_db
	if a.catPool != nil {
		invMap := make(map[string]int64)
		invRows, err := a.invPool.Query(ctx, `SELECT store_id, product_id, available_stock FROM inventory`)
		if err != nil {
			return rep, fmt.Errorf("query inventory stock for projection parity: %w", err)
		}
		defer invRows.Close()
		for invRows.Next() {
			var sid, pid string
			var avail int64
			if err := invRows.Scan(&sid, &pid, &avail); err != nil {
				return rep, err
			}
			invMap[sid+":"+pid] = avail
		}
		if err := invRows.Err(); err != nil {
			return rep, err
		}

		catRows, err := a.catPool.Query(ctx, `SELECT store_id, product_id, available_stock FROM store_products`)
		if err != nil {
			return rep, fmt.Errorf("query catalog store_products: %w", err)
		}
		defer catRows.Close()
		for catRows.Next() {
			var sid, pid string
			var avail int64
			if err := catRows.Scan(&sid, &pid, &avail); err != nil {
				return rep, err
			}
			if expected, ok := invMap[sid+":"+pid]; ok && expected != avail {
				rep.CatalogLaggingRows++
			}
		}
		if err := catRows.Err(); err != nil {
			return rep, err
		}
	}

	return rep, nil
}
