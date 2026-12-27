// Package postgres implements atomic inventory_db transactions using sqlc and pgx.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/blinkut/blinkut/internal/inventory/application"
	"github.com/blinkut/blinkut/internal/inventory/domain"
	"github.com/blinkut/blinkut/internal/inventory/repository/postgres/sqlcdb"
	"github.com/blinkut/blinkut/pkg/database"
	apperr "github.com/blinkut/blinkut/pkg/errors"
	"github.com/blinkut/blinkut/pkg/outbox"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Store implements atomic stock reservation, confirmation, release, and TTL expiry against inventory_db.
type Store struct {
	pool *pgxpool.Pool
	q    *sqlcdb.Queries
}

// NewStore constructs a PostgreSQL-backed inventory Store.
func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{
		pool: pool,
		q:    sqlcdb.New(pool),
	}
}

// ReserveStock atomically decrements available_stock, creates the reservation, and writes an outbox event.
func (s *Store) ReserveStock(ctx context.Context, params application.ReserveParams) (domain.Reservation, domain.Inventory, error) {
	if len(params.Items) == 0 && params.ProductID != "" {
		params.Items = []application.ReserveItem{{ProductID: params.ProductID, Quantity: params.Quantity}}
	}
	res, invs, err := s.ReserveBasket(ctx, params)
	if err != nil {
		return domain.Reservation{}, domain.Inventory{}, err
	}
	var primary domain.Inventory
	if len(invs) > 0 {
		primary = invs[0]
	}
	return res, primary, nil
}

// ReserveBasket atomically reserves one or more SKUs inside a single transaction in sorted product order.
func (s *Store) ReserveBasket(ctx context.Context, params application.ReserveParams) (domain.Reservation, []domain.Inventory, error) {
	items := normalizeReserveItems(params)
	if len(items) == 0 {
		return domain.Reservation{}, nil, apperr.BadRequest("INVALID_INPUT", "At least one reservation item is required.")
	}

	var totalQty int64
	for _, it := range items {
		totalQty += it.Quantity
	}

	var res domain.Reservation
	var invs []domain.Inventory

	err := database.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		q := s.q.WithTx(tx)

		if key := params.IdempotencyKey; key != "" {
			// Serialize retries carrying the same idempotency key per user.
			if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext($1), hashtext($2))`, params.UserID, key); err != nil {
				return fmt.Errorf("lock idempotency key: %w", err)
			}

			var id string
			err := tx.QueryRow(ctx, `SELECT reservation_id FROM reservation_idempotency WHERE user_id = $1 AND idem_key = $2`, params.UserID, key).Scan(&id)
			if err == nil {
				old, err := q.GetReservation(ctx, id)
				if err != nil {
					return fmt.Errorf("get previous reservation: %w", err)
				}
				oldItems, err := loadReservationItemsTx(ctx, tx, old.ID, old.ProductID, old.Quantity)
				if err != nil {
					return fmt.Errorf("load previous reservation items: %w", err)
				}
				if old.StoreID != params.StoreID || !reservationItemsMatch(oldItems, items) {
					return apperr.Conflict("IDEMPOTENCY_KEY_REUSED", "Key was used for a different request.")
				}
				prevInvs := make([]domain.Inventory, 0, len(oldItems))
				for _, it := range oldItems {
					stock, err := q.GetInventory(ctx, sqlcdb.GetInventoryParams{StoreID: old.StoreID, ProductID: it.ProductID})
					if err != nil {
						return fmt.Errorf("get inventory: %w", err)
					}
					prevInvs = append(prevInvs, toDomainInventory(stock))
				}
				res = toDomainReservation(old)
				res.Items = oldItems
				invs = prevInvs
				return nil
			}
			if !errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("find idempotency key: %w", err)
			}
		}

		if params.UserMaxActiveQty > 0 {
			for _, it := range items {
				if _, lockErr := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext($1 || ':' || $2))`, params.UserID, it.ProductID); lockErr != nil {
					return fmt.Errorf("acquire user cap lock: %w", lockErr)
				}
				var existingQty int64
				if sumErr := tx.QueryRow(ctx, `
					SELECT COALESCE(SUM(ri.quantity), 0)::BIGINT
					FROM reservation_items ri
					JOIN reservations r ON r.id = ri.reservation_id
					WHERE r.user_id = $1
					  AND ri.product_id = $2
					  AND (r.status IN ('COMMITTING', 'CONFIRMED') OR (r.status = 'ACTIVE' AND r.expires_at > NOW()))`,
					params.UserID, it.ProductID,
				).Scan(&existingQty); sumErr != nil {
					return fmt.Errorf("sum user product quantity: %w", sumErr)
				}
				if existingQty+it.Quantity > params.UserMaxActiveQty {
					return apperr.Conflict("PER_USER_CAP_EXCEEDED", fmt.Sprintf("Per-user cap is %d unit(s) for %s.", params.UserMaxActiveQty, it.ProductID))
				}
			}
		}

		updatedInvs := make([]domain.Inventory, 0, len(items))
		domainItems := make([]domain.ReservationItem, 0, len(items))
		for _, it := range items {
			invRow, err := q.ReserveInventoryStock(ctx, sqlcdb.ReserveInventoryStockParams{
				AvailableStock: it.Quantity,
				StoreID:        params.StoreID,
				ProductID:      it.ProductID,
			})
			if err != nil {
				if errors.Is(err, pgx.ErrNoRows) {
					if _, getErr := q.GetInventory(ctx, sqlcdb.GetInventoryParams{
						StoreID:   params.StoreID,
						ProductID: it.ProductID,
					}); errors.Is(getErr, pgx.ErrNoRows) {
						return apperr.NotFound("INVENTORY_NOT_FOUND", fmt.Sprintf("Product %s is not stocked at this store.", it.ProductID))
					}
					return apperr.Conflict("INSUFFICIENT_STOCK", fmt.Sprintf("Requested quantity for %s is unavailable.", it.ProductID))
				}
				return fmt.Errorf("reserve inventory stock %s: %w", it.ProductID, err)
			}
			updatedInvs = append(updatedInvs, toDomainInventory(invRow))
			domainItems = append(domainItems, domain.ReservationItem{ProductID: it.ProductID, Quantity: it.Quantity})
		}

		resRow, err := q.InsertReservation(ctx, sqlcdb.InsertReservationParams{
			ID:        params.ReservationID,
			UserID:    params.UserID,
			StoreID:   params.StoreID,
			ProductID: items[0].ProductID,
			Quantity:  totalQty,
			Status:    domain.ReservationActive,
			TtlMs:     max(params.TTL.Milliseconds(), 1),
		})
		if err != nil {
			return fmt.Errorf("insert reservation: %w", err)
		}

		for idx, it := range items {
			if err := q.InsertReservationItem(ctx, sqlcdb.InsertReservationItemParams{
				ReservationID: resRow.ID,
				ProductID:     it.ProductID,
				Quantity:      it.Quantity,
			}); err != nil {
				return fmt.Errorf("insert reservation item %s: %w", it.ProductID, err)
			}

			if err := q.InsertMovement(ctx, sqlcdb.InsertMovementParams{
				ID:            "mov_" + uuid.NewString(),
				StoreID:       params.StoreID,
				ProductID:     it.ProductID,
				ReservationID: pgtype.Text{String: resRow.ID, Valid: true},
				MovementType:  domain.MovementReserve,
				Quantity:      it.Quantity,
			}); err != nil {
				return fmt.Errorf("insert movement %s: %w", it.ProductID, err)
			}

			if err := insertOutboxEvent(ctx, q, updatedInvs[idx], resRow.ID, it.Quantity, "InventoryReserved", params.CorrelationID); err != nil {
				return err
			}
		}

		if params.IdempotencyKey != "" {
			if _, err := tx.Exec(ctx, `INSERT INTO reservation_idempotency (user_id, idem_key, reservation_id) VALUES ($1, $2, $3)`,
				params.UserID, params.IdempotencyKey, resRow.ID); err != nil {
				return fmt.Errorf("save idempotency key: %w", err)
			}
		}

		res = toDomainReservation(resRow)
		res.Items = domainItems
		invs = updatedInvs
		return nil
	})
	if err != nil {
		return domain.Reservation{}, nil, err
	}
	return res, invs, nil
}

// ClaimForCommit locks a reservation row and transitions ACTIVE -> COMMITTING for orderID.
func (s *Store) ClaimForCommit(ctx context.Context, reservationID, userID, orderID string, committingTTL time.Duration) (domain.Reservation, error) {
	var claimed domain.Reservation
	err := database.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		q := s.q.WithTx(tx)

		row, err := q.GetReservationForUpdate(ctx, reservationID)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return apperr.NotFound("RESERVATION_NOT_FOUND", "Reservation not found.")
			}
			return fmt.Errorf("lock reservation: %w", err)
		}

		res, dbNow := toDomainReservationWithNow(row)
		if res.UserID != userID {
			return apperr.Forbidden("FORBIDDEN", "Reservation belongs to another user.")
		}

		items, err := loadReservationItemsTx(ctx, tx, res.ID, res.ProductID, res.Quantity)
		if err != nil {
			return fmt.Errorf("load reservation items: %w", err)
		}

		alreadyClaimed, err := res.CanClaimForCommit(orderID, dbNow)
		if err != nil {
			return apperr.Conflict("RESERVATION_UNAVAILABLE", err.Error())
		}
		if alreadyClaimed {
			res.Items = items
			claimed = res
			return nil
		}

		updated, err := q.ClaimReservationForCommit(ctx, sqlcdb.ClaimReservationForCommitParams{
			ID:              reservationID,
			OrderID:         pgtype.Text{String: orderID, Valid: true},
			CommittingTtlMs: max(committingTTL.Milliseconds(), 1),
		})
		if err != nil {
			return fmt.Errorf("claim reservation: %w", err)
		}
		claimed = toDomainReservation(updated)
		claimed.Items = items
		return nil
	})
	if err != nil {
		return domain.Reservation{}, err
	}
	return claimed, nil
}

// ConfirmReservation locks the reservation and atomically moves reserved units to sold_stock for all basket items.
func (s *Store) ConfirmReservation(ctx context.Context, reservationID, orderID, correlationID string) (domain.Reservation, domain.Inventory, error) {
	var res domain.Reservation
	var inv domain.Inventory

	err := database.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		q := s.q.WithTx(tx)

		row, err := q.GetReservationForUpdate(ctx, reservationID)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return apperr.NotFound("RESERVATION_NOT_FOUND", "Reservation not found.")
			}
			return fmt.Errorf("lock reservation: %w", err)
		}
		current, dbNow := toDomainReservationWithNow(row)
		items, err := loadReservationItemsTx(ctx, tx, current.ID, current.ProductID, current.Quantity)
		if err != nil {
			return fmt.Errorf("load reservation items: %w", err)
		}

		alreadyConfirmed, err := current.CanConfirm(orderID)
		if err != nil {
			return apperr.Conflict("RESERVATION_EXPIRED", err.Error())
		}
		if alreadyConfirmed {
			invRow, err := q.GetInventory(ctx, sqlcdb.GetInventoryParams{
				StoreID:   current.StoreID,
				ProductID: items[0].ProductID,
			})
			if err != nil {
				return fmt.Errorf("get inventory on idempotent confirm: %w", err)
			}
			current.Items = items
			res = current
			inv = toDomainInventory(invRow)
			return nil
		}

		if current.Status == domain.ReservationActive && !current.ExpiresAt.After(dbNow) {
			return apperr.Conflict("RESERVATION_EXPIRED", "Reservation expired before confirmation.")
		}
		if current.Status == domain.ReservationCommitting && current.CommittingDeadline != nil && !current.CommittingDeadline.After(dbNow) {
			return apperr.Conflict("RESERVATION_EXPIRED", "Reservation committing window expired.")
		}

		confirmedInvs := make([]domain.Inventory, 0, len(items))
		for idx, it := range items {
			invRow, err := q.ConfirmInventoryStock(ctx, sqlcdb.ConfirmInventoryStockParams{
				ReservedStock: it.Quantity,
				StoreID:       current.StoreID,
				ProductID:     it.ProductID,
			})
			if err != nil {
				if errors.Is(err, pgx.ErrNoRows) {
					return apperr.Conflict("INSUFFICIENT_RESERVED_STOCK", "Reserved stock unavailable to confirm.")
				}
				return fmt.Errorf("confirm inventory stock %s: %w", it.ProductID, err)
			}
			itemInv := toDomainInventory(invRow)
			confirmedInvs = append(confirmedInvs, itemInv)
			if idx == 0 {
				inv = itemInv
			}
		}

		updated, err := q.UpdateReservationStatus(ctx, sqlcdb.UpdateReservationStatusParams{
			ID:     reservationID,
			Status: domain.ReservationConfirmed,
		})
		if err != nil {
			return fmt.Errorf("update reservation confirmed: %w", err)
		}

		for idx, it := range items {
			if err := q.InsertMovement(ctx, sqlcdb.InsertMovementParams{
				ID:            "mov_" + uuid.NewString(),
				StoreID:       current.StoreID,
				ProductID:     it.ProductID,
				ReservationID: pgtype.Text{String: reservationID, Valid: true},
				MovementType:  domain.MovementConfirm,
				Quantity:      it.Quantity,
			}); err != nil {
				return fmt.Errorf("insert confirm movement %s: %w", it.ProductID, err)
			}
			if err := insertOutboxEvent(ctx, q, confirmedInvs[idx], reservationID, it.Quantity, "InventoryConfirmed", correlationID); err != nil {
				return err
			}
		}

		res = toDomainReservation(updated)
		res.Items = items
		return nil
	})
	if err != nil {
		return domain.Reservation{}, domain.Inventory{}, err
	}
	return res, inv, nil
}

// ReleaseReservation returns reserved units to available_stock idempotently across all basket items.
func (s *Store) ReleaseReservation(ctx context.Context, reservationID, actorUserID, correlationID string) (domain.Reservation, domain.Inventory, error) {
	var res domain.Reservation
	var inv domain.Inventory

	err := database.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		q := s.q.WithTx(tx)

		row, err := q.GetReservationForUpdate(ctx, reservationID)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return apperr.NotFound("RESERVATION_NOT_FOUND", "Reservation not found.")
			}
			return fmt.Errorf("lock reservation: %w", err)
		}
		current, _ := toDomainReservationWithNow(row)
		items, err := loadReservationItemsTx(ctx, tx, current.ID, current.ProductID, current.Quantity)
		if err != nil {
			return fmt.Errorf("load reservation items: %w", err)
		}

		if actorUserID != "" && current.UserID != actorUserID {
			return apperr.Forbidden("FORBIDDEN", "Reservation belongs to another user.")
		}
		if actorUserID != "" && current.Status == domain.ReservationCommitting {
			return apperr.Conflict("PAYMENT_IN_PROGRESS", "Payment is in progress. This hold can't be cancelled.")
		}

		alreadyReleased, err := current.CanRelease()
		if err != nil {
			return apperr.Conflict("RESERVATION_CANNOT_RELEASE", err.Error())
		}
		if alreadyReleased {
			invRow, err := q.GetInventory(ctx, sqlcdb.GetInventoryParams{
				StoreID:   current.StoreID,
				ProductID: items[0].ProductID,
			})
			if err != nil {
				return fmt.Errorf("get inventory on idempotent release: %w", err)
			}
			current.Items = items
			res = current
			inv = toDomainInventory(invRow)
			return nil
		}

		releasedInvs := make([]domain.Inventory, 0, len(items))
		for idx, it := range items {
			invRow, err := q.ReleaseInventoryStock(ctx, sqlcdb.ReleaseInventoryStockParams{
				AvailableStock: it.Quantity,
				StoreID:        current.StoreID,
				ProductID:      it.ProductID,
			})
			if err != nil {
				return fmt.Errorf("release inventory stock %s: %w", it.ProductID, err)
			}
			itemInv := toDomainInventory(invRow)
			releasedInvs = append(releasedInvs, itemInv)
			if idx == 0 {
				inv = itemInv
			}
		}

		updated, err := q.UpdateReservationStatus(ctx, sqlcdb.UpdateReservationStatusParams{
			ID:     reservationID,
			Status: domain.ReservationReleased,
		})
		if err != nil {
			return fmt.Errorf("update reservation released: %w", err)
		}

		for idx, it := range items {
			if err := q.InsertMovement(ctx, sqlcdb.InsertMovementParams{
				ID:            "mov_" + uuid.NewString(),
				StoreID:       current.StoreID,
				ProductID:     it.ProductID,
				ReservationID: pgtype.Text{String: reservationID, Valid: true},
				MovementType:  domain.MovementRelease,
				Quantity:      it.Quantity,
			}); err != nil {
				return fmt.Errorf("insert release movement %s: %w", it.ProductID, err)
			}
			if err := insertOutboxEvent(ctx, q, releasedInvs[idx], reservationID, it.Quantity, "InventoryReleased", correlationID); err != nil {
				return err
			}
		}

		res = toDomainReservation(updated)
		res.Items = items
		return nil
	})
	if err != nil {
		return domain.Reservation{}, domain.Inventory{}, err
	}
	return res, inv, nil
}

type expireReleaseTask struct {
	ReservationID string
	StoreID       string
	ProductID     string
	Quantity      int64
}

// ExpireBatch locks and expires up to batchSize expired ACTIVE or timed-out COMMITTING reservations.
func (s *Store) ExpireBatch(ctx context.Context, batchSize int32) (int, error) {
	count := 0
	err := database.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		q := s.q.WithTx(tx)

		activeRows, err := q.FindExpiredActiveReservationsForUpdate(ctx, batchSize)
		if err != nil {
			return fmt.Errorf("find expired active reservations: %w", err)
		}
		committingRows, err := q.FindTimedOutCommittingReservationsForUpdate(ctx, batchSize)
		if err != nil {
			return fmt.Errorf("find timed-out committing reservations: %w", err)
		}

		rows := append(activeRows, committingRows...)
		if len(rows) == 0 {
			return nil
		}

		resIDs := make([]string, len(rows))
		resStoreByID := make(map[string]sqlcdb.Reservation, len(rows))
		for idx, row := range rows {
			resIDs[idx] = row.ID
			resStoreByID[row.ID] = row
		}

		itemsByRes := make(map[string][]domain.ReservationItem, len(rows))
		itemRows, err := tx.Query(ctx, `
			SELECT reservation_id, product_id, quantity
			FROM reservation_items
			WHERE reservation_id = ANY($1::text[])
			ORDER BY reservation_id, product_id ASC`, resIDs)
		if err != nil {
			return fmt.Errorf("load expired reservation items: %w", err)
		}
		for itemRows.Next() {
			var rID, pID string
			var qty int64
			if scanErr := itemRows.Scan(&rID, &pID, &qty); scanErr != nil {
				itemRows.Close()
				return fmt.Errorf("scan expired reservation item: %w", scanErr)
			}
			itemsByRes[rID] = append(itemsByRes[rID], domain.ReservationItem{ProductID: pID, Quantity: qty})
		}
		if err := itemRows.Err(); err != nil {
			itemRows.Close()
			return fmt.Errorf("iterate expired reservation items: %w", err)
		}
		itemRows.Close()

		tasks := make([]expireReleaseTask, 0, len(rows))
		for _, row := range rows {
			items := itemsByRes[row.ID]
			if len(items) == 0 {
				items = []domain.ReservationItem{{ProductID: row.ProductID, Quantity: row.Quantity}}
			}
			for _, it := range items {
				tasks = append(tasks, expireReleaseTask{
					ReservationID: row.ID,
					StoreID:       row.StoreID,
					ProductID:     it.ProductID,
					Quantity:      it.Quantity,
				})
			}
		}

		// Always release inventory rows in ascending (store_id, product_id) order to match ReserveBasket lock ordering.
		sort.Slice(tasks, func(i, j int) bool {
			if tasks[i].StoreID != tasks[j].StoreID {
				return tasks[i].StoreID < tasks[j].StoreID
			}
			if tasks[i].ProductID != tasks[j].ProductID {
				return tasks[i].ProductID < tasks[j].ProductID
			}
			return tasks[i].ReservationID < tasks[j].ReservationID
		})

		for _, task := range tasks {
			invRow, err := q.ReleaseInventoryStock(ctx, sqlcdb.ReleaseInventoryStockParams{
				AvailableStock: task.Quantity,
				StoreID:        task.StoreID,
				ProductID:      task.ProductID,
			})
			if err != nil {
				return fmt.Errorf("release expired reservation %s (%s): %w", task.ReservationID, task.ProductID, err)
			}
			if err := q.InsertMovement(ctx, sqlcdb.InsertMovementParams{
				ID:            "mov_" + uuid.NewString(),
				StoreID:       task.StoreID,
				ProductID:     task.ProductID,
				ReservationID: pgtype.Text{String: task.ReservationID, Valid: true},
				MovementType:  domain.MovementExpire,
				Quantity:      task.Quantity,
			}); err != nil {
				return fmt.Errorf("insert expire movement %s: %w", task.ReservationID, err)
			}
			if err := insertOutboxEvent(ctx, q, toDomainInventory(invRow), task.ReservationID, task.Quantity, "InventoryReleased", ""); err != nil {
				return err
			}
		}

		if _, err := tx.Exec(ctx, `UPDATE reservations SET status = $2, updated_at = NOW() WHERE id = ANY($1::text[])`,
			resIDs, domain.ReservationExpired); err != nil {
			return fmt.Errorf("mark batch reservations expired: %w", err)
		}
		count = len(rows)
		return nil
	})
	if err != nil {
		return 0, err
	}
	return count, nil
}

// ResetEvalStock atomically resets stock for (storeID, productID) and clears stale test holds cleanly.
func (s *Store) ResetEvalStock(ctx context.Context, storeID, productID string, stock int64, correlationID string) (domain.Inventory, error) {
	var inv domain.Inventory
	err := database.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		q := s.q.WithTx(tx)

		resRows, err := tx.Query(ctx, `
			SELECT r.id
			FROM reservations r
			WHERE r.store_id = $1
			  AND r.status IN ('ACTIVE', 'COMMITTING')
			  AND (
				r.product_id = $2
				OR EXISTS (
					SELECT 1 FROM reservation_items ri
					WHERE ri.reservation_id = r.id AND ri.product_id = $2
				)
			  )
			ORDER BY r.id ASC
			FOR UPDATE`, storeID, productID)
		if err != nil {
			return fmt.Errorf("find active reservations for eval reset: %w", err)
		}
		var staleIDs []string
		for resRows.Next() {
			var id string
			if err := resRows.Scan(&id); err != nil {
				resRows.Close()
				return fmt.Errorf("scan stale reservation id: %w", err)
			}
			staleIDs = append(staleIDs, id)
		}
		if err := resRows.Err(); err != nil {
			resRows.Close()
			return fmt.Errorf("iterate stale reservation ids: %w", err)
		}
		resRows.Close()

		if len(staleIDs) > 0 {
			sibRows, err := tx.Query(ctx, `
				SELECT reservation_id, product_id, quantity
				FROM reservation_items
				WHERE reservation_id = ANY($1::text[])
				  AND product_id <> $2
				ORDER BY product_id ASC, reservation_id ASC`, staleIDs, productID)
			if err != nil {
				return fmt.Errorf("load sibling items for eval reset: %w", err)
			}
			type siblingRelease struct {
				ReservationID string
				ProductID     string
				Quantity      int64
			}
			var siblings []siblingRelease
			for sibRows.Next() {
				var sr siblingRelease
				if err := sibRows.Scan(&sr.ReservationID, &sr.ProductID, &sr.Quantity); err != nil {
					sibRows.Close()
					return fmt.Errorf("scan sibling item for eval reset: %w", err)
				}
				siblings = append(siblings, sr)
			}
			if err := sibRows.Err(); err != nil {
				sibRows.Close()
				return fmt.Errorf("iterate sibling items for eval reset: %w", err)
			}
			sibRows.Close()

			for _, sib := range siblings {
				relInv, err := q.ReleaseInventoryStock(ctx, sqlcdb.ReleaseInventoryStockParams{
					AvailableStock: sib.Quantity,
					StoreID:        storeID,
					ProductID:      sib.ProductID,
				})
				if err != nil {
					return fmt.Errorf("release sibling eval item %s: %w", sib.ProductID, err)
				}
				if err := q.InsertMovement(ctx, sqlcdb.InsertMovementParams{
					ID:            "mov_" + uuid.NewString(),
					StoreID:       storeID,
					ProductID:     sib.ProductID,
					ReservationID: pgtype.Text{String: sib.ReservationID, Valid: true},
					MovementType:  domain.MovementRelease,
					Quantity:      sib.Quantity,
				}); err != nil {
					return fmt.Errorf("insert sibling release movement: %w", err)
				}
				if err := insertOutboxEvent(ctx, q, toDomainInventory(relInv), sib.ReservationID, sib.Quantity, "InventoryReleased", correlationID); err != nil {
					return err
				}
			}

			if _, err := tx.Exec(ctx, `UPDATE reservations SET status = 'RELEASED', updated_at = NOW() WHERE id = ANY($1::text[])`, staleIDs); err != nil {
				return fmt.Errorf("release active reservations for eval reset: %w", err)
			}
		}

		invRow, err := q.ForceResetInventory(ctx, sqlcdb.ForceResetInventoryParams{
			StoreID:    storeID,
			ProductID:  productID,
			TotalStock: stock,
		})
		if err != nil {
			return fmt.Errorf("force reset inventory: %w", err)
		}
		if err := q.InsertMovement(ctx, sqlcdb.InsertMovementParams{
			ID:           "mov_" + uuid.NewString(),
			StoreID:      storeID,
			ProductID:    productID,
			MovementType: domain.MovementEvalReset,
			Quantity:     stock,
		}); err != nil {
			return fmt.Errorf("insert eval reset movement: %w", err)
		}
		inv = toDomainInventory(invRow)
		return insertOutboxEvent(ctx, q, inv, "", stock, "InventoryRestocked", correlationID)
	})
	if err != nil {
		return domain.Inventory{}, err
	}
	return inv, nil
}

// Restock adds delta units to total and available stock for (storeID, productID).
func (s *Store) Restock(ctx context.Context, storeID, productID string, delta int64, correlationID string) (domain.Inventory, error) {
	var inv domain.Inventory
	err := database.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		q := s.q.WithTx(tx)

		invRow, err := q.AddInventoryStock(ctx, sqlcdb.AddInventoryStockParams{
			TotalStock: delta,
			StoreID:    storeID,
			ProductID:  productID,
		})
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				invRow, err = q.ForceResetInventory(ctx, sqlcdb.ForceResetInventoryParams{
					StoreID:    storeID,
					ProductID:  productID,
					TotalStock: delta,
				})
				if err != nil {
					return fmt.Errorf("initialize restocked inventory: %w", err)
				}
			} else {
				return fmt.Errorf("restock inventory: %w", err)
			}
		}

		if err := q.InsertMovement(ctx, sqlcdb.InsertMovementParams{
			ID:           "mov_" + uuid.NewString(),
			StoreID:      storeID,
			ProductID:    productID,
			MovementType: domain.MovementRestock,
			Quantity:     delta,
		}); err != nil {
			return fmt.Errorf("insert restock movement: %w", err)
		}
		inv = toDomainInventory(invRow)
		return insertOutboxEvent(ctx, q, inv, "", delta, "InventoryRestocked", correlationID)
	})
	if err != nil {
		return domain.Inventory{}, err
	}
	return inv, nil
}

// GetReservation fetches a reservation by ID along with its reserved line items.
func (s *Store) GetReservation(ctx context.Context, reservationID string) (domain.Reservation, error) {
	row, err := s.q.GetReservation(ctx, reservationID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.Reservation{}, apperr.NotFound("RESERVATION_NOT_FOUND", "Reservation not found.")
		}
		return domain.Reservation{}, fmt.Errorf("get reservation: %w", err)
	}
	res := toDomainReservation(row)
	items, err := loadReservationItemsPool(ctx, s.pool, res.ID, res.ProductID, res.Quantity)
	if err != nil {
		return domain.Reservation{}, fmt.Errorf("get reservation items: %w", err)
	}
	res.Items = items
	return res, nil
}

// GetInventory fetches the stock row for (storeID, productID).
func (s *Store) GetInventory(ctx context.Context, storeID, productID string) (domain.Inventory, error) {
	row, err := s.q.GetInventory(ctx, sqlcdb.GetInventoryParams{
		StoreID:   storeID,
		ProductID: productID,
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.Inventory{}, apperr.NotFound("INVENTORY_NOT_FOUND", "Inventory record not found.")
		}
		return domain.Inventory{}, fmt.Errorf("get inventory: %w", err)
	}
	return toDomainInventory(row), nil
}

// ListInvariantViolations queries for any rows violating non-negativity or conservation laws.
func (s *Store) ListInvariantViolations(ctx context.Context) ([]domain.Inventory, error) {
	rows, err := s.q.ListInvariantViolations(ctx)
	if err != nil {
		return nil, fmt.Errorf("list invariant violations: %w", err)
	}
	out := make([]domain.Inventory, 0, len(rows))
	for _, r := range rows {
		out = append(out, domain.Inventory{
			StoreID:        r.StoreID,
			ProductID:      r.ProductID,
			TotalStock:     r.TotalStock,
			AvailableStock: r.AvailableStock,
			ReservedStock:  r.ReservedStock,
			SoldStock:      r.SoldStock,
		})
	}
	return out, nil
}

func insertOutboxEvent(
	ctx context.Context,
	q *sqlcdb.Queries,
	inv domain.Inventory,
	reservationID string,
	qty int64,
	eventType string,
	correlationID string,
) error {
	payload := map[string]any{
		"store_id":        inv.StoreID,
		"product_id":      inv.ProductID,
		"quantity":        qty,
		"available_stock": inv.AvailableStock,
		"reserved_stock":  inv.ReservedStock,
		"sold_stock":      inv.SoldStock,
		"total_stock":     inv.TotalStock,
		"stock_version":   inv.Version,
	}
	if reservationID != "" {
		payload["reservation_id"] = reservationID
	}

	aggregateID := inv.StoreID + ":" + inv.ProductID
	env, raw, err := outbox.NewEnvelope("inventory", aggregateID, inv.Version, eventType, correlationID, "", payload)
	if err != nil {
		return err
	}
	if err := q.InsertInventoryOutbox(ctx, sqlcdb.InsertInventoryOutboxParams{
		ID:               env.EventID,
		AggregateType:    env.AggregateType,
		AggregateID:      env.AggregateID,
		AggregateVersion: env.AggregateVersion,
		EventType:        env.EventType,
		SchemaVersion:    env.SchemaVersion,
		Payload:          raw,
	}); err != nil {
		return fmt.Errorf("insert inventory outbox: %w", err)
	}
	return nil
}

func toDomainInventory(r sqlcdb.Inventory) domain.Inventory {
	return domain.Inventory{
		StoreID:        r.StoreID,
		ProductID:      r.ProductID,
		TotalStock:     r.TotalStock,
		AvailableStock: r.AvailableStock,
		ReservedStock:  r.ReservedStock,
		SoldStock:      r.SoldStock,
		Version:        r.Version,
		UpdatedAt:      r.UpdatedAt,
	}
}

func toDomainReservation(r sqlcdb.Reservation) domain.Reservation {
	res := domain.Reservation{
		ID:        r.ID,
		UserID:    r.UserID,
		StoreID:   r.StoreID,
		ProductID: r.ProductID,
		Quantity:  r.Quantity,
		Status:    r.Status,
		ExpiresAt: r.ExpiresAt,
		CreatedAt: r.CreatedAt,
		UpdatedAt: r.UpdatedAt,
	}
	if r.OrderID.Valid {
		res.OrderID = r.OrderID.String
	}
	if r.CommittingDeadline.Valid {
		t := r.CommittingDeadline.Time
		res.CommittingDeadline = &t
	}
	return res
}

func toDomainReservationWithNow(r sqlcdb.GetReservationForUpdateRow) (domain.Reservation, time.Time) {
	res := domain.Reservation{
		ID:        r.ID,
		UserID:    r.UserID,
		StoreID:   r.StoreID,
		ProductID: r.ProductID,
		Quantity:  r.Quantity,
		Status:    r.Status,
		ExpiresAt: r.ExpiresAt,
		CreatedAt: r.CreatedAt,
		UpdatedAt: r.UpdatedAt,
	}
	if r.OrderID.Valid {
		res.OrderID = r.OrderID.String
	}
	if r.CommittingDeadline.Valid {
		t := r.CommittingDeadline.Time
		res.CommittingDeadline = &t
	}
	return res, r.DbNow
}

type itemQuerier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

func loadReservationItemsTx(ctx context.Context, tx pgx.Tx, reservationID, fallbackProductID string, fallbackQty int64) ([]domain.ReservationItem, error) {
	return queryReservationItems(ctx, tx, reservationID, fallbackProductID, fallbackQty)
}

func loadReservationItemsPool(ctx context.Context, pool *pgxpool.Pool, reservationID, fallbackProductID string, fallbackQty int64) ([]domain.ReservationItem, error) {
	return queryReservationItems(ctx, pool, reservationID, fallbackProductID, fallbackQty)
}

func queryReservationItems(ctx context.Context, q itemQuerier, reservationID, fallbackProductID string, fallbackQty int64) ([]domain.ReservationItem, error) {
	rows, err := q.Query(ctx, `
		SELECT product_id, quantity
		FROM reservation_items
		WHERE reservation_id = $1
		ORDER BY product_id ASC`, reservationID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var items []domain.ReservationItem
	for rows.Next() {
		var it domain.ReservationItem
		if scanErr := rows.Scan(&it.ProductID, &it.Quantity); scanErr != nil {
			return nil, scanErr
		}
		items = append(items, it)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(items) == 0 && fallbackProductID != "" && fallbackQty > 0 {
		items = []domain.ReservationItem{{ProductID: fallbackProductID, Quantity: fallbackQty}}
	}
	return items, nil
}

func normalizeReserveItems(params application.ReserveParams) []application.ReserveItem {
	raw := params.Items
	if len(raw) == 0 && params.ProductID != "" && params.Quantity > 0 {
		raw = []application.ReserveItem{{ProductID: params.ProductID, Quantity: params.Quantity}}
	}
	merged := make(map[string]int64, len(raw))
	for _, it := range raw {
		if it.ProductID == "" || it.Quantity <= 0 {
			continue
		}
		merged[it.ProductID] += it.Quantity
	}
	out := make([]application.ReserveItem, 0, len(merged))
	for pid, q := range merged {
		out = append(out, application.ReserveItem{ProductID: pid, Quantity: q})
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].ProductID < out[j].ProductID
	})
	return out
}

func reservationItemsMatch(existing []domain.ReservationItem, incoming []application.ReserveItem) bool {
	if len(existing) != len(incoming) {
		return false
	}
	for i := range existing {
		if existing[i].ProductID != incoming[i].ProductID || existing[i].Quantity != incoming[i].Quantity {
			return false
		}
	}
	return true
}
