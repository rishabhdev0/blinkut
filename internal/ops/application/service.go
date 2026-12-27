// Package application provides operational diagnostics, reconciliation orchestration, and DLQ replay.
package application

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/blinkut/blinkut/internal/reconciliation"
	"github.com/blinkut/blinkut/pkg/broker"
	apperr "github.com/blinkut/blinkut/pkg/errors"
)

// OutboxBacklog summarizes pending unpublished events for one service database.
type OutboxBacklog struct {
	Source           string `json:"source"`
	PendingCount     int64  `json:"pending_count"`
	OldestAgeSeconds int64  `json:"oldest_age_seconds"`
	MaxAttempts      int32  `json:"max_attempts"`
}

// FailedSaga captures an operational view of stalled or cancelled checkouts.
type FailedSaga struct {
	OrderID          string    `json:"order_id"`
	UserID           string    `json:"user_id"`
	StoreID          string    `json:"store_id"`
	Status           string    `json:"status"`
	FailureReason    string    `json:"failure_reason,omitempty"`
	TotalAmountPaise int64     `json:"total_amount_paise"`
	UpdatedAt        time.Time `json:"updated_at"`
}

// NotificationSummary reports delivery job status counts in notification_db.
type NotificationSummary struct {
	PendingCount    int64 `json:"pending_count"`
	RetryingCount   int64 `json:"retrying_count"`
	DeliveredCount  int64 `json:"delivered_count"`
	DeadLetterCount int64 `json:"dead_letter_count"`
}

// NotificationJob captures a persisted notification job and latest delivery attempt in notification_db.
type NotificationJob struct {
	ID           string    `json:"id"`
	OrderID      string    `json:"order_id"`
	UserID       string    `json:"user_id"`
	Channel      string    `json:"channel"`
	DedupKey     string    `json:"dedup_key"`
	Status       string    `json:"status"`
	Attempts     int32     `json:"attempts"`
	MaxAttempts  int32     `json:"max_attempts"`
	LastProvider string    `json:"last_provider,omitempty"`
	Subject      string    `json:"subject,omitempty"`
	Body         string    `json:"body,omitempty"`
	LastError    string    `json:"last_error,omitempty"`
	UpdatedAt    time.Time `json:"updated_at"`
}

// InventoryRow reflects authoritative stock state from inventory_db.
type InventoryRow struct {
	StoreID        string    `json:"store_id"`
	ProductID      string    `json:"product_id"`
	TotalStock     int64     `json:"total_stock"`
	AvailableStock int64     `json:"available_stock"`
	ReservedStock  int64     `json:"reserved_stock"`
	SoldStock      int64     `json:"sold_stock"`
	Version        int64     `json:"version"`
	UpdatedAt      time.Time `json:"updated_at"`
}

// RestockSuggestion computes stock-depletion risk and replenishment guidance from inventory movement velocity.
type RestockSuggestion struct {
	StoreID               string  `json:"store_id"`
	ProductID             string  `json:"product_id"`
	AvailableStock        int64   `json:"available_stock"`
	ReservedStock         int64   `json:"reserved_stock"`
	TotalStock            int64   `json:"total_stock"`
	DemandUnitsInWindow   int64   `json:"demand_units_in_window"`
	WindowMinutes         int     `json:"window_minutes"`
	VelocityPerMinute     float64 `json:"velocity_per_minute"`
	MinutesToStockout     float64 `json:"minutes_to_stockout"`
	RecommendedRestockQty int64   `json:"recommended_restock_qty"`
	Reason                string  `json:"reason"`
}

// Overview aggregates operational invariants, outbox backlog, failed sagas, notifications, and DLQs.
type Overview struct {
	CheckedAt           time.Time                `json:"checked_at"`
	Reconciliation      reconciliation.Report    `json:"reconciliation"`
	Outbox              []OutboxBacklog          `json:"outbox"`
	RecentFailedSagas   []FailedSaga             `json:"recent_failed_sagas"`
	Notifications       NotificationSummary      `json:"notifications"`
	RecentNotifications []NotificationJob        `json:"recent_notifications,omitempty"`
	DLQ                 []broker.DLQTopicSummary `json:"dlq"`
}

// ReplayInput carries validated operator replay parameters.
type ReplayInput struct {
	Topic   string `json:"topic"`
	EventID string `json:"event_id"`
	Limit   int    `json:"limit"`
	DryRun  bool   `json:"dry_run"`
}

// ReplayResult reports events inspected or republished by a DLQ replay action.
type ReplayResult struct {
	Topic    string `json:"topic"`
	EventID  string `json:"event_id,omitempty"`
	Replayed int    `json:"replayed"`
	DryRun   bool   `json:"dry_run"`
}

// ReconcileAuditor executes invariant and cross-DB parity checks.
type ReconcileAuditor interface {
	Audit(ctx context.Context) (reconciliation.Report, error)
}

// TelemetryStore performs bounded read-only queries across Blinkut service databases.
type TelemetryStore interface {
	ListOutboxBacklog(ctx context.Context) ([]OutboxBacklog, error)
	ListRecentFailedSagas(ctx context.Context, limit int32) ([]FailedSaga, error)
	NotificationSummary(ctx context.Context) (NotificationSummary, error)
	ListRecentNotifications(ctx context.Context, channel, status string, limit int32) ([]NotificationJob, error)
	ListStoreInventory(ctx context.Context, storeID string, limit int32) ([]InventoryRow, error)
	ListRestockSuggestions(ctx context.Context, storeID string, windowMinutes int, limit int32) ([]RestockSuggestion, error)
}

// DLQInspector inspects and replays dead-letter topics on Redpanda.
type DLQInspector interface {
	InspectAll(ctx context.Context, limitPerTopic int) ([]broker.DLQTopicSummary, error)
	Replay(ctx context.Context, topic, eventID string, limit int, dryRun bool) (int, error)
}

// Service coordinates admin operations workflows cleanly behind consumer interfaces.
type Service struct {
	auditor ReconcileAuditor
	store   TelemetryStore
	dlq     DLQInspector
}

// NewService constructs an ops Service.
func NewService(auditor ReconcileAuditor, store TelemetryStore, dlq DLQInspector) *Service {
	return &Service{
		auditor: auditor,
		store:   store,
		dlq:     dlq,
	}
}

// Overview collects a consistent operational snapshot for the /ops control plane.
func (s *Service) Overview(ctx context.Context) (Overview, error) {
	rep, err := s.auditor.Audit(ctx)
	if err != nil {
		return Overview{}, fmt.Errorf("overview reconciliation: %w", err)
	}
	outbox, err := s.store.ListOutboxBacklog(ctx)
	if err != nil {
		return Overview{}, fmt.Errorf("overview outbox backlog: %w", err)
	}
	sagas, err := s.store.ListRecentFailedSagas(ctx, 20)
	if err != nil {
		return Overview{}, fmt.Errorf("overview failed sagas: %w", err)
	}
	notifs, err := s.store.NotificationSummary(ctx)
	if err != nil {
		return Overview{}, fmt.Errorf("overview notifications: %w", err)
	}
	recentNotifs, err := s.store.ListRecentNotifications(ctx, "", "", 12)
	if err != nil {
		return Overview{}, fmt.Errorf("overview recent notifications: %w", err)
	}

	var dlqs []broker.DLQTopicSummary
	if s.dlq != nil {
		dlqs, err = s.dlq.InspectAll(ctx, 10)
		if err != nil {
			return Overview{}, fmt.Errorf("overview dlq inspection: %w", err)
		}
	}

	return Overview{
		CheckedAt:           time.Now().UTC(),
		Reconciliation:      rep,
		Outbox:              outbox,
		RecentFailedSagas:   sagas,
		Notifications:       notifs,
		RecentNotifications: recentNotifs,
		DLQ:                 dlqs,
	}, nil
}

// NotificationFeed returns notification summary counts alongside filtered recent delivery jobs.
type NotificationFeed struct {
	Summary NotificationSummary `json:"summary"`
	Jobs    []NotificationJob   `json:"jobs"`
}

// ListNotifications returns filtered notification delivery jobs from notification_db.
func (s *Service) ListNotifications(ctx context.Context, channel, status string, limit int32) (NotificationFeed, error) {
	ch := strings.ToLower(strings.TrimSpace(channel))
	switch ch {
	case "", "email", "push", "sms":
	default:
		return NotificationFeed{}, apperr.BadRequest("INVALID_CHANNEL", "channel must be one of email, push, sms.")
	}

	st := strings.ToUpper(strings.TrimSpace(status))
	switch st {
	case "", "PENDING", "RETRYING", "DELIVERED", "DEAD_LETTERED":
	default:
		return NotificationFeed{}, apperr.BadRequest("INVALID_STATUS", "status must be one of PENDING, RETRYING, DELIVERED, DEAD_LETTERED.")
	}

	if limit <= 0 || limit > 100 {
		limit = 25
	}
	sum, err := s.store.NotificationSummary(ctx)
	if err != nil {
		return NotificationFeed{}, fmt.Errorf("list notifications summary: %w", err)
	}
	jobs, err := s.store.ListRecentNotifications(ctx, ch, st, limit)
	if err != nil {
		return NotificationFeed{}, fmt.Errorf("list notifications: %w", err)
	}
	return NotificationFeed{Summary: sum, Jobs: jobs}, nil
}

// Reconcile triggers an on-demand inventory & order invariant check.
func (s *Service) Reconcile(ctx context.Context) (reconciliation.Report, error) {
	rep, err := s.auditor.Audit(ctx)
	if err != nil {
		return reconciliation.Report{}, fmt.Errorf("run reconciliation: %w", err)
	}
	return rep, nil
}

// ListStoreInventory returns authoritative stock breakdown for storeID.
func (s *Service) ListStoreInventory(ctx context.Context, storeID string, limit int32) ([]InventoryRow, error) {
	storeID = strings.TrimSpace(storeID)
	if storeID == "" {
		return nil, apperr.BadRequest("INVALID_STORE_ID", "store_id query parameter is required.")
	}
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	rows, err := s.store.ListStoreInventory(ctx, storeID, limit)
	if err != nil {
		return nil, fmt.Errorf("list store inventory: %w", err)
	}
	return rows, nil
}

// ListDLQ lists pending dead-letter records across all Blinkut DLQ topics.
func (s *Service) ListDLQ(ctx context.Context, limit int) ([]broker.DLQTopicSummary, error) {
	if s.dlq == nil {
		return nil, apperr.ServiceUnavailable("BROKER_UNAVAILABLE", "DLQ broker inspector is not configured.", nil)
	}
	if limit <= 0 || limit > 100 {
		limit = 20
	}
	items, err := s.dlq.InspectAll(ctx, limit)
	if err != nil {
		return nil, fmt.Errorf("inspect dlq: %w", err)
	}
	return items, nil
}

// ReplayDLQ validates topic allowlisting and replays events back onto their source topics.
func (s *Service) ReplayDLQ(ctx context.Context, in ReplayInput) (ReplayResult, error) {
	if s.dlq == nil {
		return ReplayResult{}, apperr.ServiceUnavailable("BROKER_UNAVAILABLE", "DLQ broker replay is not configured.", nil)
	}
	topic := strings.TrimSpace(in.Topic)
	if !broker.IsValidDLQTopic(topic) {
		return ReplayResult{}, apperr.BadRequest("INVALID_DLQ_TOPIC", "topic must be a valid Blinkut .dlq topic.")
	}
	limit := in.Limit
	if limit <= 0 {
		limit = 100
	} else if limit > 500 {
		limit = 500
	}
	eventID := strings.TrimSpace(in.EventID)

	count, err := s.dlq.Replay(ctx, topic, eventID, limit, in.DryRun)
	if err != nil {
		return ReplayResult{}, fmt.Errorf("replay dlq topic %s: %w", topic, err)
	}
	return ReplayResult{
		Topic:    topic,
		EventID:  eventID,
		Replayed: count,
		DryRun:   in.DryRun,
	}, nil
}

// RestockSuggestions computes prioritized replenishment targets based on movement burn velocity and remaining stock.
func (s *Service) RestockSuggestions(ctx context.Context, storeID string, windowMinutes int, limit int32) ([]RestockSuggestion, error) {
	storeID = strings.TrimSpace(storeID)
	if windowMinutes < 5 {
		windowMinutes = 60
	} else if windowMinutes > 1440 {
		windowMinutes = 1440
	}
	if limit <= 0 || limit > 100 {
		limit = 20
	}
	items, err := s.store.ListRestockSuggestions(ctx, storeID, windowMinutes, limit)
	if err != nil {
		return nil, fmt.Errorf("restock suggestions: %w", err)
	}
	return items, nil
}
