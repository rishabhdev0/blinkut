package application

import (
	"context"
	"errors"
	"testing"

	"github.com/blinkut/blinkut/internal/reconciliation"
	"github.com/blinkut/blinkut/pkg/broker"
	apperr "github.com/blinkut/blinkut/pkg/errors"
)

type stubAuditor struct {
	report reconciliation.Report
	err    error
}

func (s *stubAuditor) Audit(context.Context) (reconciliation.Report, error) {
	return s.report, s.err
}

type stubStore struct {
	outbox      []OutboxBacklog
	sagas       []FailedSaga
	notifs      NotificationSummary
	notifJobs   []NotificationJob
	inv         []InventoryRow
	suggestions []RestockSuggestion
	err         error
}

func (s *stubStore) ListOutboxBacklog(context.Context) ([]OutboxBacklog, error) {
	return s.outbox, s.err
}

func (s *stubStore) ListRecentFailedSagas(context.Context, int32) ([]FailedSaga, error) {
	return s.sagas, s.err
}

func (s *stubStore) NotificationSummary(context.Context) (NotificationSummary, error) {
	return s.notifs, s.err
}

func (s *stubStore) ListRecentNotifications(context.Context, string, string, int32) ([]NotificationJob, error) {
	return s.notifJobs, s.err
}

func (s *stubStore) ListStoreInventory(context.Context, string, int32) ([]InventoryRow, error) {
	return s.inv, s.err
}

func (s *stubStore) ListRestockSuggestions(context.Context, string, int, int32) ([]RestockSuggestion, error) {
	return s.suggestions, s.err
}

type stubDLQ struct {
	summaries []broker.DLQTopicSummary
	replayed  int
	lastTopic string
	lastEvent string
	lastLimit int
	lastDry   bool
	err       error
}

func (s *stubDLQ) InspectAll(context.Context, int) ([]broker.DLQTopicSummary, error) {
	return s.summaries, s.err
}

func (s *stubDLQ) Replay(_ context.Context, topic, eventID string, limit int, dryRun bool) (int, error) {
	s.lastTopic = topic
	s.lastEvent = eventID
	s.lastLimit = limit
	s.lastDry = dryRun
	return s.replayed, s.err
}

func TestReplayDLQValidationAndClamping(t *testing.T) {
	cases := []struct {
		name      string
		in        ReplayInput
		wantCode  string
		wantLimit int
	}{
		{
			name:     "rejects unknown topic",
			in:       ReplayInput{Topic: "random.topic"},
			wantCode: "INVALID_DLQ_TOPIC",
		},
		{
			name:      "defaults zero limit to 100",
			in:        ReplayInput{Topic: "inventory.events.v1.dlq", EventID: " evt_1 ", Limit: 0, DryRun: true},
			wantLimit: 100,
		},
		{
			name:      "clamps oversized limit to 500",
			in:        ReplayInput{Topic: "order.events.v1.dlq", Limit: 9999},
			wantLimit: 500,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dlq := &stubDLQ{replayed: 3}
			svc := NewService(&stubAuditor{}, &stubStore{}, dlq)

			res, err := svc.ReplayDLQ(context.Background(), tc.in)
			if tc.wantCode != "" {
				var appErr *apperr.AppError
				if !errors.As(err, &appErr) || appErr.Code != tc.wantCode {
					t.Fatalf("expected AppError %q, got %v", tc.wantCode, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if dlq.lastLimit != tc.wantLimit {
				t.Fatalf("limit = %d, want %d", dlq.lastLimit, tc.wantLimit)
			}
			if res.Replayed != 3 || res.DryRun != tc.in.DryRun {
				t.Fatalf("unexpected replay result: %+v", res)
			}
		})
	}
}

func TestListStoreInventoryValidation(t *testing.T) {
	svc := NewService(&stubAuditor{}, &stubStore{inv: []InventoryRow{{StoreID: "store_001", ProductID: "sku_1"}}}, nil)
	if _, err := svc.ListStoreInventory(context.Background(), " ", 10); err == nil {
		t.Fatalf("expected empty store_id validation error")
	}
	rows, err := svc.ListStoreInventory(context.Background(), "store_001", 25)
	if err != nil || len(rows) != 1 {
		t.Fatalf("unexpected inventory list result: rows=%v err=%v", rows, err)
	}
}

func TestOverviewAggregatesTelemetry(t *testing.T) {
	aud := &stubAuditor{report: reconciliation.Report{TotalInventoryRows: 500, InvariantViolations: 0}}
	store := &stubStore{
		outbox: []OutboxBacklog{{Source: "inventory", PendingCount: 2, OldestAgeSeconds: 1}},
		sagas:  []FailedSaga{{OrderID: "ord_1", Status: "CANCELLED"}},
		notifs: NotificationSummary{DeliveredCount: 4, DeadLetterCount: 1},
	}
	dlq := &stubDLQ{summaries: []broker.DLQTopicSummary{{Topic: "notification.events.v1.dlq", PendingCount: 1}}}
	svc := NewService(aud, store, dlq)

	ov, err := svc.Overview(context.Background())
	if err != nil {
		t.Fatalf("overview failed: %v", err)
	}
	if ov.Reconciliation.TotalInventoryRows != 500 || len(ov.Outbox) != 1 || len(ov.RecentFailedSagas) != 1 || len(ov.DLQ) != 1 {
		t.Fatalf("unexpected overview payload: %+v", ov)
	}
}

func TestListNotificationsValidationAndFeed(t *testing.T) {
	store := &stubStore{
		notifs: NotificationSummary{DeliveredCount: 2, PendingCount: 1},
		notifJobs: []NotificationJob{
			{ID: "ntf_1", OrderID: "ord_1", Channel: "email", Status: "DELIVERED", LastProvider: "mailpit-smtp"},
		},
	}
	svc := NewService(&stubAuditor{}, store, nil)

	feed, err := svc.ListNotifications(context.Background(), "email", "delivered", 0)
	if err != nil {
		t.Fatalf("ListNotifications failed: %v", err)
	}
	if feed.Summary.DeliveredCount != 2 || len(feed.Jobs) != 1 || feed.Jobs[0].ID != "ntf_1" {
		t.Fatalf("unexpected notifications feed: %+v", feed)
	}

	if _, err := svc.ListNotifications(context.Background(), "pager", "", 10); err == nil {
		t.Fatalf("expected invalid channel validation error")
	}
	if _, err := svc.ListNotifications(context.Background(), "", "BOGUS", 10); err == nil {
		t.Fatalf("expected invalid status validation error")
	}
}
