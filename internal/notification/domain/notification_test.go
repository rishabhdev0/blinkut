package domain_test

import (
	"encoding/json"
	"testing"

	"github.com/blinkut/blinkut/internal/notification/domain"
	"github.com/blinkut/blinkut/pkg/outbox"
)

func TestJobsForOrderEvent(t *testing.T) {
	_, raw, err := outbox.NewEnvelope("order", "ord_99", 2, "OrderConfirmed", "cid_1", "", map[string]any{
		"order_id":           "ord_99",
		"user_id":            "user_7",
		"store_id":           "store_001",
		"total_amount_paise": 69900,
	})
	if err != nil {
		t.Fatalf("NewEnvelope: %v", err)
	}
	var env outbox.Envelope
	if err := json.Unmarshal(raw, &env); err != nil {
		t.Fatalf("unmarshal envelope: %v", err)
	}
	jobs, err := domain.JobsForOrderEvent(env)
	if err != nil {
		t.Fatalf("JobsForOrderEvent: %v", err)
	}
	if len(jobs) != 2 {
		t.Fatalf("expected 2 jobs (email + push), got %d", len(jobs))
	}
	if jobs[0].DedupKey != "order:ord_99:confirmed:email" || jobs[1].DedupKey != "order:ord_99:confirmed:push" {
		t.Fatalf("unexpected dedup keys: %+v", jobs)
	}
}
