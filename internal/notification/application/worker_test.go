package application_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	notifapp "github.com/blinkut/blinkut/internal/notification/application"
	"github.com/blinkut/blinkut/internal/notification/domain"
	"github.com/blinkut/blinkut/internal/notification/providers"
	"github.com/blinkut/blinkut/pkg/broker"
)

type failingSender struct {
	name string
}

func (f failingSender) Name() string { return f.name }
func (f failingSender) Send(context.Context, domain.DeliveryRequest) error {
	return errors.New("provider timeout")
}

type fakeNotifStore struct {
	jobs        []domain.Job
	deadLetters int
	retries     int
}

func (f *fakeNotifStore) IngestOrderEvent(_ context.Context, _, _ string, _ int32, specs []domain.JobSpec) (int, error) {
	return len(specs), nil
}

func (f *fakeNotifStore) ClaimDueBatch(_ context.Context, _ int32) ([]domain.Job, error) {
	out := f.jobs
	f.jobs = nil
	return out, nil
}

func (f *fakeNotifStore) RecordSuccess(_ context.Context, _ domain.Job, _ string) error {
	return nil
}

func (f *fakeNotifStore) RecordFailure(_ context.Context, job domain.Job, _, _ string, _ time.Duration) (bool, error) {
	if job.Attempts+1 >= job.MaxAttempts {
		f.deadLetters++
		return true, nil
	}
	f.retries++
	return false, nil
}

type fakeDLQ struct {
	published []broker.Message
}

func (f *fakeDLQ) PublishBatch(_ context.Context, msgs []broker.Message) error {
	f.published = append(f.published, msgs...)
	return nil
}

func TestWorkerRoutesExhaustedNotificationToDLQ(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	payload, _ := json.Marshal(domain.DeliveryRequest{
		JobID:    "ntf_1",
		OrderID:  "ord_1",
		UserID:   "user_1",
		Channel:  domain.ChannelEmail,
		DedupKey: "order:ord_1:confirmed:email",
		Subject:  "Confirmed",
		Body:     "Hello",
	})
	store := &fakeNotifStore{
		jobs: []domain.Job{
			{
				ID:          "ntf_1",
				OrderID:     "ord_1",
				UserID:      "user_1",
				Channel:     domain.ChannelEmail,
				Attempts:    4,
				MaxAttempts: 5,
				Payload:     payload,
			},
		},
	}
	dlq := &fakeDLQ{}
	router := providers.NewRouter(failingSender{name: "smtp"}, failingSender{name: "push"}, failingSender{name: "sms"})
	w := notifapp.NewWorker(store, router, dlq, 5, []time.Duration{time.Millisecond}, time.Millisecond, log)

	w.DeliverOnce(context.Background())
	if store.deadLetters != 1 || len(dlq.published) != 1 {
		t.Fatalf("expected 1 dead letter and 1 DLQ publish, got deadLetters=%d published=%d", store.deadLetters, len(dlq.published))
	}
}
