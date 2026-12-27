package simulator_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	opsapp "github.com/blinkut/blinkut/internal/ops/application"
	"github.com/blinkut/blinkut/internal/ops/simulator"
	"github.com/blinkut/blinkut/pkg/auth"
	"github.com/blinkut/blinkut/pkg/broker"
	"github.com/blinkut/blinkut/pkg/outbox"
)

type fakeStockState struct {
	mu          sync.Mutex
	total       int64
	avail       int64
	reserved    int64
	releasedCnt int
	inflight    int
}

func (f *fakeStockState) GetInventoryRow(_ context.Context, storeID, productID string) (opsapp.InventoryRow, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return opsapp.InventoryRow{
		StoreID:        storeID,
		ProductID:      productID,
		TotalStock:     f.total,
		AvailableStock: f.avail,
		ReservedStock:  f.reserved,
	}, nil
}

type fakeDLQPub struct {
	mu   sync.Mutex
	msgs []broker.Message
}

func (p *fakeDLQPub) PublishDLQ(_ context.Context, msg broker.Message) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.msgs = append(p.msgs, msg)
	return nil
}

func TestRunFlashDropBurstZeroOversellAndOutcomes(t *testing.T) {
	state := &fakeStockState{}
	resSeq := 0

	invSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/internal/eval/reset":
			var in struct {
				Stock int64 `json:"stock"`
			}
			_ = json.NewDecoder(r.Body).Decode(&in)
			state.mu.Lock()
			state.total = in.Stock
			state.avail = in.Stock
			state.reserved = 0
			state.mu.Unlock()
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"version":2}`))
		case r.Method == http.MethodPost && r.URL.Path == "/api/cart/reserve":
			state.mu.Lock()
			state.inflight++
			busy := state.inflight > 8
			state.mu.Unlock()
			defer func() {
				state.mu.Lock()
				state.inflight--
				state.mu.Unlock()
			}()
			if busy {
				w.Header().Set("Retry-After", "1")
				w.WriteHeader(http.StatusTooManyRequests)
				return
			}
			time.Sleep(2 * time.Millisecond)
			state.mu.Lock()
			defer state.mu.Unlock()
			if state.avail >= 1 {
				state.avail--
				state.reserved++
				resSeq++
				w.WriteHeader(http.StatusCreated)
				_, _ = fmt.Fprintf(w, `{"reservation_id":"res_sim_%d"}`, resSeq)
				return
			}
			w.WriteHeader(http.StatusConflict)
		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/api/cart/reservations/"):
			state.mu.Lock()
			if state.reserved > 0 {
				state.reserved--
				state.avail++
				state.releasedCnt++
			}
			state.mu.Unlock()
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer invSrv.Close()

	catSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"seeded"}`))
	}))
	defer catSrv.Close()

	tokens, err := auth.NewTokenManager("test_secret_1234567890", time.Hour)
	if err != nil {
		t.Fatalf("NewTokenManager: %v", err)
	}
	pub := &fakeDLQPub{}
	sim := simulator.New(invSrv.URL, catSrv.URL, "tok", tokens, state, pub)

	res, err := sim.RunFlashDropBurst(context.Background(), simulator.BurstRequest{
		StoreID:       "store_sim",
		ProductID:     "hot_01",
		Stock:         10,
		Requests:      40,
		Concurrency:   20,
		QtyPerRequest: 1,
		ReleaseAfter:  true,
	})
	if err != nil {
		t.Fatalf("RunFlashDropBurst failed: %v", err)
	}
	if res.OversellUnits != 0 || !res.ConservationOK {
		t.Fatalf("invariant violation: oversell=%d conservation=%v", res.OversellUnits, res.ConservationOK)
	}
	if res.Reserved201 > 10 || res.Reserved201 == 0 {
		t.Fatalf("expected between 1 and 10 holds, got %d", res.Reserved201)
	}
	if res.RateLimited429 == 0 {
		t.Fatalf("expected waiting-room 429 shedding under 20 concurrency, got 0")
	}
	if state.releasedCnt != res.Reserved201 {
		t.Fatalf("expected release_after to release %d holds, released %d", res.Reserved201, state.releasedCnt)
	}

	dlqRes, err := sim.InjectDLQPoison(context.Background(), simulator.DLQInjectRequest{StoreID: "store_sim", EventType: "OrderConfirmed"})
	if err != nil {
		t.Fatalf("InjectDLQPoison failed: %v", err)
	}
	if dlqRes.DLQTopic != "order.events.v1.dlq" || len(pub.msgs) != 1 {
		t.Fatalf("unexpected dlq inject result: %+v msgs=%d", dlqRes, len(pub.msgs))
	}

	var dlqEnv broker.DLQEnvelope
	if err := json.Unmarshal(pub.msgs[0].Value, &dlqEnv); err != nil {
		t.Fatalf("unmarshal published DLQEnvelope: %v", err)
	}
	var inner outbox.Envelope
	if err := json.Unmarshal(dlqEnv.OriginalPayload, &inner); err != nil {
		t.Fatalf("unmarshal inner OutboxEnvelope: %v", err)
	}
	if inner.EventType != "OrderConfirmed" || dlqEnv.OriginalTopic != broker.TopicOrderEvents {
		t.Fatalf("unexpected inner envelope: dlq=%+v inner=%+v", dlqEnv, inner)
	}

	// Verify immediate 2s cooldown blocks rapid duplicate DLQ injection.
	if _, err := sim.InjectDLQPoison(context.Background(), simulator.DLQInjectRequest{StoreID: "store_sim"}); err == nil {
		t.Fatalf("expected immediate duplicate DLQ inject to be rate-limited by cooldown")
	}
}
