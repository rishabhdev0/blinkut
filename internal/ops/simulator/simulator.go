// Package simulator provides admin-only flash-drop concurrency bursts and DLQ replay drills.
package simulator

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	opsapp "github.com/blinkut/blinkut/internal/ops/application"
	"github.com/blinkut/blinkut/pkg/auth"
	"github.com/blinkut/blinkut/pkg/broker"
	apperr "github.com/blinkut/blinkut/pkg/errors"
	mw "github.com/blinkut/blinkut/pkg/middleware"
	"github.com/blinkut/blinkut/pkg/outbox"
	"github.com/google/uuid"
)

// StockReader fetches authoritative post-burst stock metrics directly from inventory_db.
type StockReader interface {
	GetInventoryRow(ctx context.Context, storeID, productID string) (opsapp.InventoryRow, error)
}

// DLQPublisher publishes synthetic dead-letter envelopes onto Redpanda for replay drills.
type DLQPublisher interface {
	PublishDLQ(ctx context.Context, msg broker.Message) error
}

// BurstRequest configures a real concurrent POST /api/cart/reserve burst against Inventory Service.
type BurstRequest struct {
	StoreID       string `json:"store_id"`
	ProductID     string `json:"product_id"`
	Stock         int64  `json:"stock"`
	Requests      int    `json:"requests"`
	Concurrency   int    `json:"concurrency"`
	QtyPerRequest int64  `json:"qty_per_request"`
	ReleaseAfter  bool   `json:"release_after"`
}

// BurstResult reports measured HTTP outcomes, latency percentiles, and stock conservation after a burst.
type BurstResult struct {
	StoreID          string               `json:"store_id"`
	ProductID        string               `json:"product_id"`
	SeededStock      int64                `json:"seeded_stock"`
	RequestsSent     int                  `json:"requests_sent"`
	Concurrency      int                  `json:"concurrency"`
	QtyPerRequest    int64                `json:"qty_per_request"`
	Reserved201      int                  `json:"reserved_201"`
	Conflicts409     int                  `json:"conflicts_409"`
	RateLimited429   int                  `json:"rate_limited_429"`
	Errors5xx        int                  `json:"errors_5xx"`
	OtherErrors      int                  `json:"other_errors"`
	ReservedUnits    int64                `json:"reserved_units"`
	OversellUnits    int64                `json:"oversell_units"`
	ConservationOK   bool                 `json:"conservation_ok"`
	ReleasedAfter    bool                 `json:"released_after"`
	DurationMs       int64                `json:"duration_ms"`
	P50LatencyMs     int64                `json:"p50_latency_ms"`
	P95LatencyMs     int64                `json:"p95_latency_ms"`
	InventoryBefore  *opsapp.InventoryRow `json:"inventory_before,omitempty"`
	InventoryAfter   *opsapp.InventoryRow `json:"inventory_after,omitempty"`
	SampleReserveIDs []string             `json:"sample_reservation_ids,omitempty"`
	ExecutedAt       time.Time            `json:"executed_at"`
}

// DLQInjectRequest configures a synthetic DLQ envelope injection onto order.events.v1.dlq.
type DLQInjectRequest struct {
	StoreID   string `json:"store_id"`
	EventType string `json:"event_type"`
}

// DLQInjectResult returns metadata for the injected DLQ event ready for /ops inspection & replay.
type DLQInjectResult struct {
	DLQTopic      string    `json:"dlq_topic"`
	OriginalTopic string    `json:"original_topic"`
	EventID       string    `json:"event_id"`
	OrderID       string    `json:"order_id"`
	EventType     string    `json:"event_type"`
	InjectedAt    time.Time `json:"injected_at"`
}

// Simulator executes real HTTP flash-drop load bursts and Redpanda DLQ replay drills.
type Simulator struct {
	invBaseURL    string
	catBaseURL    string
	internalToken string
	tokens        *auth.TokenManager
	stockReader   StockReader
	dlqPub        DLQPublisher
	httpClient    *http.Client
	burstRunning  atomic.Bool
	lastDLQUnixMs atomic.Int64
}

// New constructs a Simulator with safe connection pooling and explicit timeouts.
func New(
	invBaseURL string,
	catBaseURL string,
	internalToken string,
	tokens *auth.TokenManager,
	stockReader StockReader,
	dlqPub DLQPublisher,
) *Simulator {
	return &Simulator{
		invBaseURL:    strings.TrimRight(strings.TrimSpace(invBaseURL), "/"),
		catBaseURL:    strings.TrimRight(strings.TrimSpace(catBaseURL), "/"),
		internalToken: internalToken,
		tokens:        tokens,
		stockReader:   stockReader,
		dlqPub:        dlqPub,
		httpClient: &http.Client{
			Timeout: 8 * time.Second,
			Transport: &http.Transport{
				MaxIdleConns:        256,
				MaxIdleConnsPerHost: 128,
				IdleConnTimeout:     60 * time.Second,
			},
		},
	}
}

// RunFlashDropBurst seeds/resets target stock cleanly and fires real concurrent POST /api/cart/reserve calls.
func (s *Simulator) RunFlashDropBurst(ctx context.Context, in BurstRequest) (BurstResult, error) {
	if s.invBaseURL == "" || s.tokens == nil {
		return BurstResult{}, apperr.ServiceUnavailable("SIMULATOR_UNAVAILABLE", "Inventory service URL or token manager is not configured.", nil)
	}
	if !s.burstRunning.CompareAndSwap(false, true) {
		return BurstResult{}, apperr.TooManyRequests("SIMULATOR_BUSY", "A flash-drop simulation burst is already in progress. Retry shortly.", 3)
	}
	defer s.burstRunning.Store(false)

	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()

	req := normalizeBurstRequest(in)

	version, err := s.resetInventoryPair(ctx, req.StoreID, req.ProductID, req.Stock)
	if err != nil {
		return BurstResult{}, err
	}
	if s.catBaseURL != "" {
		if err := s.seedCatalogPair(ctx, req.StoreID, req.ProductID, req.Stock, version); err != nil {
			return BurstResult{}, err
		}
	}

	var beforeRow *opsapp.InventoryRow
	if s.stockReader != nil {
		if row, readErr := s.stockReader.GetInventoryRow(ctx, req.StoreID, req.ProductID); readErr == nil {
			beforeRow = &row
		}
	}

	type buyerJob struct {
		token string
	}
	jobs := make(chan buyerJob, req.Requests)
	for i := 0; i < req.Requests; i++ {
		tok, issueErr := s.tokens.Issue(fmt.Sprintf("sim_burst_%s_%03d", uuid.NewString()[:8], i), "customer")
		if issueErr != nil {
			return BurstResult{}, apperr.Internal(fmt.Errorf("issue simulator jwt: %w", issueErr))
		}
		jobs <- buyerJob{token: tok}
	}
	close(jobs)

	payloadBytes, err := json.Marshal(map[string]any{
		"store_id":   req.StoreID,
		"product_id": req.ProductID,
		"qty":        req.QtyPerRequest,
	})
	if err != nil {
		return BurstResult{}, apperr.Internal(fmt.Errorf("marshal burst reserve payload: %w", err))
	}

	type heldReservation struct {
		id    string
		token string
	}

	var (
		reserved201    atomic.Int64
		conflicts409   atomic.Int64
		rateLimited429 atomic.Int64
		errors5xx      atomic.Int64
		otherErrors    atomic.Int64

		mu         sync.Mutex
		latencies  = make([]int64, 0, req.Requests)
		heldTokens = make([]heldReservation, 0, req.Requests)
	)

	start := time.Now()
	var wg sync.WaitGroup
	for w := 0; w < req.Concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for job := range jobs {
				attemptStart := time.Now()
				status, resID := s.fireReserveOnce(ctx, job.token, payloadBytes)
				elapsedMs := max(time.Since(attemptStart).Milliseconds(), 1)

				switch {
				case status == http.StatusCreated || status == http.StatusOK:
					reserved201.Add(1)
				case status == http.StatusConflict:
					conflicts409.Add(1)
				case status == http.StatusTooManyRequests:
					rateLimited429.Add(1)
				case status >= 500:
					errors5xx.Add(1)
				default:
					otherErrors.Add(1)
				}

				mu.Lock()
				latencies = append(latencies, elapsedMs)
				if resID != "" {
					heldTokens = append(heldTokens, heldReservation{id: resID, token: job.token})
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	durationMs := max(time.Since(start).Milliseconds(), 1)

	reservedUnits := reserved201.Load() * req.QtyPerRequest
	oversell := max(reservedUnits-req.Stock, 0)

	var afterRow *opsapp.InventoryRow
	conservationOK := oversell == 0
	if s.stockReader != nil {
		if row, readErr := s.stockReader.GetInventoryRow(ctx, req.StoreID, req.ProductID); readErr == nil {
			afterRow = &row
			if row.AvailableStock < 0 || row.ReservedStock < 0 || row.SoldStock < 0 ||
				row.TotalStock != row.AvailableStock+row.ReservedStock+row.SoldStock {
				conservationOK = false
			}
		}
	}

	if req.ReleaseAfter && len(heldTokens) > 0 {
		for _, h := range heldTokens {
			_ = s.releaseReservation(ctx, h.id, h.token)
		}
		if s.stockReader != nil {
			if row, readErr := s.stockReader.GetInventoryRow(ctx, req.StoreID, req.ProductID); readErr == nil {
				afterRow = &row
				if row.AvailableStock < 0 || row.ReservedStock < 0 || row.SoldStock < 0 ||
					row.TotalStock != row.AvailableStock+row.ReservedStock+row.SoldStock {
					conservationOK = false
				}
			}
		}
	}

	sampleIDs := make([]string, 0, min(5, len(heldTokens)))
	for i := 0; i < len(heldTokens) && i < 5; i++ {
		sampleIDs = append(sampleIDs, heldTokens[i].id)
	}

	return BurstResult{
		StoreID:          req.StoreID,
		ProductID:        req.ProductID,
		SeededStock:      req.Stock,
		RequestsSent:     req.Requests,
		Concurrency:      req.Concurrency,
		QtyPerRequest:    req.QtyPerRequest,
		Reserved201:      int(reserved201.Load()),
		Conflicts409:     int(conflicts409.Load()),
		RateLimited429:   int(rateLimited429.Load()),
		Errors5xx:        int(errors5xx.Load()),
		OtherErrors:      int(otherErrors.Load()),
		ReservedUnits:    reservedUnits,
		OversellUnits:    oversell,
		ConservationOK:   conservationOK,
		ReleasedAfter:    req.ReleaseAfter,
		DurationMs:       durationMs,
		P50LatencyMs:     percentileMs(latencies, 50),
		P95LatencyMs:     percentileMs(latencies, 95),
		InventoryBefore:  beforeRow,
		InventoryAfter:   afterRow,
		SampleReserveIDs: sampleIDs,
		ExecutedAt:       time.Now().UTC(),
	}, nil
}

// InjectDLQPoison publishes a structured synthetic order event onto order.events.v1.dlq for replay testing.
func (s *Simulator) InjectDLQPoison(ctx context.Context, in DLQInjectRequest) (DLQInjectResult, error) {
	if s.dlqPub == nil {
		return DLQInjectResult{}, apperr.ServiceUnavailable("BROKER_UNAVAILABLE", "DLQ broker publisher is not configured.", nil)
	}
	nowMs := time.Now().UTC().UnixMilli()
	prevMs := s.lastDLQUnixMs.Load()
	if nowMs-prevMs < 2000 {
		return DLQInjectResult{}, apperr.TooManyRequests("DLQ_INJECT_COOLDOWN", "Please wait 2 seconds between synthetic DLQ injections.", 2)
	}
	s.lastDLQUnixMs.CompareAndSwap(prevMs, nowMs)

	storeID := strings.TrimSpace(in.StoreID)
	if storeID == "" {
		storeID = "store_sim"
	}
	eventType := strings.TrimSpace(in.EventType)
	if eventType != "OrderCancelled" {
		eventType = "OrderConfirmed"
	}

	orderID := "ord_dlq_demo_" + uuid.NewString()[:8]
	status := "CONFIRMED"
	reason := ""
	if eventType == "OrderCancelled" {
		status = "CANCELLED"
		reason = "dlq_replay_verification"
	}

	innerPayload := map[string]any{
		"order_id":           orderID,
		"user_id":            "sim_dlq_demo",
		"store_id":           storeID,
		"reservation_id":     "res_dlq_demo_" + uuid.NewString()[:8],
		"status":             status,
		"total_amount_paise": int64(69900),
		"failure_reason":     reason,
	}
	env, rawEnv, err := outbox.NewEnvelope("order", orderID, 1, eventType, "corr_dlq_"+uuid.NewString()[:8], "", innerPayload)
	if err != nil {
		return DLQInjectResult{}, apperr.Internal(fmt.Errorf("build synthetic order envelope: %w", err))
	}

	dlqEnv := broker.DLQEnvelope{
		OriginalEventID: env.EventID,
		OriginalTopic:   broker.TopicOrderEvents,
		PartitionKey:    orderID,
		Consumer:        "notification-worker",
		Attempts:        5,
		ErrorCode:       "SIMULATED_PROVIDER_OUTAGE",
		ErrorMessage:    "Synthetic dead-letter event injected via /ops simulator for end-to-end replay check.",
		FailedAt:        time.Now().UTC(),
		OriginalPayload: rawEnv,
	}
	rawDLQ, err := json.Marshal(dlqEnv)
	if err != nil {
		return DLQInjectResult{}, apperr.Internal(fmt.Errorf("marshal dlq envelope: %w", err))
	}

	dlqTopic := broker.DLQTopic(broker.TopicOrderEvents)
	if err := s.dlqPub.PublishDLQ(ctx, broker.Message{
		Topic: dlqTopic,
		Key:   orderID,
		Value: rawDLQ,
	}); err != nil {
		return DLQInjectResult{}, apperr.ServiceUnavailable("BROKER_PUBLISH_FAILED", "Unable to publish synthetic DLQ event.", err)
	}

	return DLQInjectResult{
		DLQTopic:      dlqTopic,
		OriginalTopic: broker.TopicOrderEvents,
		EventID:       env.EventID,
		OrderID:       orderID,
		EventType:     eventType,
		InjectedAt:    time.Now().UTC(),
	}, nil
}

func (s *Simulator) resetInventoryPair(ctx context.Context, storeID, productID string, stock int64) (int64, error) {
	body, _ := json.Marshal(map[string]any{
		"store_id":   storeID,
		"product_id": productID,
		"stock":      stock,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.invBaseURL+"/internal/eval/reset", bytes.NewReader(body))
	if err != nil {
		return 0, apperr.Internal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(mw.HeaderInternalToken, s.internalToken)

	resp, err := s.httpClient.Do(req)
	if err != nil {
		return 0, apperr.ServiceUnavailable("INVENTORY_UNAVAILABLE", "Inventory service unreachable.", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return 0, apperr.ServiceUnavailable("INVENTORY_RESET_FAILED", fmt.Sprintf("Inventory reset failed (%d): %s", resp.StatusCode, strings.TrimSpace(string(raw))), nil)
	}
	var out struct {
		Version int64 `json:"version"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	if out.Version <= 0 {
		out.Version = 1
	}
	return out.Version, nil
}

func (s *Simulator) seedCatalogPair(ctx context.Context, storeID, productID string, stock, version int64) error {
	body, _ := json.Marshal(map[string]any{
		"store_id":      storeID,
		"product_id":    productID,
		"stock":         stock,
		"stock_version": version,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.catBaseURL+"/internal/eval/seed", bytes.NewReader(body))
	if err != nil {
		return apperr.Internal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(mw.HeaderInternalToken, s.internalToken)

	resp, err := s.httpClient.Do(req)
	if err != nil {
		return apperr.ServiceUnavailable("CATALOG_UNAVAILABLE", "Catalog service unreachable.", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return apperr.ServiceUnavailable("CATALOG_SEED_FAILED", fmt.Sprintf("Catalog seed failed (%d): %s", resp.StatusCode, strings.TrimSpace(string(raw))), nil)
	}
	return nil
}

func (s *Simulator) fireReserveOnce(ctx context.Context, bearerToken string, payload []byte) (int, string) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.invBaseURL+"/api/cart/reserve", bytes.NewReader(payload))
	if err != nil {
		return 0, ""
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+bearerToken)
	req.Header.Set(mw.HeaderCorrelationID, "sim_"+uuid.NewString()[:8])

	resp, err := s.httpClient.Do(req)
	if err != nil {
		return http.StatusServiceUnavailable, ""
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusCreated || resp.StatusCode == http.StatusOK {
		var out struct {
			ReservationID string `json:"reservation_id"`
		}
		if json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&out) == nil {
			return resp.StatusCode, out.ReservationID
		}
	} else {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 2048))
	}
	return resp.StatusCode, ""
}

func (s *Simulator) releaseReservation(ctx context.Context, reservationID, bearerToken string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, fmt.Sprintf("%s/api/cart/reservations/%s", s.invBaseURL, reservationID), nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+bearerToken)
	resp, err := s.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1024))
	return nil
}

func normalizeBurstRequest(in BurstRequest) BurstRequest {
	in.StoreID = strings.TrimSpace(in.StoreID)
	if in.StoreID == "" {
		in.StoreID = "store_sim"
	}
	in.ProductID = strings.TrimSpace(in.ProductID)
	if in.ProductID == "" {
		in.ProductID = "hot_01"
	}
	if in.Stock <= 0 {
		in.Stock = 10
	} else if in.Stock > 500 {
		in.Stock = 500
	}
	if in.Requests <= 0 {
		in.Requests = 50
	} else if in.Requests > 200 {
		in.Requests = 200
	}
	if in.Concurrency <= 0 {
		in.Concurrency = 25
	} else if in.Concurrency > 100 {
		in.Concurrency = 100
	}
	if in.Concurrency > in.Requests {
		in.Concurrency = in.Requests
	}
	if in.QtyPerRequest <= 0 {
		in.QtyPerRequest = 1
	} else if in.QtyPerRequest > 5 {
		in.QtyPerRequest = 5
	}
	return in
}

func percentileMs(samples []int64, pct int) int64 {
	if len(samples) == 0 {
		return 0
	}
	sorted := slices.Clone(samples)
	slices.Sort(sorted)
	idx := (pct*(len(sorted)-1) + 50) / 100
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}
