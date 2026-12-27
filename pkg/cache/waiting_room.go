package cache

import (
	"context"
	"fmt"
	"time"

	"github.com/blinkut/blinkut/pkg/resilience"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

// WaitingRoomConfig tunes bounded concurrency slots and queue behavior per flash SKU.
type WaitingRoomConfig struct {
	MaxInflightPerSKU  int
	LocalBulkheadCap   int
	LeaseTTL           time.Duration
	QueueTTL           time.Duration
	EstimatedDrainRate int
}

// AdmissionTicket summarizes whether a reservation attempt entered or was placed in the waiting room.
type AdmissionTicket struct {
	Admitted          bool   `json:"admitted"`
	LeaseID           string `json:"lease_id,omitempty"`
	ActiveInflight    int64  `json:"active_inflight"`
	QueuePosition     int64  `json:"queue_position,omitempty"`
	QueueDepth        int64  `json:"queue_depth"`
	RetryAfterSeconds int    `json:"retry_after_seconds,omitempty"`
}

var acquireAdmissionScript = redis.NewScript(`
local active_key = KEYS[1]
local queue_key = KEYS[2]

local max_inflight = tonumber(ARGV[1])
local lease_ms = tonumber(ARGV[2])
local queue_ttl_ms = tonumber(ARGV[3])
local lease_id = ARGV[4]
local user_id = ARGV[5]

local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

redis.call('ZREMRANGEBYSCORE', active_key, '-inf', now_ms)
redis.call('ZREMRANGEBYSCORE', queue_key, '-inf', now_ms - queue_ttl_ms)

local active_count = redis.call('ZCARD', active_key)
if active_count < max_inflight then
	redis.call('ZREM', queue_key, user_id)
	redis.call('ZADD', active_key, now_ms + lease_ms, lease_id)
	redis.call('PEXPIRE', active_key, math.max(10000, lease_ms * 4))
	return {1, active_count + 1, 0, redis.call('ZCARD', queue_key)}
end

redis.call('ZADD', queue_key, 'NX', now_ms, user_id)
redis.call('PEXPIRE', queue_key, math.max(15000, queue_ttl_ms))
local rank = redis.call('ZRANK', queue_key, user_id)
local pos = 1
if rank ~= nil and rank ~= false then
	pos = tonumber(rank) + 1
end
local depth = redis.call('ZCARD', queue_key)
return {0, active_count, pos, depth}
`)

var releaseAdmissionScript = redis.NewScript(`
local active_key = KEYS[1]
local lease_id = ARGV[1]
return redis.call('ZREM', active_key, lease_id)
`)

// WaitingRoom bounds concurrent reservations per hot (store_id, product_id) across Redis
// and enforces an in-process bulkhead fallback if Redis is disabled or degraded.
type WaitingRoom struct {
	client   *Client
	cfg      WaitingRoomConfig
	bulkhead *resilience.Bulkhead
}

// NewWaitingRoom constructs a WaitingRoom gate. client may be nil (local bulkhead still protects DB).
func NewWaitingRoom(client *Client, cfg WaitingRoomConfig) *WaitingRoom {
	if cfg.MaxInflightPerSKU <= 0 {
		cfg.MaxInflightPerSKU = 128
	}
	if cfg.LocalBulkheadCap <= 0 {
		cfg.LocalBulkheadCap = cfg.MaxInflightPerSKU
	}
	if cfg.LeaseTTL <= 0 {
		cfg.LeaseTTL = 5 * time.Second
	}
	if cfg.QueueTTL <= 0 {
		cfg.QueueTTL = 30 * time.Second
	}
	if cfg.EstimatedDrainRate <= 0 {
		cfg.EstimatedDrainRate = 100
	}
	return &WaitingRoom{
		client:   client,
		cfg:      cfg,
		bulkhead: resilience.NewBulkhead(cfg.LocalBulkheadCap),
	}
}

// Enter attempts to acquire an active reservation slot for (storeID, productID, userID).
// Callers MUST invoke the returned release function when reservation execution finishes.
func (w *WaitingRoom) Enter(ctx context.Context, storeID, productID, userID string) (AdmissionTicket, func(), error) {
	if w == nil {
		return AdmissionTicket{Admitted: true}, func() {}, nil
	}
	releaseLocal, ok := w.bulkhead.Acquire(ctx)
	if !ok {
		return AdmissionTicket{
			Admitted:          false,
			ActiveInflight:    int64(w.bulkhead.InFlight()),
			RetryAfterSeconds: 1,
		}, func() {}, nil
	}

	if w.client == nil {
		return AdmissionTicket{
			Admitted:       true,
			ActiveInflight: int64(w.bulkhead.InFlight()),
		}, releaseLocal, nil
	}

	leaseID := "lease_" + uuid.NewString()
	activeKey, queueKey := admissionKeys(storeID, productID)
	raw, err := w.client.Eval(
		ctx,
		acquireAdmissionScript,
		[]string{activeKey, queueKey},
		w.cfg.MaxInflightPerSKU,
		w.cfg.LeaseTTL.Milliseconds(),
		w.cfg.QueueTTL.Milliseconds(),
		leaseID,
		userID,
	)
	if err != nil {
		// Degrade cleanly to the local bulkhead when Redis is unavailable.
		return AdmissionTicket{
			Admitted:       true,
			ActiveInflight: int64(w.bulkhead.InFlight()),
		}, releaseLocal, err
	}

	arr, ok := raw.([]any)
	if !ok || len(arr) != 4 {
		return AdmissionTicket{Admitted: true}, releaseLocal, fmt.Errorf("unexpected admission result: %T", raw)
	}
	admittedInt, _ := asInt64(arr[0])
	activeCount, _ := asInt64(arr[1])
	pos, _ := asInt64(arr[2])
	depth, _ := asInt64(arr[3])

	if admittedInt == 1 {
		release := func() {
			defer releaseLocal()
			relCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_, _ = w.client.Eval(relCtx, releaseAdmissionScript, []string{activeKey}, leaseID)
		}
		return AdmissionTicket{
			Admitted:       true,
			LeaseID:        leaseID,
			ActiveInflight: activeCount,
			QueueDepth:     depth,
		}, release, nil
	}

	releaseLocal()
	retryAfter := int(pos/int64(w.cfg.EstimatedDrainRate)) + 1
	if retryAfter < 1 {
		retryAfter = 1
	}
	return AdmissionTicket{
		Admitted:          false,
		ActiveInflight:    activeCount,
		QueuePosition:     pos,
		QueueDepth:        depth,
		RetryAfterSeconds: retryAfter,
	}, func() {}, nil
}

// Status returns current active inflight slots, queue depth, and optional user queue position.
func (w *WaitingRoom) Status(ctx context.Context, storeID, productID, userID string) (AdmissionTicket, error) {
	if w == nil {
		return AdmissionTicket{Admitted: true}, nil
	}
	if w.client == nil {
		inflight := int64(w.bulkhead.InFlight())
		return AdmissionTicket{
			Admitted:       inflight < int64(w.bulkhead.Cap()),
			ActiveInflight: inflight,
		}, nil
	}

	activeKey, queueKey := admissionKeys(storeID, productID)
	activeCount, err := w.client.ZCard(ctx, activeKey)
	if err != nil {
		return AdmissionTicket{}, err
	}
	depth, err := w.client.ZCard(ctx, queueKey)
	if err != nil {
		return AdmissionTicket{}, err
	}

	var pos int64
	if userID != "" {
		rank, found, err := w.client.ZRank(ctx, queueKey, userID)
		if err != nil {
			return AdmissionTicket{}, err
		}
		if found {
			pos = rank + 1
		}
	}

	admitted := activeCount < int64(w.cfg.MaxInflightPerSKU) && pos == 0
	retryAfter := 0
	if !admitted {
		effectivePos := pos
		if effectivePos <= 0 {
			effectivePos = depth + 1
		}
		retryAfter = int(effectivePos/int64(w.cfg.EstimatedDrainRate)) + 1
	}
	return AdmissionTicket{
		Admitted:          admitted,
		ActiveInflight:    activeCount,
		QueuePosition:     pos,
		QueueDepth:        depth,
		RetryAfterSeconds: retryAfter,
	}, nil
}

// Clear resets waiting room active/queue keys for a freshly seeded evaluation pair.
func (w *WaitingRoom) Clear(ctx context.Context, storeID, productID string) error {
	if w == nil || w.client == nil {
		return nil
	}
	activeKey, queueKey := admissionKeys(storeID, productID)
	return w.client.Delete(ctx, activeKey, queueKey)
}

func admissionKeys(storeID, productID string) (string, string) {
	return "admission:store:" + storeID + ":product:" + productID,
		"admission:queue:store:" + storeID + ":product:" + productID
}
