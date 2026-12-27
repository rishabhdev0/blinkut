package cache

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// RateRule specifies token-bucket parameters for an endpoint or identity tier.
type RateRule struct {
	Capacity     int
	RefillPerSec float64
	Cost         int
}

// RateDecision conveys whether a request passed token-bucket checks and suggested backoff.
type RateDecision struct {
	Allowed           bool
	Remaining         int
	RetryAfterSeconds int
}

var tokenBucketScript = redis.NewScript(`
local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local rate = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])

local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

local vals = redis.call('HMGET', key, 'tokens', 'updated_ms')
local tokens = tonumber(vals[1])
local updated_ms = tonumber(vals[2])

if tokens == nil or updated_ms == nil then
	tokens = capacity
	updated_ms = now_ms
else
	local elapsed_sec = math.max(0, (now_ms - updated_ms) / 1000.0)
	tokens = math.min(capacity, tokens + elapsed_sec * rate)
	updated_ms = now_ms
end

local ttl_ms = math.max(5000, math.ceil((capacity / math.max(rate, 0.001)) * 1000) * 2)

if tokens >= cost then
	tokens = tokens - cost
	redis.call('HSET', key, 'tokens', tostring(tokens), 'updated_ms', tostring(updated_ms))
	redis.call('PEXPIRE', key, ttl_ms)
	return {1, math.floor(tokens), 0}
end

local deficit = cost - tokens
local retry_sec = math.max(1, math.ceil(deficit / math.max(rate, 0.001)))
redis.call('HSET', key, 'tokens', tostring(tokens), 'updated_ms', tostring(updated_ms))
redis.call('PEXPIRE', key, ttl_ms)
return {0, 0, retry_sec}
`)

// RateLimiter evaluates atomic Redis-backed token buckets across distributed service replicas.
type RateLimiter struct {
	client *Client
}

// NewRateLimiter constructs a RateLimiter backed by client (nil client cleanly fails open).
func NewRateLimiter(client *Client) *RateLimiter {
	return &RateLimiter{client: client}
}

// Allow checks and consumes tokens for key under rule. If Redis is unavailable, it fails open
// cleanly so downstream bulkheads remain the deterministic backpressure boundary.
func (l *RateLimiter) Allow(ctx context.Context, key string, rule RateRule) (RateDecision, error) {
	if l == nil || l.client == nil || rule.Capacity <= 0 || rule.RefillPerSec <= 0 {
		return RateDecision{Allowed: true}, nil
	}
	cost := rule.Cost
	if cost <= 0 {
		cost = 1
	}

	raw, err := l.client.Eval(ctx, tokenBucketScript, []string{key}, rule.Capacity, rule.RefillPerSec, cost)
	if err != nil {
		// Fail open on Redis outage; replica bulkheads protect PostgreSQL.
		return RateDecision{Allowed: true}, err
	}

	arr, ok := raw.([]any)
	if !ok || len(arr) != 3 {
		return RateDecision{Allowed: true}, fmt.Errorf("unexpected token bucket script result: %T", raw)
	}
	allowedInt, ok1 := asInt64(arr[0])
	remInt, ok2 := asInt64(arr[1])
	retryInt, ok3 := asInt64(arr[2])
	if !ok1 || !ok2 || !ok3 {
		return RateDecision{Allowed: true}, fmt.Errorf("invalid token bucket numeric fields")
	}

	dec := RateDecision{
		Allowed:           allowedInt == 1,
		Remaining:         int(remInt),
		RetryAfterSeconds: int(retryInt),
	}
	if !dec.Allowed && dec.RetryAfterSeconds < 1 {
		dec.RetryAfterSeconds = 1
	}
	return dec, nil
}

// RateKeyUser formats the standard per-user Redis rate-limit key.
func RateKeyUser(userID, operation string) string {
	return "rate:user:" + userID + ":" + operation
}

// RateKeyIP formats the standard per-IP Redis rate-limit key.
func RateKeyIP(ip, operation string) string {
	return "rate:ip:" + ip + ":" + operation
}

func asInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case int64:
		return n, true
	case int:
		return int64(n), true
	case float64:
		return int64(n), true
	default:
		return 0, false
	}
}

// RetryAfterFromDuration converts duration into an integer ceiling >= 1 second.
func RetryAfterFromDuration(d time.Duration) int {
	secs := int((d + time.Second - 1) / time.Second)
	if secs < 1 {
		return 1
	}
	return secs
}
