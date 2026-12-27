// Package cache provides circuit-broken Redis caching, request coalescing, token-bucket rate limiting,
// and atomic flash waiting-room admission control.
package cache

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strconv"
	"strings"
	"time"

	"github.com/blinkut/blinkut/pkg/resilience"
	"github.com/redis/go-redis/v9"
)

// ErrCircuitOpen is returned when the Redis circuit breaker is open.
var ErrCircuitOpen = resilience.ErrCircuitOpen

// Config configures a circuit-broken Redis Client.
type Config struct {
	Addr             string
	Password         string
	DB               int
	PoolSize         int
	DialTimeout      time.Duration
	ReadTimeout      time.Duration
	WriteTimeout     time.Duration
	FailureThreshold int
	OpenTimeout      time.Duration
}

// Client wraps a go-redis Client with fail-fast circuit breaking and jittered TTL helpers.
type Client struct {
	rdb     *redis.Client
	breaker *resilience.CircuitBreaker
}

// NewClient constructs a Client from cfg and verifies connectivity with a bounded startup ping.
func NewClient(cfg Config) (*Client, error) {
	if strings.TrimSpace(cfg.Addr) == "" {
		return nil, fmt.Errorf("redis address is required")
	}
	if cfg.PoolSize <= 0 {
		cfg.PoolSize = 64
	}
	if cfg.DialTimeout <= 0 {
		cfg.DialTimeout = 2 * time.Second
	}
	if cfg.ReadTimeout <= 0 {
		cfg.ReadTimeout = 500 * time.Millisecond
	}
	if cfg.WriteTimeout <= 0 {
		cfg.WriteTimeout = 500 * time.Millisecond
	}

	rdb := redis.NewClient(&redis.Options{
		Addr:         cfg.Addr,
		Password:     cfg.Password,
		DB:           cfg.DB,
		PoolSize:     cfg.PoolSize,
		DialTimeout:  cfg.DialTimeout,
		ReadTimeout:  cfg.ReadTimeout,
		WriteTimeout: cfg.WriteTimeout,
	})

	c := newWrappedClient(rdb, cfg.FailureThreshold, cfg.OpenTimeout)
	ctx, cancel := context.WithTimeout(context.Background(), cfg.DialTimeout)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		_ = rdb.Close()
		return nil, fmt.Errorf("ping redis %s: %w", cfg.Addr, err)
	}
	return c, nil
}

// NewClientFromRedis wraps an existing go-redis client with circuit-breaking defaults.
func NewClientFromRedis(rdb *redis.Client) *Client {
	return newWrappedClient(rdb, 5, 10*time.Second)
}

// ConnectOptional initializes a circuit-broken Redis client when cfg.Addr is set.
// If Redis is unreachable on startup, it returns a lazy circuit-broken client so services stay up via DB fallbacks.
func ConnectOptional(cfg Config, log *slog.Logger) *Client {
	if strings.TrimSpace(cfg.Addr) == "" {
		return nil
	}
	if cfg.PoolSize <= 0 {
		cfg.PoolSize = 64
	}
	if cfg.DialTimeout <= 0 {
		cfg.DialTimeout = 2 * time.Second
	}
	if cfg.ReadTimeout <= 0 {
		cfg.ReadTimeout = 500 * time.Millisecond
	}
	if cfg.WriteTimeout <= 0 {
		cfg.WriteTimeout = 500 * time.Millisecond
	}

	rdb := redis.NewClient(&redis.Options{
		Addr:         cfg.Addr,
		Password:     cfg.Password,
		DB:           cfg.DB,
		PoolSize:     cfg.PoolSize,
		DialTimeout:  cfg.DialTimeout,
		ReadTimeout:  cfg.ReadTimeout,
		WriteTimeout: cfg.WriteTimeout,
	})
	cl := newWrappedClient(rdb, cfg.FailureThreshold, cfg.OpenTimeout)

	pingCtx, cancel := context.WithTimeout(context.Background(), cfg.DialTimeout)
	defer cancel()
	if err := rdb.Ping(pingCtx).Err(); err != nil && log != nil {
		log.Warn("redis_startup_unreachable_using_fallback", slog.String("addr", cfg.Addr), slog.String("error", err.Error()))
	}
	return cl
}

func newWrappedClient(rdb *redis.Client, threshold int, openTimeout time.Duration) *Client {
	if threshold <= 0 {
		threshold = 5
	}
	if openTimeout <= 0 {
		openTimeout = 10 * time.Second
	}
	cb := resilience.NewCircuitBreaker(resilience.BreakerConfig{
		Name:              "redis",
		FailureThreshold:  threshold,
		OpenTimeout:       openTimeout,
		HalfOpenMaxProbes: 1,
		ShouldTrip: func(err error) bool {
			return err != nil && !errors.Is(err, redis.Nil) && !errors.Is(err, context.Canceled)
		},
	})
	return &Client{rdb: rdb, breaker: cb}
}

// Close closes the underlying Redis connection pool.
func (c *Client) Close() error {
	if c == nil || c.rdb == nil {
		return nil
	}
	return c.rdb.Close()
}

// Ping verifies Redis connectivity without counting against normal operational state.
func (c *Client) Ping(ctx context.Context) error {
	if c == nil || c.rdb == nil {
		return fmt.Errorf("redis client uninitialized")
	}
	return c.rdb.Ping(ctx).Err()
}

// BreakerState reports the current state of the Redis circuit breaker.
func (c *Client) BreakerState() resilience.CircuitState {
	if c == nil || c.breaker == nil {
		return resilience.StateOpen
	}
	return c.breaker.State()
}

// Get fetches cached bytes for key, distinguishing cache misses from infrastructure errors.
func (c *Client) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if c == nil || c.rdb == nil {
		return nil, false, ErrCircuitOpen
	}
	var raw []byte
	var hit bool
	err := c.breaker.Execute(ctx, func(execCtx context.Context) error {
		val, getErr := c.rdb.Get(execCtx, key).Bytes()
		if errors.Is(getErr, redis.Nil) {
			hit = false
			return nil
		}
		if getErr != nil {
			return getErr
		}
		raw = val
		hit = true
		return nil
	})
	if err != nil {
		return nil, false, err
	}
	return raw, hit, nil
}

// SetWithJitter stores val under key using baseTTL plus a random jitter in [0, maxJitter).
func (c *Client) SetWithJitter(ctx context.Context, key string, val []byte, baseTTL, maxJitter time.Duration) error {
	if c == nil || c.rdb == nil {
		return ErrCircuitOpen
	}
	ttl := JitteredTTL(baseTTL, maxJitter)
	return c.breaker.Execute(ctx, func(execCtx context.Context) error {
		return c.rdb.Set(execCtx, key, val, ttl).Err()
	})
}

// Delete removes one or more keys immediately.
func (c *Client) Delete(ctx context.Context, keys ...string) error {
	if c == nil || c.rdb == nil || len(keys) == 0 {
		return nil
	}
	return c.breaker.Execute(ctx, func(execCtx context.Context) error {
		return c.rdb.Del(execCtx, keys...).Err()
	})
}

// IncrVersion atomically increments a generation counter used for O(1) cache-page invalidation.
func (c *Client) IncrVersion(ctx context.Context, key string) (int64, error) {
	if c == nil || c.rdb == nil {
		return 0, ErrCircuitOpen
	}
	var ver int64
	err := c.breaker.Execute(ctx, func(execCtx context.Context) error {
		v, incrErr := c.rdb.Incr(execCtx, key).Result()
		if incrErr != nil {
			return incrErr
		}
		ver = v
		return nil
	})
	return ver, err
}

// GetVersion reads an integer generation counter, returning 0 when absent.
func (c *Client) GetVersion(ctx context.Context, key string) (int64, error) {
	if c == nil || c.rdb == nil {
		return 0, ErrCircuitOpen
	}
	var ver int64
	err := c.breaker.Execute(ctx, func(execCtx context.Context) error {
		raw, getErr := c.rdb.Get(execCtx, key).Result()
		if errors.Is(getErr, redis.Nil) {
			ver = 0
			return nil
		}
		if getErr != nil {
			return getErr
		}
		parsed, parseErr := strconv.ParseInt(raw, 10, 64)
		if parseErr != nil {
			ver = 0
			return nil
		}
		ver = parsed
		return nil
	})
	return ver, err
}

// Eval runs a Redis Lua script under the Redis circuit breaker.
func (c *Client) Eval(ctx context.Context, script *redis.Script, keys []string, args ...any) (any, error) {
	if c == nil || c.rdb == nil {
		return nil, ErrCircuitOpen
	}
	var out any
	err := c.breaker.Execute(ctx, func(execCtx context.Context) error {
		res, runErr := script.Run(execCtx, c.rdb, keys, args...).Result()
		if runErr != nil {
			return runErr
		}
		out = res
		return nil
	})
	return out, err
}

// ZCard returns the cardinality of sorted set key.
func (c *Client) ZCard(ctx context.Context, key string) (int64, error) {
	if c == nil || c.rdb == nil {
		return 0, ErrCircuitOpen
	}
	var count int64
	err := c.breaker.Execute(ctx, func(execCtx context.Context) error {
		n, zErr := c.rdb.ZCard(execCtx, key).Result()
		if zErr != nil {
			return zErr
		}
		count = n
		return nil
	})
	return count, err
}

// ZRank returns the 0-based rank of member in sorted set key, or -1 if absent.
func (c *Client) ZRank(ctx context.Context, key, member string) (int64, bool, error) {
	if c == nil || c.rdb == nil {
		return -1, false, ErrCircuitOpen
	}
	var rank int64 = -1
	var found bool
	err := c.breaker.Execute(ctx, func(execCtx context.Context) error {
		r, zErr := c.rdb.ZRank(execCtx, key, member).Result()
		if errors.Is(zErr, redis.Nil) {
			return nil
		}
		if zErr != nil {
			return zErr
		}
		rank = r
		found = true
		return nil
	})
	return rank, found, err
}

// Publish sends a best-effort Pub/Sub message onto channel for live SSE fan-out.
func (c *Client) Publish(ctx context.Context, channel string, payload []byte) error {
	if c == nil || c.rdb == nil {
		return nil
	}
	return c.breaker.Execute(ctx, func(execCtx context.Context) error {
		return c.rdb.Publish(execCtx, channel, payload).Err()
	})
}

// Subscribe opens a Redis Pub/Sub subscription for live stream listeners.
func (c *Client) Subscribe(ctx context.Context, channels ...string) (*redis.PubSub, error) {
	if c == nil || c.rdb == nil {
		return nil, ErrCircuitOpen
	}
	ps := c.rdb.Subscribe(ctx, channels...)
	if _, err := ps.Receive(ctx); err != nil {
		_ = ps.Close()
		return nil, err
	}
	return ps, nil
}

// JitteredTTL computes base plus a uniform random jitter up to maxJitter.
func JitteredTTL(base, maxJitter time.Duration) time.Duration {
	if base <= 0 {
		base = 30 * time.Second
	}
	if maxJitter <= 0 {
		return base
	}
	return base + time.Duration(rand.Int64N(int64(maxJitter)))
}
