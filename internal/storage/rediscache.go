package storage

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/samuel/orderflow/internal/domain"
	"github.com/samuel/orderflow/internal/patterns"
)

// Cache is the small cache contract shared by the in-memory and Redis adapters.
type Cache interface {
	Get(ctx context.Context, key string) (string, bool, error)
	Set(ctx context.Context, key, value string, ttl time.Duration) error
	Delete(ctx context.Context, keys ...string) (int, error)
	Incr(ctx context.Context, key string, ttl time.Duration) (int, error)
	Degraded() bool
}

// TokenBucketLua implements the distributed token bucket atomically.
const TokenBucketLua = `
local key    = KEYS[1]
local rate   = tonumber(ARGV[1])
local burst  = tonumber(ARGV[2])
local cost   = tonumber(ARGV[3])
local now_ms = tonumber(ARGV[4])

local data   = redis.call('HMGET', key, 'tokens', 'ts')
local tokens = tonumber(data[1])
local ts     = tonumber(data[2])

if tokens == nil then
  tokens = burst
  ts = now_ms
end

local elapsed = math.max(0, now_ms - ts) / 1000.0
tokens = math.min(burst, tokens + elapsed * rate)

local allowed = 0
local retry_ms = 0
if tokens >= cost then
  tokens = tokens - cost
  allowed = 1
else
  retry_ms = math.ceil((cost - tokens) / rate * 1000)
end

redis.call('HSET', key, 'tokens', tokens, 'ts', now_ms)
redis.call('PEXPIRE', key, math.ceil(burst / rate * 1000) + 1000)
return {allowed, math.floor(tokens), retry_ms}
`

// RedisClient is the small subset of Redis the adapters use.
type RedisClient interface {
	Get(ctx context.Context, key string) (string, bool, error)
	Set(ctx context.Context, key, value string, ttl time.Duration) error
	Delete(ctx context.Context, keys ...string) (int64, error)
	Incr(ctx context.Context, key string, ttl time.Duration) (int64, error)
	RunScript(ctx context.Context, script string, keys []string, args ...any) ([]any, error)
}

// GoRedisClient adapts *redis.Client to RedisClient.
type GoRedisClient struct {
	client *redis.Client
}

// NewGoRedisClient wraps a go-redis client.
func NewGoRedisClient(client *redis.Client) *GoRedisClient {
	return &GoRedisClient{client: client}
}

// NewGoRedisFromURL dials Redis from a redis:// URL.
func NewGoRedisFromURL(rawURL string) (*redis.Client, error) {
	options, err := redis.ParseURL(rawURL)
	if err != nil {
		return nil, err
	}
	return redis.NewClient(options), nil
}

// Get returns the value and whether the key existed.
func (c *GoRedisClient) Get(ctx context.Context, key string) (string, bool, error) {
	value, err := c.client.Get(ctx, key).Result()
	if err == redis.Nil {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return value, true, nil
}

// Set writes a value with a TTL.
func (c *GoRedisClient) Set(ctx context.Context, key, value string, ttl time.Duration) error {
	return c.client.Set(ctx, key, value, ttl).Err()
}

// Delete removes keys.
func (c *GoRedisClient) Delete(ctx context.Context, keys ...string) (int64, error) {
	return c.client.Del(ctx, keys...).Result()
}

// Incr bumps a counter and refreshes its TTL atomically.
func (c *GoRedisClient) Incr(ctx context.Context, key string, ttl time.Duration) (int64, error) {
	pipe := c.client.TxPipeline()
	incr := pipe.Incr(ctx, key)
	pipe.Expire(ctx, key, ttl)
	if _, err := pipe.Exec(ctx); err != nil {
		return 0, err
	}
	return incr.Val(), nil
}

// RunScript executes a Lua script.
func (c *GoRedisClient) RunScript(ctx context.Context, script string, keys []string, args ...any) ([]any, error) {
	value, err := redis.NewScript(script).Run(ctx, c.client, keys, args...).Result()
	if err != nil {
		return nil, err
	}
	list, ok := value.([]any)
	if !ok {
		return nil, domain.NewDependencyError("unexpected script result")
	}
	return list, nil
}

// RedisCache is an L2 cache with an in-process L1 in front of it.
type RedisCache struct {
	client  RedisClient
	l1      *patterns.LRUCache[string, string]
	breaker *patterns.CircuitBreaker

	mu       sync.Mutex
	degraded bool
}

// RedisCacheOption customises a RedisCache.
type RedisCacheOption func(*RedisCache)

// WithLocalCapacity sets the L1 size.
func WithLocalCapacity(capacity int) RedisCacheOption {
	return func(c *RedisCache) { c.l1 = patterns.NewLRUCache[string, string](capacity) }
}

// WithRedisBreaker injects a breaker.
func WithRedisBreaker(breaker *patterns.CircuitBreaker) RedisCacheOption {
	return func(c *RedisCache) { c.breaker = breaker }
}

// NewRedisCache builds a cache around client.
func NewRedisCache(client RedisClient, opts ...RedisCacheOption) *RedisCache {
	cache := &RedisCache{
		client:  client,
		l1:      patterns.NewLRUCache[string, string](2048),
		breaker: patterns.NewCircuitBreaker("redis", patterns.DefaultBreakerConfig(), nil),
	}
	for _, opt := range opts {
		opt(cache)
	}
	return cache
}

type cacheLookup struct {
	value string
	found bool
}

// Get serves from L1 first, then Redis. Redis failures degrade silently.
func (c *RedisCache) Get(ctx context.Context, key string) (string, bool, error) {
	if value, ok := c.l1.Get(key); ok {
		return value, true, nil
	}
	result, err := patterns.CallT(c.breaker, func() (cacheLookup, error) {
		value, found, err := c.client.Get(ctx, key)
		return cacheLookup{value: value, found: found}, err
	})
	if err != nil {
		c.markDegraded(err)
		return "", false, nil
	}
	if !result.found {
		return "", false, nil
	}
	c.l1.Put(key, result.value)
	return result.value, true, nil
}

// Set writes L1 and Redis; Redis errors do not fail the caller.
func (c *RedisCache) Set(ctx context.Context, key, value string, ttl time.Duration) error {
	c.l1.Put(key, value)
	if ttl < time.Second {
		ttl = time.Second
	}
	err := c.breaker.Call(func() error { return c.client.Set(ctx, key, value, ttl) })
	if err != nil {
		c.markDegraded(err)
	}
	return nil
}

// Delete removes keys from both tiers.
func (c *RedisCache) Delete(ctx context.Context, keys ...string) (int, error) {
	for _, key := range keys {
		c.l1.Delete(key)
	}
	if len(keys) == 0 {
		return 0, nil
	}
	removed, err := patterns.CallT(c.breaker, func() (int64, error) {
		return c.client.Delete(ctx, keys...)
	})
	if err != nil {
		c.markDegraded(err)
		return 0, nil
	}
	return int(removed), nil
}

// Incr is used for quotas, so a degraded cache surfaces the error instead of
// silently letting traffic through.
func (c *RedisCache) Incr(ctx context.Context, key string, ttl time.Duration) (int, error) {
	value, err := patterns.CallT(c.breaker, func() (int64, error) {
		return c.client.Incr(ctx, key, ttl)
	})
	if err != nil {
		c.markDegraded(err)
		return 0, err
	}
	return int(value), nil
}

// Degraded reports whether Redis has failed since startup.
func (c *RedisCache) Degraded() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.degraded
}

// LocalHitRatio exposes the L1 hit ratio for metrics.
func (c *RedisCache) LocalHitRatio() float64 { return c.l1.HitRatio() }

func (c *RedisCache) markDegraded(err error) {
	c.mu.Lock()
	first := !c.degraded
	c.degraded = true
	c.mu.Unlock()
	if first {
		slog.Warn("redis degraded, serving from L1 only", "error", err)
	}
}

// RedisRateLimiter is a distributed token bucket with a local fallback.
type RedisRateLimiter struct {
	client   RedisClient
	rate     float64
	burst    int
	breaker  *patterns.CircuitBreaker
	fallback *patterns.TokenBucketLimiter
	clock    func() time.Time
}

// RedisLimiterOption customises a RedisRateLimiter.
type RedisLimiterOption func(*RedisRateLimiter)

// WithLimiterBreaker injects a breaker.
func WithLimiterBreaker(breaker *patterns.CircuitBreaker) RedisLimiterOption {
	return func(l *RedisRateLimiter) { l.breaker = breaker }
}

// WithLimiterFallback overrides the local bucket.
func WithLimiterFallback(fallback *patterns.TokenBucketLimiter) RedisLimiterOption {
	return func(l *RedisRateLimiter) { l.fallback = fallback }
}

// NewRedisRateLimiter builds a limiter.
func NewRedisRateLimiter(client RedisClient, rate float64, burst int, opts ...RedisLimiterOption) *RedisRateLimiter {
	limiter := &RedisRateLimiter{
		client:   client,
		rate:     rate,
		burst:    burst,
		breaker:  patterns.NewCircuitBreaker("redis-limiter", patterns.DefaultBreakerConfig(), nil),
		fallback: patterns.NewTokenBucketLimiter(rate, burst, nil),
		clock:    time.Now,
	}
	for _, opt := range opts {
		opt(limiter)
	}
	return limiter
}

// Allow asks the distributed bucket, falling back to the local one.
func (l *RedisRateLimiter) Allow(ctx context.Context, key string, cost int) patterns.Decision {
	nowMS := l.clock().UnixMilli()
	result, err := patterns.CallT(l.breaker, func() ([]any, error) {
		return l.client.RunScript(ctx, TokenBucketLua,
			[]string{"rl:" + key},
			l.rate, l.burst, cost, nowMS)
	})
	if err != nil {
		slog.Debug("redis limiter unavailable, using in-process bucket", "error", err)
		return l.fallback.Allow(key, cost)
	}
	allowed := intFromAny(at(result, 0))
	remaining := intFromAny(at(result, 1))
	retry := intFromAny(at(result, 2))
	return patterns.Decision{Allowed: allowed == 1, Remaining: remaining, RetryAfterMS: retry}
}

func intFromAny(value any) int {
	switch typed := value.(type) {
	case int64:
		return int(typed)
	case float64:
		return int(typed)
	case int:
		return typed
	default:
		return 0
	}
}

func at(values []any, index int) any {
	if index < 0 || index >= len(values) {
		return nil
	}
	return values[index]
}

// CachedOrderReader is a cache-aside reader around the DynamoDB repository.
type CachedOrderReader struct {
	cache *RedisCache
	load  func(ctx context.Context, orderID string) (string, error)
	ttl   time.Duration
}

// NewCachedOrderReader builds the reader; ttlSeconds <= 0 defaults to 60.
func NewCachedOrderReader(cache *RedisCache, load func(ctx context.Context, orderID string) (string, error), ttlSeconds int) *CachedOrderReader {
	if ttlSeconds <= 0 {
		ttlSeconds = 60
	}
	return &CachedOrderReader{cache: cache, load: load, ttl: time.Duration(ttlSeconds) * time.Second}
}

// Key is the versioned cache key; bump v1 when the record shape changes.
func (r *CachedOrderReader) Key(orderID string) string { return "order:v1:" + orderID }

// Get returns the cached payload, loading and populating on a miss.
func (r *CachedOrderReader) Get(ctx context.Context, orderID string) (string, bool, error) {
	key := r.Key(orderID)
	if value, ok, err := r.cache.Get(ctx, key); err != nil {
		return "", false, err
	} else if ok {
		return value, true, nil
	}
	value, err := r.load(ctx, orderID)
	if err != nil {
		return "", false, err
	}
	_ = r.cache.Set(ctx, key, value, r.ttl)
	return value, true, nil
}

func (r *CachedOrderReader) Invalidate(ctx context.Context, orderID string) error {
	_, err := r.cache.Delete(ctx, r.Key(orderID))
	return err
}
