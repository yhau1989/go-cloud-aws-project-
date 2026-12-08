package patterns

import (
	"sync"
	"time"
)

// Decision is the result of asking a limiter for permission.
type Decision struct {
	Allowed      bool
	Remaining    int
	RetryAfterMS int
}

// TokenBucketLimiter is a per-key lazy-refill token bucket. It is the local
// fallback when Redis is unavailable, so it must be cheap and allocation-light.
type TokenBucketLimiter struct {
	rate  float64
	burst int
	clock Clock

	mu      sync.Mutex
	buckets map[string]*bucket
}

type bucket struct {
	tokens   float64
	updated  time.Time
	lastSeen time.Time
}

// NewTokenBucketLimiter builds a limiter allowing rate tokens/second with the
// given burst.
func NewTokenBucketLimiter(rate float64, burst int, clock Clock) *TokenBucketLimiter {
	if clock == nil {
		clock = time.Now
	}
	if burst < 1 {
		burst = 1
	}
	return &TokenBucketLimiter{rate: rate, burst: burst, clock: clock, buckets: map[string]*bucket{}}
}

// Allow consumes cost tokens for key if available.
func (l *TokenBucketLimiter) Allow(key string, cost int) Decision {
	if cost < 1 {
		cost = 1
	}
	l.mu.Lock()
	defer l.mu.Unlock()

	now := l.clock()
	current, ok := l.buckets[key]
	if !ok {
		current = &bucket{tokens: float64(l.burst), updated: now}
		l.buckets[key] = current
	}
	elapsed := now.Sub(current.updated).Seconds()
	if elapsed > 0 {
		current.tokens += elapsed * l.rate
		if current.tokens > float64(l.burst) {
			current.tokens = float64(l.burst)
		}
		current.updated = now
	}
	current.lastSeen = now

	if current.tokens >= float64(cost) {
		current.tokens -= float64(cost)
		l.evictStale(now)
		return Decision{Allowed: true, Remaining: int(current.tokens)}
	}
	retry := 0
	if l.rate > 0 {
		retry = int((float64(cost)-current.tokens)/l.rate*1000) + 1
	}
	return Decision{Allowed: false, Remaining: 0, RetryAfterMS: retry}
}

func (l *TokenBucketLimiter) evictStale(now time.Time) {
	if len(l.buckets) < 1000 {
		return
	}
	cutoff := now.Add(-10 * time.Minute)
	for key, b := range l.buckets {
		if b.lastSeen.Before(cutoff) {
			delete(l.buckets, key)
		}
	}
}
