package patterns

import (
	"testing"
	"time"
)

func TestTokenBucketAllowsBurstThenDenies(t *testing.T) {
	clock := newFakeClock()
	limiter := NewTokenBucketLimiter(10, 3, clock.Now)

	for i := 0; i < 3; i++ {
		if decision := limiter.Allow("client", 1); !decision.Allowed {
			t.Fatalf("request %d denied inside the burst", i)
		}
	}

	denied := limiter.Allow("client", 1)
	if denied.Allowed {
		t.Fatal("fourth request should be denied")
	}
	if denied.Remaining != 0 {
		t.Fatalf("remaining = %d", denied.Remaining)
	}
	if denied.RetryAfterMS < 1 {
		t.Fatalf("retry after = %d", denied.RetryAfterMS)
	}
}

func TestTokenBucketRefillsOverTime(t *testing.T) {
	clock := newFakeClock()
	limiter := NewTokenBucketLimiter(10, 1, clock.Now)

	if !limiter.Allow("client", 1).Allowed {
		t.Fatal("first request should pass")
	}
	if limiter.Allow("client", 1).Allowed {
		t.Fatal("bucket should be empty")
	}

	clock.Advance(200 * time.Millisecond)
	if !limiter.Allow("client", 1).Allowed {
		t.Fatal("200ms at 10 rps should refill two tokens")
	}
}

func TestTokenBucketCapsAtBurst(t *testing.T) {
	clock := newFakeClock()
	limiter := NewTokenBucketLimiter(10, 2, clock.Now)
	limiter.Allow("client", 1)

	clock.Advance(time.Hour)

	for i := 0; i < 2; i++ {
		if !limiter.Allow("client", 1).Allowed {
			t.Fatalf("request %d should pass with a full bucket", i)
		}
	}
	if limiter.Allow("client", 1).Allowed {
		t.Fatal("the bucket must not grow past the burst")
	}
}

func TestTokenBucketIsPerKey(t *testing.T) {
	clock := newFakeClock()
	limiter := NewTokenBucketLimiter(1, 1, clock.Now)

	if !limiter.Allow("a", 1).Allowed {
		t.Fatal("first key should pass")
	}
	if !limiter.Allow("b", 1).Allowed {
		t.Fatal("a second key has its own budget")
	}
	if limiter.Allow("a", 1).Allowed {
		t.Fatal("key a should be exhausted")
	}
}

func TestTokenBucketCostAboveBurstIsAlwaysDenied(t *testing.T) {
	limiter := NewTokenBucketLimiter(10, 2, newFakeClock().Now)
	if limiter.Allow("client", 5).Allowed {
		t.Fatal("a cost above the burst can never be satisfied")
	}
}

func TestTokenBucketSurvivesClockGoingBackwards(t *testing.T) {
	clock := newFakeClock()
	limiter := NewTokenBucketLimiter(10, 1, clock.Now)
	limiter.Allow("client", 1)

	clock.Advance(-time.Minute)
	decision := limiter.Allow("client", 1)
	if decision.Allowed {
		t.Fatal("a backwards clock must not mint tokens")
	}
}
