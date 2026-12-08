package patterns

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/samuel/orderflow/internal/domain"
)

type fakeClock struct{ now time.Time }

func (c *fakeClock) Now() time.Time { return c.now }

func (c *fakeClock) Advance(d time.Duration) { c.now = c.now.Add(d) }

func newFakeClock() *fakeClock { return &fakeClock{now: time.Unix(1_700_000_000, 0).UTC()} }

func TestBreakerOpensAfterThreshold(t *testing.T) {
	clock := newFakeClock()
	breaker := NewCircuitBreaker("dynamodb", DefaultBreakerConfig(), clock.Now)
	failure := errors.New("boom")

	for i := 0; i < DefaultBreakerConfig().FailureThreshold; i++ {
		if err := breaker.Call(func() error { return failure }); !errors.Is(err, failure) {
			t.Fatalf("attempt %d: err = %v", i, err)
		}
	}
	if got := breaker.State(); got != StateOpen {
		t.Fatalf("state = %v, want open", got)
	}
	if err := breaker.Call(func() error { return nil }); err == nil {
		t.Fatal("open breaker must reject without calling the guarded function")
	}
}

func TestBreakerHalfOpensAfterRecoveryTimeout(t *testing.T) {
	clock := newFakeClock()
	config := BreakerConfig{FailureThreshold: 1, RecoveryTimeout: 30 * time.Second, HalfOpenMaxCalls: 1}
	breaker := NewCircuitBreaker("dynamodb", config, clock.Now)

	_ = breaker.Call(func() error { return errors.New("boom") })
	if got := breaker.State(); got != StateOpen {
		t.Fatalf("state = %v, want open", got)
	}

	clock.Advance(29 * time.Second)
	if got := breaker.State(); got != StateOpen {
		t.Fatalf("state = %v, want still open before the cool-down", got)
	}

	clock.Advance(2 * time.Second)
	if got := breaker.State(); got != StateHalfOpen {
		t.Fatalf("state = %v, want half-open", got)
	}
}

func TestBreakerClosesAfterSuccessfulProbe(t *testing.T) {
	clock := newFakeClock()
	config := BreakerConfig{FailureThreshold: 1, RecoveryTimeout: time.Second, HalfOpenMaxCalls: 1}
	breaker := NewCircuitBreaker("dynamodb", config, clock.Now)

	_ = breaker.Call(func() error { return errors.New("boom") })
	clock.Advance(2 * time.Second)

	if err := breaker.Call(func() error { return nil }); err != nil {
		t.Fatalf("probe failed: %v", err)
	}
	if got := breaker.State(); got != StateClosed {
		t.Fatalf("state = %v, want closed", got)
	}
}

func TestBreakerCountsPanicsAsFailures(t *testing.T) {
	clock := newFakeClock()
	breaker := NewCircuitBreaker("dynamodb", BreakerConfig{FailureThreshold: 1, RecoveryTimeout: time.Second}, clock.Now)

	if err := breaker.Call(func() error { panic("kaboom") }); err == nil {
		t.Fatal("expected the panic to surface as an error")
	}
	if got := breaker.State(); got != StateOpen {
		t.Fatalf("state = %v, want open", got)
	}
}

func TestCallTReturnsZeroOnOpenCircuit(t *testing.T) {
	clock := newFakeClock()
	breaker := NewCircuitBreaker("aurora", BreakerConfig{FailureThreshold: 1, RecoveryTimeout: time.Hour}, clock.Now)
	_, _ = CallT(breaker, func() (int, error) { return 0, errors.New("boom") })

	value, err := CallT(breaker, func() (int, error) { return 42, nil })
	if err == nil {
		t.Fatal("expected the open circuit to reject the call")
	}
	if value != 0 {
		t.Fatalf("value = %d, want 0", value)
	}
}

func TestDelayForNeverExceedsMaxDelay(t *testing.T) {
	policy := RetryPolicy{BaseDelay: 50 * time.Millisecond, MaxDelay: 2 * time.Second}
	for attempt := 1; attempt <= 20; attempt++ {
		if got := policy.DelayFor(attempt, nil); got > policy.MaxDelay {
			t.Fatalf("attempt %d: delay = %v exceeds the ceiling", attempt, got)
		}
	}
}

func TestCallWithRetryGivesUpAndKeepsLastError(t *testing.T) {
	policy := RetryPolicy{
		Attempts:  3,
		BaseDelay: time.Millisecond,
		MaxDelay:  time.Millisecond,
		Retryable: func(error) bool { return true },
		Sleep:     func(context.Context, time.Duration) {},
	}
	calls := 0
	_, err := CallWithRetry(context.Background(), func() (int, error) {
		calls++
		return 0, errors.New("still down")
	}, policy)

	var exhausted *RetryExhaustedError
	if !errors.As(err, &exhausted) {
		t.Fatalf("err = %v, want RetryExhaustedError", err)
	}
	if calls != 3 || exhausted.Attempts != 3 {
		t.Fatalf("calls = %d, attempts = %d", calls, exhausted.Attempts)
	}
	if exhausted.Last == nil || exhausted.Last.Error() != "still down" {
		t.Fatalf("last = %v", exhausted.Last)
	}
}

func TestCallWithRetryStopsOnNonRetryable(t *testing.T) {
	policy := RetryPolicy{Attempts: 5, Retryable: func(error) bool { return false }}
	calls := 0
	_, err := CallWithRetry(context.Background(), func() (int, error) {
		calls++
		return 0, errors.New("domain failure")
	}, policy)
	if err == nil {
		t.Fatal("expected an error")
	}
	if calls != 1 {
		t.Fatalf("calls = %d, want 1", calls)
	}
}

func TestCallWithRetryJittersIndependentlyPerCall(t *testing.T) {
	policy := RetryPolicy{Attempts: 4, BaseDelay: 50 * time.Millisecond, MaxDelay: time.Second}

	collect := func() []time.Duration {
		var delays []time.Duration
		_, _ = CallWithRetry(context.Background(), func() (int, error) {
			return 0, errors.New("down")
		}, RetryPolicy{
			Attempts:  policy.Attempts,
			BaseDelay: policy.BaseDelay,
			MaxDelay:  policy.MaxDelay,
			Retryable: func(error) bool { return true },
			Sleep: func(_ context.Context, d time.Duration) {
				delays = append(delays, d)
			},
		})
		return delays
	}

	first := collect()
	second := collect()
	if len(first) != 3 || len(second) != 3 {
		t.Fatalf("expected three waits per call, got %d and %d", len(first), len(second))
	}
	if len(first) == len(second) {
		same := true
		for i := range first {
			if first[i] != second[i] {
				same = false
				break
			}
		}
		if same {
			t.Fatalf("two calls produced identical waits: %v", first)
		}
	}
}

func TestDefaultRetryableIgnoresDomainAndCancellation(t *testing.T) {
	if DefaultRetryable(domain.NewConflict("stale")) {
		t.Fatal("domain errors must not be retried")
	}
	if DefaultRetryable(context.Canceled) {
		t.Fatal("cancellation must not be retried")
	}
}
