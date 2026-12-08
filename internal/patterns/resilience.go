package patterns

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"net"
	"time"

	"github.com/samuel/orderflow/internal/domain"
)

// RetryPolicy describes bounded exponential backoff with full jitter.
type RetryPolicy struct {
	Attempts  int
	BaseDelay time.Duration
	MaxDelay  time.Duration
	// Retryable decides whether an error is worth another attempt. Nil means
	// DefaultRetryable.
	Retryable func(error) bool
	// Sleep is injectable so tests do not pay real backoff.
	Sleep func(ctx context.Context, d time.Duration)
}

// RetryExhaustedError wraps the last failure once attempts run out.
type RetryExhaustedError struct {
	Attempts int
	Last     error
}

func (e *RetryExhaustedError) Error() string {
	return fmt.Sprintf("retry exhausted after %d attempts: %v", e.Attempts, e.Last)
}

// Unwrap preserves errors.Is/As for the underlying cause.
func (e *RetryExhaustedError) Unwrap() error { return e.Last }

// DefaultRetryable retries transport failures but never domain errors. Adapters
// that know about conditional-check sentinels pass a narrower predicate.
func DefaultRetryable(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	if _, ok := domain.AsDomainError(err); ok {
		return false
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	return false
}

// DelayFor computes the jittered delay before attempt n (1-based).
func (p RetryPolicy) DelayFor(attempt int, rng *rand.Rand) time.Duration {
	if p.BaseDelay <= 0 {
		p.BaseDelay = 50 * time.Millisecond
	}
	if p.MaxDelay <= 0 {
		p.MaxDelay = time.Second
	}
	capDelay := p.BaseDelay * time.Duration(math.Pow(2, float64(attempt-1)))
	if capDelay > p.MaxDelay || capDelay <= 0 {
		capDelay = p.MaxDelay
	}
	if rng == nil {
		rng = rand.New(rand.NewSource(time.Now().UnixNano()))
	}
	return time.Duration(rng.Float64() * float64(capDelay))
}

// CallWithRetry runs fn until it succeeds, the error is non-retryable, or the
// attempt budget is spent.
func CallWithRetry[T any](ctx context.Context, fn func() (T, error), policy RetryPolicy) (T, error) {
	var zero T
	attempts := policy.Attempts
	if attempts < 1 {
		attempts = 1
	}
	retryable := policy.Retryable
	if retryable == nil {
		retryable = DefaultRetryable
	}
	sleep := policy.Sleep
	if sleep == nil {
		sleep = func(ctx context.Context, d time.Duration) {
			timer := time.NewTimer(d)
			defer timer.Stop()
			select {
			case <-ctx.Done():
			case <-timer.C:
			}
		}
	}
	// Una fuente por llamada: con una semilla compartida todos los procesos
	// reintentarían en el mismo instante y el jitter no serviría de nada.
	rng := rand.New(rand.NewSource(time.Now().UnixNano() + int64(rand.Uint32())))
	var last error
	for attempt := 1; attempt <= attempts; attempt++ {
		value, err := fn()
		if err == nil {
			return value, nil
		}
		last = err
		if !retryable(err) || attempt == attempts {
			break
		}
		sleep(ctx, policy.DelayFor(attempt, rng))
	}
	return zero, &RetryExhaustedError{Attempts: attempts, Last: last}
}

// Paginate walks a cursor-based API until it stops returning a cursor.
func Paginate[T any](
	ctx context.Context,
	fetch func(ctx context.Context, cursor string) ([]T, string, error),
	pageSize, maxPages int,
) ([]T, error) {
	if pageSize <= 0 {
		pageSize = 100
	}
	if maxPages <= 0 {
		maxPages = 1000
	}
	var out []T
	cursor := ""
	for page := 0; page < maxPages; page++ {
		items, next, err := fetch(ctx, cursor)
		if err != nil {
			return nil, err
		}
		out = append(out, items...)
		if next == "" {
			return out, nil
		}
		cursor = next
	}
	return out, nil
}
