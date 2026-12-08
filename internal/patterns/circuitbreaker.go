// Package patterns holds infrastructure-neutral resilience primitives:
// circuit breaking, retries, rate limiting and bounded data structures.
package patterns

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

// BreakerState is the finite state of a circuit breaker.
type BreakerState string

const (
	StateClosed   BreakerState = "closed"
	StateOpen     BreakerState = "open"
	StateHalfOpen BreakerState = "half_open"
)

// BreakerConfig tunes a CircuitBreaker.
type BreakerConfig struct {
	FailureThreshold int
	RecoveryTimeout  time.Duration
	HalfOpenMaxCalls int
}

// DefaultBreakerConfig is the config used when callers do not supply one: open
// after 5 failures, probe again after 30s, allow a single half-open probe.
func DefaultBreakerConfig() BreakerConfig {
	return BreakerConfig{FailureThreshold: 5, RecoveryTimeout: 30 * time.Second, HalfOpenMaxCalls: 1}
}

// CircuitOpenError is returned without calling the guarded function.
type CircuitOpenError struct {
	Name string
}

func (e *CircuitOpenError) Error() string {
	return fmt.Sprintf("circuit %q is open", e.Name)
}

// Clock lets tests advance time without sleeping.
type Clock func() time.Time

// CircuitBreaker fails fast once a dependency is clearly unhealthy and probes it
// again after a cool-down.
type CircuitBreaker struct {
	name   string
	config BreakerConfig
	clock  Clock

	mu               sync.Mutex
	state            BreakerState
	failures         int
	openedAt         time.Time
	halfOpenInFlight int
}

// NewCircuitBreaker builds a closed breaker. Zero fields fall back to
// DefaultBreakerConfig, so callers only pass what they want to override.
func NewCircuitBreaker(name string, config BreakerConfig, clock Clock) *CircuitBreaker {
	if clock == nil {
		clock = time.Now
	}
	defaults := DefaultBreakerConfig()
	if config.FailureThreshold <= 0 {
		config.FailureThreshold = defaults.FailureThreshold
	}
	if config.RecoveryTimeout <= 0 {
		config.RecoveryTimeout = defaults.RecoveryTimeout
	}
	if config.HalfOpenMaxCalls <= 0 {
		config.HalfOpenMaxCalls = defaults.HalfOpenMaxCalls
	}
	return &CircuitBreaker{name: name, config: config, clock: clock, state: StateClosed}
}

// Name returns the breaker label.
func (b *CircuitBreaker) Name() string { return b.name }

// State returns the current state after applying any elapsed cool-down.
func (b *CircuitBreaker) State() BreakerState {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.maybeHalfOpen()
	return b.state
}

func (b *CircuitBreaker) maybeHalfOpen() {
	if b.state == StateOpen && b.clock().Sub(b.openedAt) >= b.config.RecoveryTimeout {
		b.state = StateHalfOpen
		b.halfOpenInFlight = 0
	}
}

// Call runs fn under the breaker. A panic is allowed to propagate but counts as a
// failure so a crashing dependency still trips the breaker.
func (b *CircuitBreaker) Call(fn func() error) error {
	if err := b.acquire(); err != nil {
		return err
	}
	err := func() (err error) {
		defer func() {
			if recovered := recover(); recovered != nil {
				err = fmt.Errorf("panic in guarded call: %v", recovered)
			}
		}()
		return fn()
	}()
	if err != nil {
		b.recordFailure()
		return err
	}
	b.recordSuccess()
	return nil
}

// CallT is the generic form of Call.
func CallT[T any](b *CircuitBreaker, fn func() (T, error)) (T, error) {
	var zero T
	if err := b.acquire(); err != nil {
		return zero, err
	}
	value, err := fn()
	if err != nil {
		b.recordFailure()
		return zero, err
	}
	b.recordSuccess()
	return value, nil
}

func (b *CircuitBreaker) acquire() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.maybeHalfOpen()
	switch b.state {
	case StateOpen:
		return &CircuitOpenError{Name: b.name}
	case StateHalfOpen:
		if b.halfOpenInFlight >= b.config.HalfOpenMaxCalls {
			return &CircuitOpenError{Name: b.name}
		}
		b.halfOpenInFlight++
	}
	return nil
}

func (b *CircuitBreaker) recordSuccess() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.failures = 0
	b.state = StateClosed
	b.halfOpenInFlight = 0
}

func (b *CircuitBreaker) recordFailure() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.failures++
	if b.state == StateHalfOpen {
		b.state = StateOpen
		b.openedAt = b.clock()
		b.halfOpenInFlight = 0
		return
	}
	if b.failures >= b.config.FailureThreshold {
		b.state = StateOpen
		b.openedAt = b.clock()
	}
}

// IsOpen reports whether the breaker would reject right now.
func (b *CircuitBreaker) IsOpen() bool {
	return b.State() == StateOpen
}

// ErrCircuitOpen is a convenience matcher.
func ErrCircuitOpen(err error) bool {
	var target *CircuitOpenError
	return errors.As(err, &target)
}
