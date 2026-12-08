package domain

import (
	"errors"
	"testing"
	"time"
)

func TestDomainErrorCarriesCodeAndDetails(t *testing.T) {
	err := NewConflict("illegal status transition",
		Field("current", "draft"),
		Field("target", "shipped"),
	)

	var got *DomainError
	if !errors.As(err, &got) {
		t.Fatalf("expected *DomainError, got %T", err)
	}
	if got.Code != CodeConflict {
		t.Fatalf("code = %q, want %q", got.Code, CodeConflict)
	}
	if got.Message != "illegal status transition" {
		t.Fatalf("message = %q", got.Message)
	}
	if got.Details["current"] != "draft" || got.Details["target"] != "shipped" {
		t.Fatalf("details = %v", got.Details)
	}
}

func TestDomainErrorWithoutAttrsHasNoDetails(t *testing.T) {
	if details := NewNotFound("order not found").Details; details != nil {
		t.Fatalf("expected nil details, got %v", details)
	}
}

func TestAsDomainErrorRejectsForeignErrors(t *testing.T) {
	if _, ok := AsDomainError(errors.New("boom")); ok {
		t.Fatal("plain error must not be a DomainError")
	}
}

func TestAsDomainErrorUnwraps(t *testing.T) {
	base := NewConflict("stale write", Field("order_id", "abc"))
	wrapped := errors.Join(errors.New("context"), base)

	got, ok := AsDomainError(wrapped)
	if !ok {
		t.Fatal("expected to find a DomainError in the chain")
	}
	if got.Code != CodeConflict {
		t.Fatalf("code = %q", got.Code)
	}
}

func TestRateLimitedExposesRetryWindow(t *testing.T) {
	err := NewRateLimited(1500 * time.Millisecond)
	if err.Code != CodeRateLimited {
		t.Fatalf("code = %q", err.Code)
	}
	if err.RetryAfter != 1500*time.Millisecond {
		t.Fatalf("retry after = %v", err.RetryAfter)
	}
	if err.Details["retry_after_ms"] != int64(1500) {
		t.Fatalf("details = %v", err.Details)
	}
}
