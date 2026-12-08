package domain

import (
	"errors"
	"time"
)

// Code classifies a failure so each adapter can map it to its own transport
// codes. The domain knows nothing about HTTP or gRPC.
type Code string

const (
	CodeValidation       Code = "validation_error"
	CodeNotFound         Code = "not_found"
	CodeConflict         Code = "conflict"
	CodeUnauthenticated  Code = "unauthenticated"
	CodePermissionDenied Code = "permission_denied"
	CodeRateLimited      Code = "rate_limited"
	CodeDependency       Code = "dependency_unavailable"
)

// Attr is one detail attached to a DomainError.
type Attr struct {
	Key   string
	Value any
}

// Field builds an Attr for the usual key/value case.
func Field(key string, value any) Attr {
	return Attr{Key: key, Value: value}
}

// DomainError is the error type every layer understands. RetryAfter is
// advisory: HTTP turns it into a Retry-After header, gRPC callers back off.
type DomainError struct {
	Code       Code
	Message    string
	Details    map[string]any
	RetryAfter time.Duration
}

func (e *DomainError) Error() string {
	return e.Message
}

func newError(code Code, message string, attrs []Attr) *DomainError {
	err := &DomainError{Code: code, Message: message}
	if len(attrs) == 0 {
		return err
	}
	err.Details = make(map[string]any, len(attrs))
	for _, attr := range attrs {
		err.Details[attr.Key] = attr.Value
	}
	return err
}

// NewValidationError reports a payload that failed validation.
func NewValidationError(message string, attrs ...Attr) *DomainError {
	return newError(CodeValidation, message, attrs)
}

// NewNotFound reports a missing resource.
func NewNotFound(message string, attrs ...Attr) *DomainError {
	return newError(CodeNotFound, message, attrs)
}

// NewConflict reports an operation that clashes with current state.
func NewConflict(message string, attrs ...Attr) *DomainError {
	return newError(CodeConflict, message, attrs)
}

// NewAuthError reports a caller that could not be authenticated.
func NewAuthError(message string, attrs ...Attr) *DomainError {
	return newError(CodeUnauthenticated, message, attrs)
}

// NewPermissionDenied reports an authenticated caller without the needed scope.
func NewPermissionDenied(message string, attrs ...Attr) *DomainError {
	return newError(CodePermissionDenied, message, attrs)
}

// NewRateLimited reports an exhausted request budget.
func NewRateLimited(retryAfter time.Duration) *DomainError {
	err := newError(CodeRateLimited, "rate limit exceeded", nil)
	err.RetryAfter = retryAfter
	err.Details = map[string]any{"retry_after_ms": retryAfter.Milliseconds()}
	return err
}

// NewDependencyError reports an unavailable downstream dependency.
func NewDependencyError(message string, attrs ...Attr) *DomainError {
	return newError(CodeDependency, message, attrs)
}

// AsDomainError extracts a *DomainError from an error chain.
func AsDomainError(err error) (*DomainError, bool) {
	var target *DomainError
	if errors.As(err, &target) {
		return target, true
	}
	return nil, false
}
