// Package api is the REST front door. Every handler declares the permission it
// needs, and every error leaves as the shared {code, message, details,
// request_id} envelope.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"

	"github.com/google/uuid"

	"github.com/samuel/orderflow/internal/domain"
)

type contextKey string

const requestIDKey contextKey = "request_id"

// validationIssue is one field-level complaint inside a 422 body.
type validationIssue struct {
	Field   string `json:"field"`
	Message string `json:"message"`
	Type    string `json:"type"`
}

type validationFailure struct {
	issues []validationIssue
}

func (e *validationFailure) Error() string { return "request validation failed" }

func newValidationFailure(field, message, kind string) *validationFailure {
	return &validationFailure{issues: []validationIssue{{Field: field, Message: message, Type: kind}}}
}

func requestID(ctx context.Context) string {
	value, _ := ctx.Value(requestIDKey).(string)
	return value
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(payload); err != nil {
		slog.Error("failed to encode response", "error", err)
	}
}

// statusFor is the only place that knows how a domain code becomes HTTP.
func statusFor(code domain.Code) int {
	switch code {
	case domain.CodeValidation:
		return http.StatusUnprocessableEntity
	case domain.CodeNotFound:
		return http.StatusNotFound
	case domain.CodeConflict:
		return http.StatusConflict
	case domain.CodeUnauthenticated:
		return http.StatusUnauthorized
	case domain.CodePermissionDenied:
		return http.StatusForbidden
	case domain.CodeRateLimited:
		return http.StatusTooManyRequests
	case domain.CodeDependency:
		return http.StatusServiceUnavailable
	default:
		return http.StatusInternalServerError
	}
}

func writeError(w http.ResponseWriter, r *http.Request, err error) {
	requestID := requestID(r.Context())

	var issues *validationFailure
	if errors.As(err, &issues) {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]any{
			"code":       "validation_error",
			"message":    "request body or parameters failed validation",
			"request_id": requestID,
			"errors":     issues.issues,
		})
		return
	}

	domainErr, ok := domain.AsDomainError(err)
	if !ok {
		slog.Error("unhandled exception", "request_id", requestID, "error", err)
		writeJSON(w, http.StatusInternalServerError, map[string]any{
			"code":       "internal_error",
			"message":    "an unexpected error occurred",
			"request_id": requestID,
		})
		return
	}

	status := statusFor(domainErr.Code)
	if status >= 500 {
		slog.Error("domain error", "request_id", requestID, "code", domainErr.Code)
	}
	if domainErr.RetryAfter > 0 {
		seconds := int(domainErr.RetryAfter.Seconds())
		if seconds < 1 {
			seconds = 1
		}
		w.Header().Set("Retry-After", strconv.Itoa(seconds))
	}

	payload := map[string]any{"code": string(domainErr.Code), "message": domainErr.Message}
	if len(domainErr.Details) > 0 {
		payload["details"] = domainErr.Details
	}
	payload["request_id"] = requestID
	writeJSON(w, status, payload)
}

func newRequestID() string {
	return uuid.NewString()
}
