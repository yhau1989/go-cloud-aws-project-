package api

import (
	"net/http"
	"testing"

	"github.com/samuel/orderflow/internal/domain"
)

func TestStatusForCoversEveryDomainCode(t *testing.T) {
	cases := map[domain.Code]int{
		domain.CodeValidation:       http.StatusUnprocessableEntity,
		domain.CodeNotFound:         http.StatusNotFound,
		domain.CodeConflict:         http.StatusConflict,
		domain.CodeUnauthenticated:  http.StatusUnauthorized,
		domain.CodePermissionDenied: http.StatusForbidden,
		domain.CodeRateLimited:      http.StatusTooManyRequests,
		domain.CodeDependency:       http.StatusServiceUnavailable,
	}
	for code, want := range cases {
		if got := statusFor(code); got != want {
			t.Errorf("statusFor(%q) = %d, want %d", code, got, want)
		}
	}
}

func TestStatusForUnknownCodeIs500(t *testing.T) {
	if got := statusFor(domain.Code("nope")); got != http.StatusInternalServerError {
		t.Fatalf("statusFor(unknown) = %d", got)
	}
}
