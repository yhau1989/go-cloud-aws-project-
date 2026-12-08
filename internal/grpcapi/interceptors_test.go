package grpcapi

import (
	"errors"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/samuel/orderflow/internal/domain"
)

func TestCodeForCoversEveryDomainCode(t *testing.T) {
	cases := map[domain.Code]codes.Code{
		domain.CodeValidation:       codes.InvalidArgument,
		domain.CodeNotFound:         codes.NotFound,
		domain.CodeConflict:         codes.Aborted,
		domain.CodeUnauthenticated:  codes.Unauthenticated,
		domain.CodePermissionDenied: codes.PermissionDenied,
		domain.CodeRateLimited:      codes.ResourceExhausted,
		domain.CodeDependency:       codes.Unavailable,
	}
	for code, want := range cases {
		if got := codeFor(code); got != want {
			t.Errorf("codeFor(%q) = %v, want %v", code, got, want)
		}
	}
}

func TestMapErrorKeepsCodeAndMessage(t *testing.T) {
	got, _ := status.FromError(mapError(domain.NewNotFound("order not found")))
	if got.Code() != codes.NotFound {
		t.Fatalf("code = %v", got.Code())
	}
	if got.Message() != "not_found: order not found" {
		t.Fatalf("message = %q", got.Message())
	}
}

func TestMapErrorHidesForeignErrors(t *testing.T) {
	got, _ := status.FromError(mapError(errors.New("boom")))
	if got.Code() != codes.Internal {
		t.Fatalf("code = %v", got.Code())
	}
	if got.Message() != "internal: unexpected error" {
		t.Fatalf("message = %q", got.Message())
	}
}

func TestMapErrorPassesNilThrough(t *testing.T) {
	if err := mapError(nil); err != nil {
		t.Fatalf("expected nil, got %v", err)
	}
}
