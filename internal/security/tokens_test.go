package security

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/samuel/orderflow/internal/domain"
)

const testSecret = "test-secret-that-is-long-enough"

func fixedClock(at time.Time) func() time.Time {
	return func() time.Time { return at }
}

func newService(t *testing.T, clock func() time.Time) *TokenService {
	t.Helper()
	service, err := NewTokenService(testSecret, "orderflow", "orderflow-api", 3600, clock)
	if err != nil {
		t.Fatalf("NewTokenService: %v", err)
	}
	return service
}

func TestNewTokenServiceRejectsShortSecret(t *testing.T) {
	if _, err := NewTokenService("short", "orderflow", "orderflow-api", 60, nil); err == nil {
		t.Fatal("expected a short secret to be rejected")
	}
}

func TestIssueAndVerifyRoundTrip(t *testing.T) {
	service := newService(t, nil)
	token, err := service.Issue("alice", domain.RoleOperator)
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}

	principal, err := service.Verify(token)
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	if principal.Subject != "alice" || principal.Role != domain.RoleOperator {
		t.Fatalf("principal = %+v", principal)
	}
	if !principal.Can("orders:write") {
		t.Fatal("operator should hold orders:write")
	}
	if principal.Can("orders:admin") {
		t.Fatal("operator must not hold orders:admin")
	}
}

func TestViewerOnlyReads(t *testing.T) {
	service := newService(t, nil)
	token, _ := service.Issue("bob", domain.RoleViewer)
	principal, err := service.Verify(token)
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	if !principal.Can("orders:read") || principal.Can("orders:write") {
		t.Fatalf("scopes = %v", principal.Scopes)
	}
}

func TestIssueRejectsScopeOutsideRole(t *testing.T) {
	service := newService(t, nil)
	if _, err := service.Issue("mallory", domain.RoleViewer, "orders:admin"); err == nil {
		t.Fatal("viewer must not be granted orders:admin")
	}
}

func TestIssueRejectsEmptySubject(t *testing.T) {
	service := newService(t, nil)
	if _, err := service.Issue("", domain.RoleViewer); err == nil {
		t.Fatal("expected an empty subject to be rejected")
	}
}

func TestVerifyRejectsExpiredToken(t *testing.T) {
	issuedAt := time.Unix(1_700_000_000, 0).UTC()
	token, err := newService(t, fixedClock(issuedAt)).Issue("alice", domain.RoleViewer)
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}

	later := newService(t, fixedClock(issuedAt.Add(2*time.Hour)))
	if _, err := later.Verify(token); err == nil {
		t.Fatal("expected the expired token to be rejected")
	}
}

func TestVerifyRejectsTamperedToken(t *testing.T) {
	service := newService(t, nil)
	token, _ := service.Issue("alice", domain.RoleAdmin)
	tampered := token[:len(token)-2] + "AA"

	if _, err := service.Verify(tampered); err == nil {
		t.Fatal("expected the tampered token to be rejected")
	}
}

func TestVerifyRejectsForeignKey(t *testing.T) {
	foreign, err := NewTokenService("a-completely-different-secret", "orderflow", "orderflow-api", 3600, nil)
	if err != nil {
		t.Fatalf("NewTokenService: %v", err)
	}
	token, _ := foreign.Issue("alice", domain.RoleAdmin)

	if _, err := newService(t, nil).Verify(token); err == nil {
		t.Fatal("a token signed by another key must not verify")
	}
}

func TestVerifyRejectsWrongAudience(t *testing.T) {
	other, err := NewTokenService(testSecret, "orderflow", "some-other-api", 3600, nil)
	if err != nil {
		t.Fatalf("NewTokenService: %v", err)
	}
	token, _ := other.Issue("alice", domain.RoleAdmin)

	if _, err := newService(t, nil).Verify(token); err == nil {
		t.Fatal("a token for another audience must not verify")
	}
}

func TestVerifyRejectsEmptyToken(t *testing.T) {
	_, err := newService(t, nil).Verify("")
	var domainErr *domain.DomainError
	if !errors.As(err, &domainErr) || domainErr.Code != domain.CodeUnauthenticated {
		t.Fatalf("err = %v", err)
	}
}

func TestBearerTokenShapeChecks(t *testing.T) {
	if _, err := BearerToken(""); err == nil {
		t.Fatal("empty header must fail")
	}
	if _, err := BearerToken("Basic abc"); err == nil {
		t.Fatal("non-bearer scheme must fail")
	}
	if _, err := BearerToken("Bearer short"); err == nil {
		t.Fatal("a token shorter than 16 chars must fail")
	}
	token, err := BearerToken("Bearer abcdefghijklmnop.qrst-uvwx_yz")
	if err != nil {
		t.Fatalf("BearerToken: %v", err)
	}
	if token != "abcdefghijklmnop.qrst-uvwx_yz" {
		t.Fatalf("token = %q", token)
	}
}

func TestNormaliseTextStripsControlCharsAndCollapsesSpace(t *testing.T) {
	got, err := NormaliseText("  Al\u0000ice   Smith  ", 64)
	if err != nil {
		t.Fatalf("NormaliseText: %v", err)
	}
	if got != "Alice Smith" {
		t.Fatalf("got %q", got)
	}
}

func TestNormaliseTextEnforcesLimit(t *testing.T) {
	if _, err := NormaliseText(strings.Repeat("a", 65), 64); err == nil {
		t.Fatal("expected the length limit to be enforced")
	}
}

func TestFingerprintIsStableAndShort(t *testing.T) {
	first := Fingerprint("Bearer secret-token")
	if first != Fingerprint("Bearer secret-token") {
		t.Fatal("Fingerprint must be deterministic")
	}
	if first == Fingerprint("Bearer other-token") {
		t.Fatal("Fingerprint must differ for different inputs")
	}
	if len(first) != 16 {
		t.Fatalf("length = %d", len(first))
	}
}
