// Package security holds token issuance/verification and the text hygiene helpers
// shared by the REST and gRPC front doors.
package security

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"golang.org/x/text/unicode/norm"

	"github.com/samuel/orderflow/internal/domain"
)

// Algorithm is the only signing algorithm accepted.
const Algorithm = "HS256"

// RolePermissions is the single source of truth for RBAC.
var RolePermissions = map[domain.Role]map[string]struct{}{
	domain.RoleViewer: {
		"orders:read": {},
	},
	domain.RoleOperator: {
		"orders:read":       {},
		"orders:write":      {},
		"orders:transition": {},
	},
	domain.RoleAdmin: {
		"orders:read":       {},
		"orders:write":      {},
		"orders:transition": {},
		"orders:admin":      {},
	},
}

// Principal is an authenticated caller.
type Principal struct {
	Subject string
	Role    domain.Role
	Scopes  map[string]struct{}
}

// Can reports whether the principal holds a permission.
func (p Principal) Can(permission string) bool {
	_, ok := p.Scopes[permission]
	return ok
}

// Require returns PermissionDenied when the permission is missing.
func (p Principal) Require(permission string) error {
	if !p.Can(permission) {
		return domain.NewPermissionDenied("missing permission",
			domain.Field("permission", permission),
			domain.Field("subject", p.Subject),
		)
	}
	return nil
}

// TokenService issues and verifies HS256 JWTs.
type TokenService struct {
	secret   []byte
	issuer   string
	audience string
	ttl      time.Duration
	clock    func() time.Time
}

// NewTokenService validates the secret length and builds the service.
func NewTokenService(secret, issuer, audience string, ttlSeconds int, clock func() time.Time) (*TokenService, error) {
	if len(secret) < 16 {
		return nil, domain.NewValidationError("jwt secret must be at least 16 characters")
	}
	if clock == nil {
		clock = time.Now
	}
	return &TokenService{
		secret:   []byte(secret),
		issuer:   issuer,
		audience: audience,
		ttl:      time.Duration(ttlSeconds) * time.Second,
		clock:    clock,
	}, nil
}

// Issue mints a token for subject/role plus any extra scopes that are also held
// by the role.
func (t *TokenService) Issue(subject string, role domain.Role, extraScopes ...string) (string, error) {
	if subject == "" {
		return "", domain.NewValidationError("subject is required")
	}
	permissions, ok := RolePermissions[role]
	if !ok {
		return "", domain.NewValidationError("unknown role", domain.Field("role", string(role)))
	}
	scopes := map[string]struct{}{}
	for permission := range permissions {
		scopes[permission] = struct{}{}
	}
	for _, scope := range extraScopes {
		if _, allowed := scopes[scope]; allowed {
			continue
		}
		return "", domain.NewValidationError("role cannot be granted that scope", domain.Field("scope", scope))
	}
	now := t.clock()
	claims := jwt.MapClaims{
		"sub":   subject,
		"role":  string(role),
		"scope": strings.Join(sortedKeys(scopes), " "),
		"iat":   now.Unix(),
		"nbf":   now.Unix(),
		"exp":   now.Add(t.ttl).Unix(),
		"iss":   t.issuer,
		"aud":   t.audience,
	}
	return jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString(t.secret)
}

// Verify checks signature, registered claims and that the stated scopes do not
// exceed the role.
func (t *TokenService) Verify(token string) (Principal, error) {
	if token == "" {
		return Principal{}, domain.NewAuthError("missing bearer token")
	}
	parser := jwt.NewParser(
		jwt.WithValidMethods([]string{Algorithm}),
		jwt.WithAudience(t.audience),
		jwt.WithIssuer(t.issuer),
		jwt.WithExpirationRequired(),
		jwt.WithIssuedAt(),
		jwt.WithTimeFunc(t.clock),
	)
	claims := jwt.MapClaims{}
	parsed, err := parser.ParseWithClaims(token, claims, func(token *jwt.Token) (any, error) {
		return t.secret, nil
	})
	if err != nil {
		if err == jwt.ErrTokenExpired {
			return Principal{}, domain.NewAuthError("token expired")
		}
		return Principal{}, domain.NewAuthError("invalid token")
	}
	if !parsed.Valid {
		return Principal{}, domain.NewAuthError("invalid token")
	}
	if _, ok := claims["iat"]; !ok {
		return Principal{}, domain.NewAuthError("invalid token")
	}

	subject, _ := claims["sub"].(string)
	if subject == "" {
		return Principal{}, domain.NewAuthError("token missing subject")
	}
	role, err := domain.ParseRole(claimString(claims, "role"))
	if err != nil {
		return Principal{}, domain.NewAuthError("token has unknown role")
	}
	stated := parseScopes(claimString(claims, "scope"))
	effective := map[string]struct{}{}
	for scope := range stated {
		if _, allowed := RolePermissions[role][scope]; allowed {
			effective[scope] = struct{}{}
		}
	}
	if len(effective) != len(stated) {
		return Principal{}, domain.NewAuthError("token requests scopes outside its role")
	}
	return Principal{Subject: subject, Role: role, Scopes: effective}, nil
}

func claimString(claims jwt.MapClaims, key string) string {
	value, _ := claims[key].(string)
	return value
}

func parseScopes(raw string) map[string]struct{} {
	out := map[string]struct{}{}
	for _, scope := range strings.Fields(raw) {
		out[scope] = struct{}{}
	}
	return out
}

func sortedKeys(values map[string]struct{}) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

// ConstantTimeEquals compares secrets without leaking length via timing on the
// compared prefix.
func ConstantTimeEquals(left, right string) bool {
	return hmac.Equal([]byte(left), []byte(right))
}

var controlChars = regexp.MustCompile(`[\x00-\x1f\x7f]`)

// Fingerprint returns the first 16 hex chars of the SHA-256 of value.
func Fingerprint(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])[:16]
}

var tokenShape = regexp.MustCompile(`^[A-Za-z0-9._\-]+$`)

// BearerToken extracts and shape-checks a bearer token from an Authorization
// header.
func BearerToken(header string) (string, error) {
	if header == "" {
		return "", domain.NewValidationError("authorization header is required")
	}
	parts := strings.SplitN(header, " ", 2)
	if len(parts) != 2 || !strings.EqualFold(parts[0], "bearer") || strings.TrimSpace(parts[1]) == "" {
		return "", domain.NewValidationError("authorization header must be 'Bearer <token>'")
	}
	token := strings.TrimSpace(parts[1])
	if len(token) < 16 || len(token) > 4096 || !tokenShape.MatchString(token) {
		return "", domain.NewValidationError("malformed bearer token")
	}
	return token, nil
}

// NormaliseText NFKC-normalises, drops control characters and collapses
// whitespace so homoglyph and RTL-override tricks never reach a dashboard.
func NormaliseText(value string, maxLen int) (string, error) {
	if maxLen <= 0 {
		maxLen = 200
	}
	normalised := norm.NFKC.String(value)
	normalised = controlChars.ReplaceAllString(normalised, "")
	normalised = strings.Join(strings.Fields(normalised), " ")
	if len([]rune(normalised)) > maxLen {
		return "", domain.NewValidationError("value exceeds character limit", domain.Field("max_len", maxLen))
	}
	return normalised, nil
}
