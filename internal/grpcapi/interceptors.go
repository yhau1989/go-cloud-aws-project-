package grpcapi

import (
	"context"
	"log/slog"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/samuel/orderflow/internal/domain"
	"github.com/samuel/orderflow/internal/security"
)

// Authenticator verifies bearer metadata, enforces the RPC permission and maps
// domain errors to gRPC status codes.
type Authenticator struct {
	tokens     *security.TokenService
	permission string
}

// NewAuthenticator builds the interceptor.
func NewAuthenticator(tokens *security.TokenService, permission string) *Authenticator {
	return &Authenticator{tokens: tokens, permission: permission}
}

func (a *Authenticator) authenticate(ctx context.Context) (context.Context, error) {
	values := metadata.ValueFromIncomingContext(ctx, "authorization")
	if len(values) == 0 {
		return ctx, domain.NewAuthError("missing authorization metadata")
	}
	scheme, token, found := strings.Cut(values[0], " ")
	if !found || !strings.EqualFold(scheme, "bearer") || strings.TrimSpace(token) == "" {
		return ctx, domain.NewAuthError("authorization metadata must be 'Bearer <token>'")
	}
	principal, err := a.tokens.Verify(strings.TrimSpace(token))
	if err != nil {
		return ctx, err
	}
	if err := principal.Require(a.permission); err != nil {
		return ctx, err
	}
	return ctx, nil
}

// Unary checks auth before delegating and maps any domain failure.
func (a *Authenticator) Unary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	authed, err := a.authenticate(ctx)
	if err != nil {
		return nil, mapError(err)
	}
	response, err := handler(authed, req)
	return response, mapError(err)
}

type contextServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *contextServerStream) Context() context.Context { return s.ctx }

// Stream checks auth before delegating and maps any domain failure.
func (a *Authenticator) Stream(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	authed, err := a.authenticate(stream.Context())
	if err != nil {
		return mapError(err)
	}
	return mapError(handler(srv, &contextServerStream{ServerStream: stream, ctx: authed}))
}

// Logging times every unary call.
func Logging(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	started := time.Now()
	response, err := handler(ctx, req)
	slog.Info("grpc call",
		"method", info.FullMethod,
		"duration_ms", float64(time.Since(started).Microseconds())/1000,
		"code", status.Code(err).String())
	return response, err
}

func mapError(err error) error {
	if err == nil {
		return nil
	}
	domainErr, ok := domain.AsDomainError(err)
	if !ok {
		return status.Error(codes.Internal, "internal: unexpected error")
	}
	return status.Error(codeFor(domainErr.Code), string(domainErr.Code)+": "+domainErr.Message)
}

// codeFor is the only place that knows how a domain code becomes gRPC.
func codeFor(code domain.Code) codes.Code {
	switch code {
	case domain.CodeValidation:
		return codes.InvalidArgument
	case domain.CodeNotFound:
		return codes.NotFound
	case domain.CodeConflict:
		return codes.Aborted
	case domain.CodeUnauthenticated:
		return codes.Unauthenticated
	case domain.CodePermissionDenied:
		return codes.PermissionDenied
	case domain.CodeRateLimited:
		return codes.ResourceExhausted
	case domain.CodeDependency:
		return codes.Unavailable
	default:
		return codes.Internal
	}
}
