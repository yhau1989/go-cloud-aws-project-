package grpcapi

import (
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"

	orderflowv1 "github.com/samuel/orderflow/gen/orderflow/v1"
	"github.com/samuel/orderflow/internal/container"
)

// MaxMessageBytes bounds request and response size.
const MaxMessageBytes = 4 * 1024 * 1024

// NewServer builds a gRPC server wired to the container.
func NewServer(app *container.Container) *grpc.Server {
	authenticator := NewAuthenticator(app.Tokens, "orders:read")
	server := grpc.NewServer(
		grpc.ChainUnaryInterceptor(Logging, authenticator.Unary),
		grpc.ChainStreamInterceptor(authenticator.Stream),
		grpc.MaxRecvMsgSize(MaxMessageBytes),
		grpc.MaxSendMsgSize(MaxMessageBytes),
		grpc.KeepaliveParams(keepalive.ServerParameters{
			Time:    30 * time.Second,
			Timeout: 10 * time.Second,
		}),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime: 10 * time.Second,
		}),
	)
	orderflowv1.RegisterOrderServiceServer(server,
		NewOrderServicer(app.Orders, app.Stats, DefaultWatchPollSeconds))
	return server
}
