package grpcapi_test

import (
	"context"
	"net"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	orderflowv1 "github.com/samuel/orderflow/gen/orderflow/v1"
	"github.com/samuel/orderflow/internal/config"
	"github.com/samuel/orderflow/internal/container"
	"github.com/samuel/orderflow/internal/domain"
	"github.com/samuel/orderflow/internal/grpcapi"
	"github.com/samuel/orderflow/internal/service"
)

func setup(t *testing.T) (orderflowv1.OrderServiceClient, *container.Container, string) {
	t.Helper()
	app, err := container.BuildLocal(config.Settings{
		Env:            config.EnvTest,
		JWTSecret:      "test-secret-that-is-long-enough",
		JWTIssuer:      "orderflow",
		JWTAudience:    "orderflow-api",
		JWTTTLSeconds:  3600,
		RateLimitRPS:   1000,
		RateLimitBurst: 1000,
	})
	if err != nil {
		t.Fatalf("build container: %v", err)
	}
	listener := bufconn.Listen(1 << 20)
	server := grpcapi.NewServer(app)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		app.Close()
		listener.Close()
	})

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.Dial()
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	token, err := app.Tokens.Issue("tester", domain.RoleAdmin)
	if err != nil {
		t.Fatalf("issue token: %v", err)
	}
	return orderflowv1.NewOrderServiceClient(conn), app, token
}

func TestGetOrderAndMissingAuth(t *testing.T) {
	client, app, token := setup(t)
	order, err := app.Orders.Create(context.Background(), service.CreateOrderCommand{
		CustomerID: "cus_1",
		Currency:   domain.CurrencyUSD,
		Lines:      []service.LineInput{{SKU: "SKU-1", Quantity: 2, UnitPrice: "10.00"}},
	})
	if err != nil {
		t.Fatalf("create: %v", err)
	}

	authed := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer "+token)
	response, err := client.GetOrder(authed, &orderflowv1.GetOrderRequest{OrderId: order.OrderID.String()})
	if err != nil {
		t.Fatalf("get order: %v", err)
	}
	if response.GetOrderId() != order.OrderID.String() || response.GetTotalAmount() != "20.00" {
		t.Fatalf("unexpected order: %v", response)
	}

	_, err = client.GetOrder(context.Background(), &orderflowv1.GetOrderRequest{OrderId: order.OrderID.String()})
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected unauthenticated, got %v", err)
	}
}

func TestBatchGetOrdersReportsMissing(t *testing.T) {
	client, app, token := setup(t)
	order, err := app.Orders.Create(context.Background(), service.CreateOrderCommand{
		CustomerID: "cus_1",
		Currency:   domain.CurrencyUSD,
		Lines:      []service.LineInput{{SKU: "SKU-1", Quantity: 1, UnitPrice: "5.00"}},
	})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	missing := "123e4567-e89b-12d3-a456-426614174000"

	ctx := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer "+token)
	response, err := client.BatchGetOrders(ctx, &orderflowv1.BatchGetOrdersRequest{
		OrderIds: []string{order.OrderID.String(), missing},
	})
	if err != nil {
		t.Fatalf("batch: %v", err)
	}
	if len(response.GetOrders()) != 1 || len(response.GetMissingIds()) != 1 || response.GetMissingIds()[0] != missing {
		t.Fatalf("unexpected batch response: %v", response)
	}
}

func TestGetDailyStats(t *testing.T) {
	client, _, token := setup(t)
	ctx := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer "+token)
	response, err := client.GetDailyStats(ctx, &orderflowv1.GetDailyStatsRequest{Day: "2026-01-02"})
	if err != nil {
		t.Fatalf("stats: %v", err)
	}
	if response.GetDay() != "2026-01-02" {
		t.Fatalf("unexpected stats: %v", response)
	}
	if _, ok := response.GetRevenueByCurrency()["USD"]; !ok {
		t.Fatalf("expected USD revenue row: %v", response)
	}
}
