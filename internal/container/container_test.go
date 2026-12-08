package container

import (
	"context"
	"strings"
	"testing"

	"github.com/samuel/orderflow/internal/config"
	"github.com/samuel/orderflow/internal/domain"
	"github.com/samuel/orderflow/internal/service"
)

func localSettings() config.Settings {
	return config.Settings{
		Env:            config.EnvTest,
		JWTSecret:      strings.Repeat("s", 32),
		JWTIssuer:      "orderflow",
		JWTAudience:    "orderflow-api",
		JWTTTLSeconds:  600,
		RateLimitRPS:   1000,
		RateLimitBurst: 1000,
	}
}

func TestBuildLocalWiresAWorkingGraph(t *testing.T) {
	app, err := BuildLocal(localSettings())
	if err != nil {
		t.Fatalf("BuildLocal: %v", err)
	}
	defer app.Close()

	if app.Tokens == nil || app.Orders == nil || app.Repo == nil || app.Limiter == nil {
		t.Fatalf("incomplete graph: %+v", app)
	}

	order, err := app.Orders.Create(context.Background(), service.CreateOrderCommand{
		CustomerID: "cust-1",
		Currency:   domain.CurrencyUSD,
		Lines:      []service.LineInput{{SKU: "SKU-1", Quantity: 2, UnitPrice: "10.00"}},
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	loaded, err := app.Orders.Get(context.Background(), order.OrderID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if loaded.CustomerID != "cust-1" {
		t.Fatalf("customer = %q", loaded.CustomerID)
	}
}

func TestLocalLimiterBudgetsEachKeySeparately(t *testing.T) {
	settings := localSettings()
	settings.RateLimitRPS = 1
	settings.RateLimitBurst = 1

	app, err := BuildLocal(settings)
	if err != nil {
		t.Fatalf("BuildLocal: %v", err)
	}
	defer app.Close()

	if !app.Limiter.Allow(context.Background(), "client-a", 1).Allowed {
		t.Fatal("the first request for a key should pass")
	}
	if app.Limiter.Allow(context.Background(), "client-a", 1).Allowed {
		t.Fatal("the second request for the same key should be denied")
	}
	if !app.Limiter.Allow(context.Background(), "client-b", 1).Allowed {
		t.Fatal("a different key has its own budget")
	}
}

func TestBuildRoutesTestEnvironmentToLocal(t *testing.T) {
	settings := localSettings()
	app, err := Build(settings)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	defer app.Close()

	if app.Projection != nil {
		t.Fatal("the local graph must not expose an Aurora projection")
	}
}

func TestNewTokenServiceRejectsBadSettings(t *testing.T) {
	settings := localSettings()
	settings.JWTSecret = "short"

	if _, err := BuildLocal(settings); err == nil {
		t.Fatal("expected BuildLocal to reject a short secret")
	}
}

func TestCloseIsIdempotent(t *testing.T) {
	app, err := BuildLocal(localSettings())
	if err != nil {
		t.Fatalf("BuildLocal: %v", err)
	}
	app.Close()
	app.Close()
}
