package api_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/samuel/orderflow/internal/api"
	"github.com/samuel/orderflow/internal/config"
	"github.com/samuel/orderflow/internal/container"
)

const secret = "test-secret-that-is-long-enough"

func testSettings() config.Settings {
	return config.Settings{
		Env:            config.EnvTest,
		JWTSecret:      secret,
		JWTIssuer:      "orderflow",
		JWTAudience:    "orderflow-api",
		JWTTTLSeconds:  3600,
		RateLimitRPS:   1000,
		RateLimitBurst: 1000,
	}
}

func newTestServer(t *testing.T) *httptest.Server {
	t.Helper()
	app, err := container.BuildLocal(testSettings())
	if err != nil {
		t.Fatalf("build container: %v", err)
	}
	server := httptest.NewServer(api.New(app).Handler())
	t.Cleanup(func() {
		server.Close()
		app.Close()
	})
	return server
}

func doRequest(t *testing.T, server *httptest.Server, method, path, token string, body any) (int, map[string]any, http.Header) {
	t.Helper()
	var reader *bytes.Reader
	if body != nil {
		payload, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal body: %v", err)
		}
		reader = bytes.NewReader(payload)
	} else {
		reader = bytes.NewReader(nil)
	}
	request, err := http.NewRequest(method, server.URL+path, reader)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		request.Header.Set("Authorization", "Bearer "+token)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatalf("do request: %v", err)
	}
	defer response.Body.Close()

	var decoded map[string]any
	if err := json.NewDecoder(response.Body).Decode(&decoded); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	return response.StatusCode, decoded, response.Header
}

func mintToken(t *testing.T, server *httptest.Server, role string) string {
	t.Helper()
	status, payload, _ := doRequest(t, server, http.MethodPost, "/v1/auth/token", "", map[string]any{
		"subject": "tester",
		"role":    role,
		"api_key": secret,
	})
	if status != http.StatusCreated {
		t.Fatalf("token status %d: %v", status, payload)
	}
	token, _ := payload["access_token"].(string)
	if token == "" {
		t.Fatalf("missing access token: %v", payload)
	}
	return token
}

func TestCreateGetListAndStats(t *testing.T) {
	server := newTestServer(t)
	token := mintToken(t, server, "admin")

	status, created, headers := doRequest(t, server, http.MethodPost, "/v1/orders", token, map[string]any{
		"customer_id": "cus_1",
		"currency":    "USD",
		"lines": []any{
			map[string]any{"sku": "SKU-1", "quantity": 2, "unit_price": "10.00"},
		},
	})
	if status != http.StatusCreated {
		t.Fatalf("create status %d: %v", status, created)
	}
	orderID, _ := created["order_id"].(string)
	if orderID == "" || created["status"] != "draft" || created["total_amount"] != "20.00" {
		t.Fatalf("unexpected order: %v", created)
	}
	if headers.Get("Location") != "/v1/orders/"+orderID {
		t.Fatalf("unexpected Location: %s", headers.Get("Location"))
	}

	status, fetched, _ := doRequest(t, server, http.MethodGet, "/v1/orders/"+orderID, token, nil)
	if status != http.StatusOK || fetched["order_id"] != orderID {
		t.Fatalf("get status %d: %v", status, fetched)
	}

	status, listed, _ := doRequest(t, server, http.MethodGet, "/v1/orders?customer_id=cus_1", token, nil)
	if status != http.StatusOK {
		t.Fatalf("list status %d: %v", status, listed)
	}
	data, _ := listed["data"].([]any)
	if len(data) != 1 {
		t.Fatalf("expected 1 order, got %v", listed)
	}

	status, stats, _ := doRequest(t, server, http.MethodGet, "/v1/stats/orders", token, nil)
	if status != http.StatusOK || stats["total_orders"].(float64) != 1 {
		t.Fatalf("stats status %d: %v", status, stats)
	}
}

func TestAuthAndValidationFailures(t *testing.T) {
	server := newTestServer(t)

	status, payload, _ := doRequest(t, server, http.MethodGet, "/v1/orders/nope", "", nil)
	if status != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d: %v", status, payload)
	}

	token := mintToken(t, server, "viewer")
	status, payload, _ = doRequest(t, server, http.MethodPost, "/v1/orders", token, map[string]any{
		"customer_id": "cus_1",
		"currency":    "USD",
		"lines":       []any{map[string]any{"sku": "SKU-1", "quantity": 1, "unit_price": "10.00"}},
	})
	if status != http.StatusForbidden {
		t.Fatalf("expected 403 for viewer write, got %d: %v", status, payload)
	}

	admin := mintToken(t, server, "admin")
	status, payload, _ = doRequest(t, server, http.MethodPost, "/v1/orders", admin, map[string]any{
		"customer_id": "cus_1",
		"currency":    "USD",
		"lines":       []any{map[string]any{"sku": "SKU-1", "quantity": 1, "unit_price": 10.5}},
	})
	if status != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422 for float price, got %d: %v", status, payload)
	}
}

func TestTokenMintingRejectsBadAPIKey(t *testing.T) {
	server := newTestServer(t)
	status, payload, _ := doRequest(t, server, http.MethodPost, "/v1/auth/token", "", map[string]any{
		"subject": "tester",
		"role":    "admin",
		"api_key": "wrong-key",
	})
	if status != http.StatusForbidden {
		t.Fatalf("expected 403, got %d: %v", status, payload)
	}
}

func TestHealthEndpoints(t *testing.T) {
	server := newTestServer(t)
	for _, path := range []string{"/health", "/health/live", "/health/ready"} {
		status, payload, _ := doRequest(t, server, http.MethodGet, path, "", nil)
		if status != http.StatusOK {
			t.Fatalf("%s status %d: %v", path, status, payload)
		}
	}
}
