package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/shopspring/decimal"

	"github.com/samuel/orderflow/internal/domain"
	"github.com/samuel/orderflow/internal/security"
)

var (
	skuPattern      = regexp.MustCompile(`^[A-Z0-9][A-Z0-9\-]{1,63}$`)
	trackingPattern = regexp.MustCompile(`^[A-Za-z0-9\-]{4,64}$`)
)

// LineResponse is the wire shape of an order line.
type LineResponse struct {
	SKU       string `json:"sku"`
	Quantity  int    `json:"quantity"`
	UnitPrice string `json:"unit_price"`
	Currency  string `json:"currency"`
}

// OrderResponse is the explicit public order view; internal fields never leak.
type OrderResponse struct {
	OrderID     string         `json:"order_id"`
	CustomerID  string         `json:"customer_id"`
	Status      string         `json:"status"`
	Currency    string         `json:"currency"`
	TotalAmount string         `json:"total_amount"`
	Lines       []LineResponse `json:"lines"`
	Version     int            `json:"version"`
	CreatedAt   string         `json:"created_at"`
	UpdatedAt   string         `json:"updated_at"`
}

func toOrderResponse(order *domain.Order) OrderResponse {
	lines := make([]LineResponse, 0, len(order.Lines))
	for _, line := range order.Lines {
		lines = append(lines, LineResponse{
			SKU:       line.SKU,
			Quantity:  line.Quantity,
			UnitPrice: line.UnitPrice.String(),
			Currency:  string(line.UnitPrice.Currency),
		})
	}
	return OrderResponse{
		OrderID:     order.OrderID.String(),
		CustomerID:  order.CustomerID,
		Status:      string(order.Status),
		Currency:    string(order.Currency),
		TotalAmount: order.Total().String(),
		Lines:       lines,
		Version:     order.Version,
		CreatedAt:   order.CreatedAt.UTC().Format(time.RFC3339Nano),
		UpdatedAt:   order.UpdatedAt.UTC().Format(time.RFC3339Nano),
	}
}

// PageMeta carries pagination state; next_cursor is reserved for keyset paging.
type PageMeta struct {
	Count      int     `json:"count"`
	Limit      int     `json:"limit"`
	NextCursor *string `json:"next_cursor"`
}

// OrderListResponse is the list envelope.
type OrderListResponse struct {
	Data []OrderResponse `json:"data"`
	Meta PageMeta        `json:"meta"`
}

// StatsResponse is the order-status report.
type StatsResponse struct {
	SinceDays   int            `json:"since_days"`
	ByStatus    map[string]int `json:"by_status"`
	TotalOrders int            `json:"total_orders"`
}

// HealthResponse is shared by liveness and readiness.
type HealthResponse struct {
	Status  string            `json:"status"`
	Version string            `json:"version"`
	Checks  map[string]string `json:"checks"`
}

// TokenRequest is the local/dev token minting payload.
type TokenRequest struct {
	Subject string `json:"subject"`
	Role    string `json:"role"`
	APIKey  string `json:"api_key"`
}

// TokenResponse is the minted token.
type TokenResponse struct {
	AccessToken string `json:"access_token"`
	TokenType   string `json:"token_type"`
	ExpiresIn   int    `json:"expires_in"`
}

type lineRequest struct {
	SKU       string          `json:"sku"`
	Quantity  json.Number     `json:"quantity"`
	UnitPrice json.RawMessage `json:"unit_price"`
}

type createOrderRequest struct {
	CustomerID string        `json:"customer_id"`
	Currency   string        `json:"currency"`
	Lines      []lineRequest `json:"lines"`
}

type cancelOrderRequest struct {
	Reason *string `json:"reason"`
}

type shipOrderRequest struct {
	Carrier      string `json:"carrier"`
	TrackingCode string `json:"tracking_code"`
}

func decodeJSON(r *http.Request, dst any) error {
	decoder := json.NewDecoder(io.LimitReader(r.Body, 1<<20))
	decoder.DisallowUnknownFields()
	decoder.UseNumber()
	if err := decoder.Decode(dst); err != nil {
		field := "body"
		var typeErr *json.UnmarshalTypeError
		if errors.As(err, &typeErr) && typeErr.Field != "" {
			field = typeErr.Field
		}
		return newValidationFailure(field, err.Error(), "invalid_value")
	}
	return nil
}

// parseCreate validates a create payload and returns a 422-style failure
// rather than panicking on bad input.
func parseCreate(payload createOrderRequest) (serviceCreate, error) {
	customerID, err := security.NormaliseText(payload.CustomerID, 64)
	if err != nil {
		return serviceCreate{}, newValidationFailure("customer_id", err.Error(), "invalid_value")
	}
	if customerID == "" {
		return serviceCreate{}, newValidationFailure("customer_id", "customer_id is required", "invalid_value")
	}

	currency := domain.CurrencyUSD
	if payload.Currency != "" {
		parsed, err := domain.ParseCurrency(payload.Currency)
		if err != nil {
			return serviceCreate{}, newValidationFailure("currency", "unsupported currency", "invalid_value")
		}
		currency = parsed
	}
	if len(payload.Lines) > domain.MaxLines {
		return serviceCreate{}, newValidationFailure("lines", "more than 200 lines", "invalid_value")
	}

	lines := make([]serviceLine, 0, len(payload.Lines))
	for index, raw := range payload.Lines {
		field := fmt.Sprintf("lines.%d", index)
		if !skuPattern.MatchString(raw.SKU) {
			return serviceCreate{}, newValidationFailure(field+".sku", "invalid sku", "invalid_value")
		}
		quantity, err := strconv.Atoi(raw.Quantity.String())
		if err != nil || quantity < 1 || quantity > 10_000 {
			return serviceCreate{}, newValidationFailure(field+".quantity", "must be between 1 and 10000", "invalid_value")
		}
		unitPrice, err := parseUnitPrice(raw.UnitPrice)
		if err != nil {
			return serviceCreate{}, newValidationFailure(field+".unit_price", err.Error(), "invalid_value")
		}
		lines = append(lines, serviceLine{SKU: raw.SKU, Quantity: quantity, UnitPrice: unitPrice})
	}

	return serviceCreate{CustomerID: customerID, Currency: currency, Lines: lines}, nil
}

func parseUnitPrice(raw json.RawMessage) (string, error) {
	text := strings.TrimSpace(string(raw))
	if text == "" || text == "null" {
		return "", fmt.Errorf("unit_price is required")
	}
	if strings.HasPrefix(text, "\"") {
		var value string
		if err := json.Unmarshal(raw, &value); err != nil {
			return "", fmt.Errorf("unit_price must be a string or int, not float")
		}
		text = value
	} else if strings.ContainsAny(text, ".eE") {
		return "", fmt.Errorf("unit_price must be a string or int, not float")
	}
	amount, err := decimal.NewFromString(text)
	if err != nil {
		return "", fmt.Errorf("unit_price must be a decimal")
	}
	if !amount.GreaterThan(decimal.Zero) {
		return "", fmt.Errorf("unit_price must be greater than zero")
	}
	if amount.Exponent() < -2 {
		return "", fmt.Errorf("unit_price has too many decimal places")
	}
	if len(strings.TrimLeft(amount.String(), "-")) > 12 {
		return "", fmt.Errorf("unit_price has too many digits")
	}
	return text, nil
}

func parseUUIDParam(raw, field string) (domain.UUID, error) {
	parsed, err := domain.ParseUUID(raw)
	if err != nil {
		return domain.UUID{}, newValidationFailure(field, field+" must be a UUID", "invalid_value")
	}
	return parsed, nil
}

type serviceCreate struct {
	CustomerID string
	Currency   domain.Currency
	Lines      []serviceLine
}

type serviceLine struct {
	SKU       string
	Quantity  int
	UnitPrice string
}
