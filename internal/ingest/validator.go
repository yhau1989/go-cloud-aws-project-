package ingest

import (
	"fmt"

	"github.com/shopspring/decimal"

	"github.com/samuel/orderflow/internal/conv"
	"github.com/samuel/orderflow/internal/domain"
	"github.com/samuel/orderflow/internal/security"
)

// RequiredFields must be present on every ingest record.
var RequiredFields = []string{"order_id", "customer_id", "lines"}

// Ingest limits match the REST payload limits so a record accepted by one front
// door is accepted by the other.
const (
	MaxLines    = 200
	MaxQuantity = 10_000
)

// RecordInvalid is a structured per-record validation failure.
type RecordInvalid struct {
	Field  string
	Reason string
}

func (e *RecordInvalid) Error() string { return e.Field + ": " + e.Reason }

func invalid(field, reason string) error { return &RecordInvalid{Field: field, Reason: reason} }

// RawLine is a validated ingest line.
type RawLine struct {
	SKU       string
	Quantity  int
	UnitPrice decimal.Decimal
	Currency  domain.Currency
}

// RawOrder is a validated ingest order.
type RawOrder struct {
	OrderID    string
	CustomerID string
	Currency   domain.Currency
	Lines      []RawLine
}

// Total sums the line subtotals.
func (o RawOrder) Total() decimal.Decimal {
	total := decimal.Zero
	for _, line := range o.Lines {
		total = total.Add(line.UnitPrice.Mul(decimal.NewFromInt(int64(line.Quantity))))
	}
	return total
}

// ParseOrder validates and normalises one record.
func ParseOrder(record map[string]any) (RawOrder, error) {
	for _, name := range RequiredFields {
		if _, ok := record[name]; !ok {
			return RawOrder{}, invalid(name, "missing")
		}
	}

	orderID, err := security.NormaliseText(conv.String(record["order_id"]), 36)
	if err != nil {
		return RawOrder{}, invalid("order_id", err.Error())
	}
	if len(orderID) != 36 {
		return RawOrder{}, invalid("order_id", "expected a UUID")
	}

	customerID, err := security.NormaliseText(conv.String(record["customer_id"]), 64)
	if err != nil {
		return RawOrder{}, invalid("customer_id", err.Error())
	}
	if customerID == "" {
		return RawOrder{}, invalid("customer_id", "empty")
	}

	currencyRaw := "USD"
	if value, ok := record["currency"]; ok {
		currencyRaw = conv.String(value)
	}
	currency, err := domain.ParseCurrency(currencyRaw)
	if err != nil {
		return RawOrder{}, invalid("currency", "unsupported currency")
	}

	rawLines, ok := toAnySlice(record["lines"])
	if !ok {
		return RawOrder{}, invalid("lines", "must be a list")
	}
	if len(rawLines) > MaxLines {
		return RawOrder{}, invalid("lines", fmt.Sprintf("more than %d lines", MaxLines))
	}

	lines := make([]RawLine, 0, len(rawLines))
	for index, raw := range rawLines {
		line, ok := raw.(map[string]any)
		if !ok {
			return RawOrder{}, invalid(fmt.Sprintf("lines[%d]", index), "must be an object")
		}
		sku, err := security.NormaliseText(conv.String(line["sku"]), 64)
		if err != nil {
			return RawOrder{}, invalid(fmt.Sprintf("lines[%d].sku", index), err.Error())
		}
		if sku == "" {
			return RawOrder{}, invalid(fmt.Sprintf("lines[%d].sku", index), "empty")
		}
		quantity := conv.Int(line["quantity"])
		if quantity < 1 || quantity > MaxQuantity {
			return RawOrder{}, invalid(fmt.Sprintf("lines[%d].quantity", index), "out of range")
		}
		unitPrice, err := conv.Decimal(line["unit_price"])
		if err != nil {
			return RawOrder{}, invalid(fmt.Sprintf("lines[%d].unit_price", index), "not a decimal")
		}
		if !unitPrice.GreaterThan(decimal.Zero) {
			return RawOrder{}, invalid(fmt.Sprintf("lines[%d].unit_price", index), "must be positive")
		}
		lines = append(lines, RawLine{
			SKU:       sku,
			Quantity:  quantity,
			UnitPrice: unitPrice,
			Currency:  currency,
		})
	}

	return RawOrder{OrderID: orderID, CustomerID: customerID, Currency: currency, Lines: lines}, nil
}

func toAnySlice(value any) ([]any, bool) {
	switch typed := value.(type) {
	case []any:
		return typed, true
	case []map[string]any:
		out := make([]any, len(typed))
		for i, entry := range typed {
			out[i] = entry
		}
		return out, true
	default:
		return nil, false
	}
}
