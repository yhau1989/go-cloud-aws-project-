package domain

import (
	"time"

	"github.com/google/uuid"

	"github.com/samuel/orderflow/internal/conv"
)

const (
	// MaxLines bounds the item size well under DynamoDB's 400 KB item limit.
	MaxLines = 200
	// MaxQuantity bounds a single line.
	MaxQuantity = 10_000
)

// OrderLine is a quantity of a SKU at a unit price.
type OrderLine struct {
	SKU       string
	Quantity  int
	UnitPrice Money
}

// NewOrderLine validates and constructs a line.
func NewOrderLine(sku string, quantity int, unitPrice Money) (OrderLine, error) {
	if len(sku) == 0 || len(sku) > 64 {
		return OrderLine{}, NewValidationError("sku must be 1-64 characters", Field("sku", sku))
	}
	if quantity < 1 || quantity > MaxQuantity {
		return OrderLine{}, NewValidationError("quantity out of range", Field("min", 1), Field("max", MaxQuantity), Field("quantity", quantity))
	}
	return OrderLine{SKU: sku, Quantity: quantity, UnitPrice: unitPrice}, nil
}

// Subtotal is unit price times quantity.
func (l OrderLine) Subtotal() Money {
	total, _ := l.UnitPrice.MulInt(l.Quantity)
	return total
}

// ToRecord renders the storage shape for this line.
func (l OrderLine) ToRecord() map[string]any {
	return map[string]any{
		"sku":        l.SKU,
		"quantity":   l.Quantity,
		"unit_price": l.UnitPrice.String(),
		"currency":   string(l.UnitPrice.Currency),
	}
}

// OrderLineFromRecord rebuilds a line from a DynamoDB/JSON record.
func OrderLineFromRecord(record map[string]any) (OrderLine, error) {
	currency, err := ParseCurrency(conv.String(record["currency"]))
	if err != nil {
		return OrderLine{}, err
	}
	unitPrice, err := ParseMoney(conv.String(record["unit_price"]), currency)
	if err != nil {
		return OrderLine{}, err
	}
	return NewOrderLine(conv.String(record["sku"]), conv.Int(record["quantity"]), unitPrice)
}

// Order is the aggregate root. Status transitions and totals are decided here;
// adapters only persist what the aggregate hands them.
type Order struct {
	CustomerID string
	Currency   Currency
	Status     OrderStatus
	Lines      []OrderLine
	OrderID    uuid.UUID
	Version    int
	CreatedAt  time.Time
	UpdatedAt  time.Time
}

// NewOrder creates a draft order.
func NewOrder(customerID string, currency Currency) (*Order, error) {
	if customerID == "" {
		return nil, NewValidationError("customer_id is required")
	}
	now := time.Now().UTC()
	return &Order{
		CustomerID: customerID,
		Currency:   currency,
		Status:     StatusDraft,
		OrderID:    uuid.New(),
		Version:    0,
		CreatedAt:  now,
		UpdatedAt:  now,
	}, nil
}

// Total sums the line subtotals, refusing to mix currencies.
func (o *Order) Total() Money {
	total := ZeroMoney(o.Currency)
	for _, line := range o.Lines {
		if line.UnitPrice.Currency != o.Currency {
			// AddLine prevents this; defensive fallback keeps Total total.
			continue
		}
		sum, err := total.Add(line.Subtotal())
		if err != nil {
			continue
		}
		total = sum
	}
	return total
}

// AddLine appends a line while the order is still a draft.
func (o *Order) AddLine(sku string, quantity int, unitPrice Money) error {
	if o.Status != StatusDraft {
		return NewConflict("lines can only be added while the order is a draft")
	}
	if len(o.Lines) >= MaxLines {
		return NewConflict("order cannot exceed the line limit", Field("max_lines", MaxLines))
	}
	if unitPrice.Currency != o.Currency {
		return NewValidationError("line currency does not match order currency", Field("sku", sku))
	}
	line, err := NewOrderLine(sku, quantity, unitPrice)
	if err != nil {
		return err
	}
	o.Lines = append(o.Lines, line)
	o.touch()
	return nil
}

// TransitionTo applies a legal state transition.
func (o *Order) TransitionTo(target OrderStatus) error {
	allowed, ok := Transitions[o.Status]
	if !ok || !allowed[target] {
		return NewConflict("illegal status transition", Field("current", string(o.Status)), Field("target", string(target)))
	}
	if target == StatusPlaced && len(o.Lines) == 0 {
		return NewConflict("cannot place an empty order")
	}
	o.Status = target
	o.touch()
	return nil
}

func (o *Order) touch() {
	o.UpdatedAt = time.Now().UTC()
	o.Version++
}

// ToRecord renders the DynamoDB-shaped item. Amounts stay strings so no precision
// is lost between API, gRPC and the store.
func (o *Order) ToRecord() map[string]any {
	lines := make([]any, len(o.Lines))
	for i, line := range o.Lines {
		lines[i] = line.ToRecord()
	}
	return map[string]any{
		"pk":           "ORDER#" + o.OrderID.String(),
		"sk":           "META",
		"order_id":     o.OrderID.String(),
		"customer_id":  o.CustomerID,
		"status":       string(o.Status),
		"currency":     string(o.Currency),
		"total_amount": o.Total().String(),
		"lines":        lines,
		"version":      o.Version,
		"created_at":   o.CreatedAt.UTC().Format(time.RFC3339Nano),
		"updated_at":   o.UpdatedAt.UTC().Format(time.RFC3339Nano),
	}
}

// OrderFromRecord rebuilds an order from a DynamoDB/JSON record.
func OrderFromRecord(item map[string]any) (*Order, error) {
	orderID, err := uuid.Parse(conv.String(item["order_id"]))
	if err != nil {
		return nil, NewValidationError("invalid order_id", Field("order_id", conv.String(item["order_id"])))
	}
	currency, err := ParseCurrency(conv.String(item["currency"]))
	if err != nil {
		return nil, err
	}
	status, err := ParseOrderStatus(conv.String(item["status"]))
	if err != nil {
		return nil, err
	}
	createdAt, err := time.Parse(time.RFC3339Nano, conv.String(item["created_at"]))
	if err != nil {
		return nil, NewValidationError("invalid created_at")
	}
	updatedAt, err := time.Parse(time.RFC3339Nano, conv.String(item["updated_at"]))
	if err != nil {
		return nil, NewValidationError("invalid updated_at")
	}

	order := &Order{
		CustomerID: conv.String(item["customer_id"]),
		Currency:   currency,
		Status:     status,
		OrderID:    orderID,
		Version:    conv.Int(item["version"]),
		CreatedAt:  createdAt,
		UpdatedAt:  updatedAt,
	}
	for _, raw := range asSlice(item["lines"]) {
		record, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		line, err := OrderLineFromRecord(record)
		if err != nil {
			return nil, err
		}
		order.Lines = append(order.Lines, line)
	}
	return order, nil
}

// asSlice accepts either []any (JSON) or []map[string]any.
func asSlice(value any) []any {
	switch rows := value.(type) {
	case []any:
		return rows
	case []map[string]any:
		out := make([]any, len(rows))
		for i, row := range rows {
			out[i] = row
		}
		return out
	default:
		return nil
	}
}

// TotalWithError is the error-returning variant used where a mismatch must be
// surfaced rather than silently skipped.
func (o *Order) TotalWithError() (Money, error) {
	total := ZeroMoney(o.Currency)
	for _, line := range o.Lines {
		if line.UnitPrice.Currency != o.Currency {
			return Money{}, NewValidationError("line currency does not match order currency", Field("sku", line.SKU))
		}
		sum, err := total.Add(line.Subtotal())
		if err != nil {
			return Money{}, err
		}
		total = sum
	}
	return total, nil
}
