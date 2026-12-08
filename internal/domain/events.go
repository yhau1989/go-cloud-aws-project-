package domain

import (
	"time"

	"github.com/google/uuid"
)

// EventVersion is the wire schema version carried by every domain event.
const EventVersion = 1

// Event is a plain-data domain event. Type is an explicit wire identifier, not a
// Go type name, so consumers can route on it across renames.
type Event struct {
	OrderID    uuid.UUID
	EventID    uuid.UUID
	OccurredAt time.Time
	Version    int
	Type       string
	Data       map[string]any
}

func newEvent(orderID uuid.UUID, eventType string, data map[string]any) Event {
	return Event{
		OrderID:    orderID,
		EventID:    uuid.New(),
		OccurredAt: time.Now().UTC(),
		Version:    EventVersion,
		Type:       eventType,
		Data:       data,
	}
}

// NewOrderPlaced builds an order.placed event.
func NewOrderPlaced(orderID uuid.UUID, totalAmount, currency string) Event {
	return newEvent(orderID, "order.placed", map[string]any{
		"total_amount": totalAmount,
		"currency":     currency,
	})
}

// NewOrderCancelled builds an order.cancelled event.
func NewOrderCancelled(orderID uuid.UUID, reason *string) Event {
	data := map[string]any{}
	if reason != nil {
		data["reason"] = *reason
	}
	return newEvent(orderID, "order.cancelled", data)
}

// NewOrderShipped builds an order.shipped event.
func NewOrderShipped(orderID uuid.UUID, carrier, trackingCode string) Event {
	return newEvent(orderID, "order.shipped", map[string]any{
		"carrier":       carrier,
		"tracking_code": trackingCode,
	})
}

// NewOrderStatusChanged builds the fallback event for internal transitions.
func NewOrderStatusChanged(orderID uuid.UUID, previous, current OrderStatus) Event {
	return newEvent(orderID, "order.status_changed", map[string]any{
		"previous": string(previous),
		"current":  string(current),
	})
}

// Payload renders the event as a flat JSON-able map.
func (e Event) Payload() map[string]any {
	out := map[string]any{
		"event_id":    e.EventID.String(),
		"order_id":    e.OrderID.String(),
		"event_type":  e.Type,
		"occurred_at": e.OccurredAt.UTC().Format(time.RFC3339Nano),
		"version":     e.Version,
	}
	for key, value := range e.Data {
		out[key] = value
	}
	return out
}
