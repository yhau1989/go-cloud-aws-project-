package domain

import (
	"context"

	"github.com/google/uuid"
)

// UUID is re-exported so port signatures use domain vocabulary.
type UUID = uuid.UUID

// ParseUUID validates a wire identifier.
func ParseUUID(raw string) (UUID, error) {
	parsed, err := uuid.Parse(raw)
	if err != nil {
		return uuid.UUID{}, NewValidationError("value must be a UUID", Field("value", raw))
	}
	return parsed, nil
}

// OrderRepository is the write-of-record port (DynamoDB in production).
type OrderRepository interface {
	Save(ctx context.Context, order *Order, expectedVersion *int) error
	Get(ctx context.Context, orderID OrderID) (*Order, error)
	Exists(ctx context.Context, orderID OrderID) (bool, error)
}

// OrderLister is the customer-timeline query. Memory and Aurora both satisfy it.
type OrderLister interface {
	ListByCustomer(ctx context.Context, customerID string, status *OrderStatus, limit int) ([]*Order, error)
}

// StatsCounter answers "how many orders per status in the last N days".
type StatsCounter interface {
	CountByStatus(ctx context.Context, sinceDays int) (map[string]int, error)
}

// OrderStore is the local write repository plus its query fallbacks.
type OrderStore interface {
	OrderRepository
	OrderLister
	StatsCounter
}

// OrderProjection is the eventually-consistent Aurora read model.
type OrderProjection interface {
	UpsertProjection(ctx context.Context, order *Order) error
	ListByCustomer(ctx context.Context, customerID string, status *OrderStatus, limit int) ([]*Order, error)
	CountByStatus(ctx context.Context, sinceDays int) (map[string]int, error)
	Get(ctx context.Context, orderID OrderID) (*Order, error)
}

// SKUCount is one row of the "top SKUs" report.
type SKUCount struct {
	SKU   string
	Units int
}

// StatsRepository stores the aggregates the batch job writes and the API reads.
type StatsRepository interface {
	AddRevenue(ctx context.Context, currency string, amount Money, day string, orders int) error
	RecordSKUSales(ctx context.Context, day, sku string, quantity int) error
	RecordStatusCounts(ctx context.Context, day string, counts map[string]int) error
	StatusCountsForDay(ctx context.Context, day string) (map[string]int, error)
	TopSKUs(ctx context.Context, day string, limit int) ([]SKUCount, error)
	Revenue(ctx context.Context, day, currency string) (Money, error)
	OrderCount(ctx context.Context, day, currency string) (int, error)
	Flush(ctx context.Context) error
}

// EventPublisher publishes domain events after a successful write.
type EventPublisher interface {
	Publish(ctx context.Context, event Event)
}

// OrderReader is the cache-aside reader used by the service on hot gets.
type OrderReader interface {
	Get(ctx context.Context, orderID string) (string, bool, error)
	Invalidate(ctx context.Context, orderID string) error
}

// OrderID is an alias so port signatures read as domain vocabulary.
type OrderID = UUID
