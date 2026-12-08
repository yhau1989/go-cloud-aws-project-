// Package service holds the order application service: one aggregate per call,
// write-of-record first, then cache invalidation and read-model projection.
package service

import (
	"context"
	"encoding/json"
	"log/slog"

	"github.com/samuel/orderflow/internal/domain"
)

// LineInput is a line in a create command.
type LineInput struct {
	SKU       string
	Quantity  int
	UnitPrice string
}

// CreateOrderCommand is the create-order use case input.
type CreateOrderCommand struct {
	CustomerID string
	Currency   domain.Currency
	Lines      []LineInput
}

// Repo is the write repository plus the local query fallbacks.
type Repo interface {
	Save(ctx context.Context, order *domain.Order, expectedVersion *int) error
	Get(ctx context.Context, orderID domain.OrderID) (*domain.Order, error)
	ListByCustomer(ctx context.Context, customerID string, status *domain.OrderStatus, limit int) ([]*domain.Order, error)
	CountByStatus(ctx context.Context, sinceDays int) (map[string]int, error)
}

// StatusUpdater is optionally implemented by repositories with a conditional
// status write (DynamoDB).
type StatusUpdater interface {
	UpdateStatus(ctx context.Context, order *domain.Order, previous domain.OrderStatus) error
}

// QueryRepo is the read-model projection port.
type QueryRepo interface {
	UpsertProjection(ctx context.Context, order *domain.Order) error
	ListByCustomer(ctx context.Context, customerID string, status *domain.OrderStatus, limit int) ([]*domain.Order, error)
}

// Publisher receives domain events after a successful write.
type Publisher interface {
	Publish(ctx context.Context, event domain.Event)
}

// NoopPublisher drops events.
type NoopPublisher struct{}

func (NoopPublisher) Publish(ctx context.Context, event domain.Event) {
	slog.Debug("event dropped (no publisher wired)", "event_type", event.Type)
}

// LogPublisher is the local stand-in for EventBridge/SQS. It keeps every event
// in memory so tests and the local API can assert on them.
type LogPublisher struct {
	Published []domain.Event
}

func (p *LogPublisher) Publish(ctx context.Context, event domain.Event) {
	p.Published = append(p.Published, event)
	slog.Info("event published", "event_type", event.Type, "order_id", event.OrderID.String())
}

// OrderService implements the use cases.
type OrderService struct {
	repo       Repo
	projection QueryRepo
	publisher  Publisher
	reader     domain.OrderReader
}

// NewOrderService wires the service.
func NewOrderService(repo Repo, projection QueryRepo, publisher Publisher, reader domain.OrderReader) *OrderService {
	if publisher == nil {
		publisher = NoopPublisher{}
	}
	return &OrderService{repo: repo, projection: projection, publisher: publisher, reader: reader}
}

// Publisher exposes the publisher for tests.
func (s *OrderService) Publisher() Publisher { return s.publisher }

// Create builds, validates and persists a draft order.
func (s *OrderService) Create(ctx context.Context, command CreateOrderCommand) (*domain.Order, error) {
	order, err := domain.NewOrder(command.CustomerID, command.Currency)
	if err != nil {
		return nil, err
	}
	for _, line := range command.Lines {
		price, err := domain.ParseMoney(line.UnitPrice, command.Currency)
		if err != nil {
			return nil, err
		}
		if err := order.AddLine(line.SKU, line.Quantity, price); err != nil {
			return nil, err
		}
	}
	if err := s.repo.Save(ctx, order, nil); err != nil {
		return nil, err
	}
	s.project(ctx, order)
	return order, nil
}

// Get loads an order, preferring the cache.
func (s *OrderService) Get(ctx context.Context, orderID domain.OrderID) (*domain.Order, error) {
	if s.reader == nil {
		return s.repo.Get(ctx, orderID)
	}
	cached, ok, err := s.reader.Get(ctx, orderID.String())
	if err != nil {
		return nil, err
	}
	if ok {
		var record map[string]any
		if err := json.Unmarshal([]byte(cached), &record); err != nil {
			return nil, domain.NewDependencyError("corrupt cache payload", domain.Field("order_id", orderID.String()))
		}
		return domain.OrderFromRecord(record)
	}
	return s.repo.Get(ctx, orderID)
}

// ListCustomerOrders reads from the projection when present, else the write repo.
func (s *OrderService) ListCustomerOrders(ctx context.Context, customerID string, status *domain.OrderStatus, limit int) ([]*domain.Order, error) {
	var source QueryRepo = s.projection
	if source == nil {
		if lister, ok := s.repo.(QueryRepo); ok {
			source = lister
		} else {
			return s.repo.ListByCustomer(ctx, customerID, status, limit)
		}
	}
	return source.ListByCustomer(ctx, customerID, status, limit)
}

// Place transitions a draft to placed.
func (s *OrderService) Place(ctx context.Context, orderID domain.OrderID) (*domain.Order, error) {
	return s.transition(ctx, orderID, domain.StatusPlaced, nil, "", "")
}

// Cancel transitions an order to cancelled.
func (s *OrderService) Cancel(ctx context.Context, orderID domain.OrderID, reason *string) (*domain.Order, error) {
	return s.transition(ctx, orderID, domain.StatusCancelled, reason, "", "")
}

// Ship transitions a reserved order to shipped.
func (s *OrderService) Ship(ctx context.Context, orderID domain.OrderID, carrier, trackingCode string) (*domain.Order, error) {
	return s.transition(ctx, orderID, domain.StatusShipped, nil, carrier, trackingCode)
}

func (s *OrderService) transition(ctx context.Context, orderID domain.OrderID, target domain.OrderStatus, reason *string, carrier, trackingCode string) (*domain.Order, error) {
	order, err := s.repo.Get(ctx, orderID)
	if err != nil {
		return nil, err
	}
	previous := order.Status
	if err := order.TransitionTo(target); err != nil {
		return nil, err
	}

	if updater, ok := s.repo.(StatusUpdater); ok {
		err = updater.UpdateStatus(ctx, order, previous)
	} else {
		expected := order.Version - 1
		err = s.repo.Save(ctx, order, &expected)
	}
	if err != nil {
		return nil, err
	}

	s.invalidate(ctx, orderID)
	s.project(ctx, order)
	s.publisher.Publish(ctx, eventFor(order, previous, reason, carrier, trackingCode))
	return order, nil
}

func (s *OrderService) project(ctx context.Context, order *domain.Order) {
	if s.projection == nil {
		return
	}
	if err := s.projection.UpsertProjection(ctx, order); err != nil {
		slog.Error("read model projection failed, will be reconciled by batch job",
			"order_id", order.OrderID.String(), "error", err)
	}
}

func (s *OrderService) invalidate(ctx context.Context, orderID domain.OrderID) {
	if s.reader == nil {
		return
	}
	if err := s.reader.Invalidate(ctx, orderID.String()); err != nil {
		slog.Warn("cache invalidation failed", "order_id", orderID.String(), "error", err)
	}
}

func eventFor(order *domain.Order, previous domain.OrderStatus, reason *string, carrier, trackingCode string) domain.Event {
	switch order.Status {
	case domain.StatusPlaced:
		return domain.NewOrderPlaced(order.OrderID, order.Total().Amount.String(), string(order.Currency))
	case domain.StatusCancelled:
		return domain.NewOrderCancelled(order.OrderID, reason)
	case domain.StatusShipped:
		return domain.NewOrderShipped(order.OrderID, carrier, trackingCode)
	default:
		return domain.NewOrderStatusChanged(order.OrderID, previous, order.Status)
	}
}

// ReconcileProjection replays orders into the read model; it is safe to re-run.
func ReconcileProjection(ctx context.Context, repo Repo, projection QueryRepo, orderIDs []domain.OrderID) (synced, failed int) {
	for _, orderID := range orderIDs {
		order, err := repo.Get(ctx, orderID)
		if err != nil {
			failed++
			continue
		}
		if err := projection.UpsertProjection(ctx, order); err != nil {
			slog.Error("reconcile failed", "order_id", orderID.String(), "error", err)
			failed++
			continue
		}
		synced++
	}
	return synced, failed
}
