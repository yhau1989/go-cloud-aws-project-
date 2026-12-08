// Package grpcapi is the internal service-to-service front door. It is a thin
// translation layer over the same application service the REST API uses.
package grpcapi

import (
	"context"
	"encoding/json"
	"time"

	orderflowv1 "github.com/samuel/orderflow/gen/orderflow/v1"
	"github.com/samuel/orderflow/internal/domain"
	"github.com/samuel/orderflow/internal/service"
)

// MaxBatch is the server ceiling for BatchGetOrders.
const MaxBatch = 200

// DefaultWatchPollSeconds is how often WatchOrders re-reads the projection.
const DefaultWatchPollSeconds = 5.0

var statusToProto = map[domain.OrderStatus]orderflowv1.OrderStatus{
	domain.StatusDraft:     orderflowv1.OrderStatus_ORDER_STATUS_DRAFT,
	domain.StatusPlaced:    orderflowv1.OrderStatus_ORDER_STATUS_PLACED,
	domain.StatusReserved:  orderflowv1.OrderStatus_ORDER_STATUS_RESERVED,
	domain.StatusShipped:   orderflowv1.OrderStatus_ORDER_STATUS_SHIPPED,
	domain.StatusCancelled: orderflowv1.OrderStatus_ORDER_STATUS_CANCELLED,
}

var protoToStatus = map[orderflowv1.OrderStatus]domain.OrderStatus{
	orderflowv1.OrderStatus_ORDER_STATUS_DRAFT:     domain.StatusDraft,
	orderflowv1.OrderStatus_ORDER_STATUS_PLACED:    domain.StatusPlaced,
	orderflowv1.OrderStatus_ORDER_STATUS_RESERVED:  domain.StatusReserved,
	orderflowv1.OrderStatus_ORDER_STATUS_SHIPPED:   domain.StatusShipped,
	orderflowv1.OrderStatus_ORDER_STATUS_CANCELLED: domain.StatusCancelled,
}

// OrderServicer implements orderflow.v1.OrderService.
type OrderServicer struct {
	orderflowv1.UnimplementedOrderServiceServer

	service          *service.OrderService
	stats            domain.StatsRepository
	watchPollSeconds float64
}

// NewOrderServicer wires the servicer.
func NewOrderServicer(orders *service.OrderService, stats domain.StatsRepository, watchPollSeconds float64) *OrderServicer {
	if watchPollSeconds <= 0 {
		watchPollSeconds = DefaultWatchPollSeconds
	}
	return &OrderServicer{service: orders, stats: stats, watchPollSeconds: watchPollSeconds}
}

func toProto(order *domain.Order) *orderflowv1.Order {
	lines := make([]*orderflowv1.OrderLine, 0, len(order.Lines))
	for _, line := range order.Lines {
		lines = append(lines, &orderflowv1.OrderLine{
			Sku:       line.SKU,
			Quantity:  int32(line.Quantity),
			UnitPrice: line.UnitPrice.String(),
			Currency:  string(line.UnitPrice.Currency),
		})
	}
	return &orderflowv1.Order{
		OrderId:     order.OrderID.String(),
		CustomerId:  order.CustomerID,
		Status:      statusToProto[order.Status],
		Currency:    string(order.Currency),
		TotalAmount: order.Total().String(),
		Lines:       lines,
		Version:     int64(order.Version),
		CreatedAt:   order.CreatedAt.UTC().Format(time.RFC3339Nano),
		UpdatedAt:   order.UpdatedAt.UTC().Format(time.RFC3339Nano),
	}
}

// GetOrder returns one order.
func (s *OrderServicer) GetOrder(ctx context.Context, request *orderflowv1.GetOrderRequest) (*orderflowv1.Order, error) {
	orderID, err := parseUUID(request.GetOrderId(), "order_id")
	if err != nil {
		return nil, err
	}
	order, err := s.service.Get(ctx, orderID)
	if err != nil {
		return nil, err
	}
	return toProto(order), nil
}

// BatchGetOrders returns the found orders and the ids that were missing.
func (s *OrderServicer) BatchGetOrders(ctx context.Context, request *orderflowv1.BatchGetOrdersRequest) (*orderflowv1.BatchGetOrdersResponse, error) {
	pageSize := int(request.GetPageSize())
	if pageSize == 0 {
		pageSize = MaxBatch
	}
	if pageSize > MaxBatch {
		return nil, domain.NewValidationError("page_size above the server ceiling",
			domain.Field("max_page_size", MaxBatch))
	}
	if len(request.GetOrderIds()) > pageSize {
		return nil, domain.NewValidationError("batch exceeds page_size",
			domain.Field("requested", len(request.GetOrderIds())),
			domain.Field("page_size", pageSize))
	}

	found := make([]*orderflowv1.Order, 0, len(request.GetOrderIds()))
	missing := make([]string, 0)
	for _, rawID := range request.GetOrderIds() {
		orderID, err := parseUUID(rawID, "order_ids")
		if err != nil {
			return nil, err
		}
		order, err := s.service.Get(ctx, orderID)
		if err != nil {
			if domainErr, ok := domain.AsDomainError(err); ok && domainErr.Code == domain.CodeNotFound {
				missing = append(missing, rawID)
				continue
			}
			return nil, err
		}
		found = append(found, toProto(order))
	}
	return &orderflowv1.BatchGetOrdersResponse{Orders: found, MissingIds: missing}, nil
}

// GetDailyStats returns the day's revenue and status breakdown.
func (s *OrderServicer) GetDailyStats(ctx context.Context, request *orderflowv1.GetDailyStatsRequest) (*orderflowv1.DailyStats, error) {
	if s.stats == nil {
		return nil, domain.NewDependencyError("stats store is not configured")
	}
	day := request.GetDay()
	if day == "" {
		day = time.Now().UTC().Format("2006-01-02")
	}
	if _, err := time.Parse("2006-01-02", day); err != nil {
		return nil, domain.NewValidationError("day must be ISO-8601 (YYYY-MM-DD)", domain.Field("day", day))
	}

	revenue, err := s.stats.Revenue(ctx, day, string(domain.CurrencyUSD))
	if err != nil {
		return nil, err
	}
	counts, err := s.stats.StatusCountsForDay(ctx, day)
	if err != nil {
		return nil, err
	}
	ordersByStatus := make(map[string]int64, len(counts))
	for status, count := range counts {
		ordersByStatus[status] = int64(count)
	}
	return &orderflowv1.DailyStats{
		Day:               day,
		OrdersByStatus:    ordersByStatus,
		RevenueByCurrency: map[string]string{string(domain.CurrencyUSD): revenue.Amount.String()},
	}, nil
}

// WatchOrders polls the read model and streams one event per (order, status)
// transition. In AWS this would tail a Kinesis shard instead.
func (s *OrderServicer) WatchOrders(request *orderflowv1.WatchOrdersRequest, stream orderflowv1.OrderService_WatchOrdersServer) error {
	if request.GetCustomerId() == "" {
		return domain.NewValidationError("customer_id is required")
	}
	wanted, hasWanted := protoToStatus[request.GetSinceStatus()]
	seen := map[string]struct{}{}

	for {
		select {
		case <-stream.Context().Done():
			return nil
		default:
		}

		orders, err := s.service.ListCustomerOrders(stream.Context(), request.GetCustomerId(), nil, 100)
		if err != nil {
			return err
		}
		for _, order := range orders {
			if hasWanted && order.Status != wanted {
				continue
			}
			key := order.OrderID.String() + ":" + string(order.Status)
			if _, ok := seen[key]; ok {
				continue
			}
			seen[key] = struct{}{}

			event := domain.NewOrderStatusChanged(order.OrderID, domain.StatusDraft, order.Status)
			payload, err := json.Marshal(event.Payload())
			if err != nil {
				return err
			}
			if err := stream.Send(&orderflowv1.OrderEvent{
				EventId:     event.EventID.String(),
				OrderId:     order.OrderID.String(),
				EventType:   event.Type,
				OccurredAt:  event.OccurredAt.UTC().Format(time.RFC3339Nano),
				PayloadJson: payload,
			}); err != nil {
				return err
			}
		}

		select {
		case <-stream.Context().Done():
			return nil
		case <-time.After(time.Duration(s.watchPollSeconds * float64(time.Second))):
		}
	}
}

func parseUUID(raw, field string) (domain.UUID, error) {
	parsed, err := domain.ParseUUID(raw)
	if err != nil {
		return domain.UUID{}, domain.NewValidationError(field+" must be a UUID", domain.Field("field", field))
	}
	return parsed, nil
}
