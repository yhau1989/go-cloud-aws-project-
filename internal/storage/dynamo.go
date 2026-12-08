// Package storage contains the adapters for the write store (DynamoDB), the
// read model (Aurora MySQL), the cache (Redis) and the in-memory test doubles.
package storage

import (
	"context"
	"errors"
	"time"

	"github.com/samuel/orderflow/internal/conv"
	"github.com/samuel/orderflow/internal/domain"
	"github.com/samuel/orderflow/internal/patterns"
)

// ErrConditionalFailure is returned by a DynamoTable when a condition expression
// did not hold. Adapters translate it into a domain conflict.
var ErrConditionalFailure = errors.New("conditional check failed")

// PutOptions controls the condition expression on a write.
type PutOptions struct {
	IfAbsent        bool
	ExpectedVersion *int
}

// DynamoTable is the narrow single-table API the repository needs. Production
// uses DynamoDBTable; tests use FakeDynamoTable.
type DynamoTable interface {
	PutItem(ctx context.Context, item map[string]any, opts PutOptions) error
	GetItem(ctx context.Context, pk, sk string, projection string) (map[string]any, error)
	QueryByCustomer(ctx context.Context, customerID string, status *domain.OrderStatus, limit int) ([]map[string]any, error)
	UpdateStatus(ctx context.Context, pk, sk, newStatus, oldStatus, updatedAt string) error
	ScanCreatedBetween(ctx context.Context, start, end string) ([]map[string]any, error)
	BatchPut(ctx context.Context, items []map[string]any) error
}

// DynamoOrderRepository is the write-of-record adapter with breaker + retry.
type DynamoOrderRepository struct {
	table   DynamoTable
	breaker *patterns.CircuitBreaker
	policy  patterns.RetryPolicy
}

// DynamoOption customises the repository.
type DynamoOption func(*DynamoOrderRepository)

// WithDynamoBreaker injects a shared breaker.
func WithDynamoBreaker(breaker *patterns.CircuitBreaker) DynamoOption {
	return func(r *DynamoOrderRepository) { r.breaker = breaker }
}

// WithDynamoPolicy overrides the retry policy.
func WithDynamoPolicy(policy patterns.RetryPolicy) DynamoOption {
	return func(r *DynamoOrderRepository) { r.policy = policy }
}

// NewDynamoOrderRepository wires the repository with sane resilience defaults.
func NewDynamoOrderRepository(table DynamoTable, opts ...DynamoOption) *DynamoOrderRepository {
	repo := &DynamoOrderRepository{
		table:   table,
		breaker: patterns.NewCircuitBreaker("dynamodb", patterns.DefaultBreakerConfig(), nil),
		policy: patterns.RetryPolicy{
			Attempts:  3,
			BaseDelay: 20 * time.Millisecond,
			MaxDelay:  500 * time.Millisecond,
			Retryable: func(err error) bool {
				return !errors.Is(err, ErrConditionalFailure) && patterns.DefaultRetryable(err)
			},
		},
	}
	for _, opt := range opts {
		opt(repo)
	}
	return repo
}

func mapDynamoError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrConditionalFailure) {
		return ErrConditionalFailure
	}
	var open *patterns.CircuitOpenError
	if errors.As(err, &open) {
		return domain.NewDependencyError("dynamodb circuit open", domain.Field("reason", err.Error()))
	}
	var exhausted *patterns.RetryExhaustedError
	if errors.As(err, &exhausted) {
		return domain.NewDependencyError("dynamodb unavailable after retries", domain.Field("reason", exhausted.Last.Error()))
	}
	if _, ok := domain.AsDomainError(err); ok {
		return err
	}
	return domain.NewDependencyError("dynamodb call failed", domain.Field("reason", err.Error()))
}

func runDynamo[T any](ctx context.Context, repo *DynamoOrderRepository, fn func() (T, error)) (T, error) {
	value, err := patterns.CallT(repo.breaker, func() (T, error) {
		return patterns.CallWithRetry[T](ctx, fn, repo.policy)
	})
	if err != nil {
		var zero T
		return zero, mapDynamoError(err)
	}
	return value, nil
}

// Save persists an order. expectedVersion nil means "must not exist".
func (r *DynamoOrderRepository) Save(ctx context.Context, order *domain.Order, expectedVersion *int) error {
	item := order.ToRecord()
	item["gsi1pk"] = "CUSTOMER#" + order.CustomerID
	item["gsi1sk"] = conv.String(item["updated_at"])

	opts := PutOptions{}
	if expectedVersion == nil {
		opts.IfAbsent = true
	} else {
		opts.ExpectedVersion = expectedVersion
	}
	err := r.run(ctx, func() error { return r.table.PutItem(ctx, item, opts) })
	if errors.Is(err, ErrConditionalFailure) {
		return domain.NewConflict("order was modified concurrently", domain.Field("order_id", order.OrderID.String()), domain.Field("expected_version", expectedVersion))
	}
	return err
}

// Get loads an order or returns NotFound.
func (r *DynamoOrderRepository) Get(ctx context.Context, orderID domain.OrderID) (*domain.Order, error) {
	item, err := runDynamo(ctx, r, func() (map[string]any, error) {
		return r.table.GetItem(ctx, "ORDER#"+orderID.String(), "META", "")
	})
	if err != nil {
		return nil, err
	}
	if item == nil {
		return nil, domain.NewNotFound("order not found", domain.Field("order_id", orderID.String()))
	}
	return domain.OrderFromRecord(item)
}

// Exists is a cheap existence check.
func (r *DynamoOrderRepository) Exists(ctx context.Context, orderID domain.OrderID) (bool, error) {
	item, err := runDynamo(ctx, r, func() (map[string]any, error) {
		return r.table.GetItem(ctx, "ORDER#"+orderID.String(), "META", "pk")
	})
	if err != nil {
		return false, err
	}
	return item != nil, nil
}

// ListByCustomer queries GSI-1, newest first.
func (r *DynamoOrderRepository) ListByCustomer(ctx context.Context, customerID string, status *domain.OrderStatus, limit int) ([]*domain.Order, error) {
	if limit < 1 {
		limit = 1
	}
	if limit > 200 {
		limit = 200
	}
	items, err := runDynamo(ctx, r, func() ([]map[string]any, error) {
		return r.table.QueryByCustomer(ctx, customerID, status, limit)
	})
	if err != nil {
		return nil, err
	}
	orders := make([]*domain.Order, 0, len(items))
	for _, item := range items {
		order, err := domain.OrderFromRecord(item)
		if err != nil {
			return nil, err
		}
		orders = append(orders, order)
	}
	return orders, nil
}

// UpdateStatus guards the write with the previous status so two operators cannot
// race.
func (r *DynamoOrderRepository) UpdateStatus(ctx context.Context, order *domain.Order, previous domain.OrderStatus) error {
	err := r.run(ctx, func() error {
		return r.table.UpdateStatus(ctx,
			"ORDER#"+order.OrderID.String(), "META",
			string(order.Status), string(previous),
			order.UpdatedAt.UTC().Format(time.RFC3339Nano),
		)
	})
	if errors.Is(err, ErrConditionalFailure) {
		return domain.NewConflict("status changed underneath us", domain.Field("order_id", order.OrderID.String()))
	}
	return err
}

// CountByStatus scans the last sinceDays of orders and tallies statuses.
func (r *DynamoOrderRepository) CountByStatus(ctx context.Context, sinceDays int) (map[string]int, error) {
	now := time.Now().UTC()
	items, err := runDynamo(ctx, r, func() ([]map[string]any, error) {
		return r.table.ScanCreatedBetween(ctx,
			now.AddDate(0, 0, -sinceDays).Format(time.RFC3339Nano),
			now.Format(time.RFC3339Nano))
	})
	if err != nil {
		return nil, err
	}
	counts := map[string]int{}
	for _, item := range items {
		counts[conv.String(item["status"])]++
	}
	return counts, nil
}

func (r *DynamoOrderRepository) run(ctx context.Context, fn func() error) error {
	_, err := runDynamo(ctx, r, func() (struct{}, error) { return struct{}{}, fn() })
	return err
}
