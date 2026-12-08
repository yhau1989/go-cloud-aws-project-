package storage

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/samuel/orderflow/internal/domain"
)

func newTestOrder(t *testing.T, customerID string) *domain.Order {
	t.Helper()
	order, err := domain.NewOrder(customerID, domain.CurrencyUSD)
	if err != nil {
		t.Fatalf("new order: %v", err)
	}
	price, err := domain.ParseMoney("10.00", domain.CurrencyUSD)
	if err != nil {
		t.Fatalf("price: %v", err)
	}
	if err := order.AddLine("SKU-1", 2, price); err != nil {
		t.Fatalf("add line: %v", err)
	}
	return order
}

func TestDynamoRepositorySaveIsInsertOnlyWhenVersionNil(t *testing.T) {
	ctx := context.Background()
	repo := NewDynamoOrderRepository(NewFakeDynamoTable())
	order := newTestOrder(t, "cus_1")

	if err := repo.Save(ctx, order, nil); err != nil {
		t.Fatalf("first save: %v", err)
	}
	err := repo.Save(ctx, order, nil)
	if err == nil {
		t.Fatal("expected conflict on duplicate insert")
	}
	domainErr, ok := domain.AsDomainError(err)
	if !ok || domainErr.Code != "conflict" {
		t.Fatalf("expected conflict, got %v", err)
	}
}

func TestDynamoRepositoryVersionConflict(t *testing.T) {
	ctx := context.Background()
	repo := NewDynamoOrderRepository(NewFakeDynamoTable())
	order := newTestOrder(t, "cus_1")
	if err := repo.Save(ctx, order, nil); err != nil {
		t.Fatalf("save: %v", err)
	}

	stale := 99
	err := repo.Save(ctx, order, &stale)
	if err == nil {
		t.Fatal("expected conflict on stale version")
	}
	if domainErr, _ := domain.AsDomainError(err); domainErr == nil || domainErr.Code != "conflict" {
		t.Fatalf("expected conflict, got %v", err)
	}
}

func TestDynamoRepositoryGetAndNotFound(t *testing.T) {
	ctx := context.Background()
	repo := NewDynamoOrderRepository(NewFakeDynamoTable())
	order := newTestOrder(t, "cus_1")
	if err := repo.Save(ctx, order, nil); err != nil {
		t.Fatalf("save: %v", err)
	}

	got, err := repo.Get(ctx, order.OrderID)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.OrderID != order.OrderID || convString(got.Status) != convString(order.Status) {
		t.Fatalf("round-trip mismatch: %+v", got)
	}

	_, err = repo.Get(ctx, domain.UUID{})
	if domainErr, _ := domain.AsDomainError(err); domainErr == nil || domainErr.Code != "not_found" {
		t.Fatalf("expected not_found, got %v", err)
	}
}

func TestDynamoRepositoryUpdateStatusIsConditional(t *testing.T) {
	ctx := context.Background()
	repo := NewDynamoOrderRepository(NewFakeDynamoTable())
	order := newTestOrder(t, "cus_1")
	if err := repo.Save(ctx, order, nil); err != nil {
		t.Fatalf("save: %v", err)
	}

	previous := order.Status
	if err := order.TransitionTo(domain.StatusPlaced); err != nil {
		t.Fatalf("transition: %v", err)
	}
	if err := repo.UpdateStatus(ctx, order, previous); err != nil {
		t.Fatalf("update status: %v", err)
	}

	got, err := repo.Get(ctx, order.OrderID)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.Status != domain.StatusPlaced {
		t.Fatalf("expected placed, got %s", got.Status)
	}
	if got.Version != order.Version {
		t.Fatalf("expected version %d, got %d", order.Version, got.Version)
	}

	err = repo.UpdateStatus(ctx, order, domain.StatusDraft)
	if domainErr, _ := domain.AsDomainError(err); domainErr == nil || domainErr.Code != "conflict" {
		t.Fatalf("expected conflict, got %v", err)
	}
}

func TestDynamoRepositoryListByCustomerNewestFirst(t *testing.T) {
	ctx := context.Background()
	repo := NewDynamoOrderRepository(NewFakeDynamoTable())
	older := newTestOrder(t, "cus_1")
	newer := newTestOrder(t, "cus_1")
	older.UpdatedAt = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	newer.UpdatedAt = time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	for _, order := range []*domain.Order{older, newer} {
		if err := repo.Save(ctx, order, nil); err != nil {
			t.Fatalf("save: %v", err)
		}
	}

	listed, err := repo.ListByCustomer(ctx, "cus_1", nil, 10)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(listed) != 2 || listed[0].OrderID != newer.OrderID {
		t.Fatalf("expected newest first, got %+v", listed)
	}
}

func TestDynamoRepositoryMapsBackendFailureToDependencyError(t *testing.T) {
	ctx := context.Background()
	table := NewFakeDynamoTable()
	table.FailWith = errors.New("network down")
	repo := NewDynamoOrderRepository(table)

	_, err := repo.Get(ctx, domain.UUID{})
	domainErr, ok := domain.AsDomainError(err)
	if !ok || domainErr.Code != "dependency_unavailable" {
		t.Fatalf("expected dependency_unavailable, got %v", err)
	}
}

func convString(status domain.OrderStatus) string { return string(status) }
