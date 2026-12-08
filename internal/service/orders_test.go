package service

import (
	"context"
	"testing"

	"github.com/samuel/orderflow/internal/domain"
	"github.com/samuel/orderflow/internal/storage"
)

func newTestService() (*OrderService, *storage.InMemoryOrderRepository, *LogPublisher) {
	repo := storage.NewInMemoryOrderRepository()
	publisher := &LogPublisher{}
	return NewOrderService(repo, nil, publisher, nil), repo, publisher
}

func TestCreateOrderDraftAndPersisted(t *testing.T) {
	ctx := context.Background()
	svc, repo, _ := newTestService()

	order, err := svc.Create(ctx, CreateOrderCommand{
		CustomerID: "cus_1",
		Currency:   domain.CurrencyUSD,
		Lines:      []LineInput{{SKU: "SKU-1", Quantity: 2, UnitPrice: "10.00"}},
	})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if order.Status != domain.StatusDraft {
		t.Fatalf("expected draft, got %s", order.Status)
	}

	stored, err := repo.Get(ctx, order.OrderID)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if stored.OrderID != order.OrderID {
		t.Fatalf("order was not persisted")
	}
}

func TestCreateOrderRejectsBadInput(t *testing.T) {
	ctx := context.Background()
	svc, _, _ := newTestService()

	if _, err := svc.Create(ctx, CreateOrderCommand{CustomerID: "", Currency: domain.CurrencyUSD}); err == nil {
		t.Fatal("expected empty customer to fail")
	}
	if _, err := svc.Create(ctx, CreateOrderCommand{
		CustomerID: "cus_1",
		Currency:   domain.CurrencyUSD,
		Lines:      []LineInput{{SKU: "SKU-1", Quantity: 1, UnitPrice: "not-money"}},
	}); err == nil {
		t.Fatal("expected bad price to fail")
	}
}

func TestPlaceOrderPublishesEvent(t *testing.T) {
	ctx := context.Background()
	svc, _, publisher := newTestService()

	order, err := svc.Create(ctx, CreateOrderCommand{
		CustomerID: "cus_1",
		Currency:   domain.CurrencyUSD,
		Lines:      []LineInput{{SKU: "SKU-1", Quantity: 1, UnitPrice: "10.00"}},
	})
	if err != nil {
		t.Fatalf("create: %v", err)
	}

	placed, err := svc.Place(ctx, order.OrderID)
	if err != nil {
		t.Fatalf("place: %v", err)
	}
	if placed.Status != domain.StatusPlaced {
		t.Fatalf("expected placed, got %s", placed.Status)
	}
	if len(publisher.Published) != 1 || publisher.Published[0].Type != "order.placed" {
		t.Fatalf("expected one order.placed event, got %+v", publisher.Published)
	}
}

func TestIllegalTransitionIsConflict(t *testing.T) {
	ctx := context.Background()
	svc, _, _ := newTestService()

	order, err := svc.Create(ctx, CreateOrderCommand{
		CustomerID: "cus_1",
		Currency:   domain.CurrencyUSD,
		Lines:      []LineInput{{SKU: "SKU-1", Quantity: 1, UnitPrice: "10.00"}},
	})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := svc.Cancel(ctx, order.OrderID, nil); err != nil {
		t.Fatalf("cancel draft: %v", err)
	}
	_, err = svc.Place(ctx, order.OrderID)
	domainErr, ok := domain.AsDomainError(err)
	if !ok || domainErr.Code != "conflict" {
		t.Fatalf("expected conflict, got %v", err)
	}
}

func TestCancelPublishesEventWithReason(t *testing.T) {
	ctx := context.Background()
	svc, _, publisher := newTestService()

	order, err := svc.Create(ctx, CreateOrderCommand{
		CustomerID: "cus_1",
		Currency:   domain.CurrencyUSD,
		Lines:      []LineInput{{SKU: "SKU-1", Quantity: 1, UnitPrice: "10.00"}},
	})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	reason := "changed my mind"
	cancelled, err := svc.Cancel(ctx, order.OrderID, &reason)
	if err != nil {
		t.Fatalf("cancel: %v", err)
	}
	if cancelled.Status != domain.StatusCancelled {
		t.Fatalf("expected cancelled, got %s", cancelled.Status)
	}
	if len(publisher.Published) != 1 || publisher.Published[0].Type != "order.cancelled" {
		t.Fatalf("unexpected events: %+v", publisher.Published)
	}
}
