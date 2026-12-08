package storage

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/samuel/orderflow/internal/domain"
)

func newSQLiteProjection(t *testing.T) *SQLProjection {
	t.Helper()
	dsn := fmt.Sprintf("file:%s?mode=memory&cache=shared", t.Name())
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })

	projection := NewSQLProjection(&SQLRunnerDB{DB: db}, DialectSQLite, nil)
	if err := projection.CreateSchema(context.Background()); err != nil {
		t.Fatalf("create schema: %v", err)
	}
	return projection
}

func TestSQLProjectionUpsertAndGet(t *testing.T) {
	ctx := context.Background()
	projection := newSQLiteProjection(t)
	order := newTestOrder(t, "cus_1")

	if err := projection.UpsertProjection(ctx, order); err != nil {
		t.Fatalf("upsert: %v", err)
	}
	order.Version = 2
	order.Status = domain.StatusPlaced
	order.UpdatedAt = time.Now().UTC()
	if err := projection.UpsertProjection(ctx, order); err != nil {
		t.Fatalf("upsert update: %v", err)
	}

	got, err := projection.Get(ctx, order.OrderID)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.Status != domain.StatusPlaced || got.Version != 2 {
		t.Fatalf("unexpected row: %+v", got)
	}
	if len(got.Lines) != 1 || got.Lines[0].SKU != "SKU-1" || got.Lines[0].Quantity != 2 {
		t.Fatalf("lines not round-tripped: %+v", got.Lines)
	}
	if !got.Total().Amount.Equal(order.Total().Amount) {
		t.Fatalf("total mismatch: %s vs %s", got.Total(), order.Total())
	}
}

func TestSQLProjectionListAndCount(t *testing.T) {
	ctx := context.Background()
	projection := newSQLiteProjection(t)
	first := newTestOrder(t, "cus_1")
	second := newTestOrder(t, "cus_1")
	second.Status = domain.StatusPlaced
	first.UpdatedAt = time.Now().UTC().Add(-time.Hour)
	second.UpdatedAt = time.Now().UTC()
	for _, order := range []*domain.Order{first, second} {
		if err := projection.UpsertProjection(ctx, order); err != nil {
			t.Fatalf("upsert: %v", err)
		}
	}

	listed, err := projection.ListByCustomer(ctx, "cus_1", nil, 10)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(listed) != 2 || listed[0].OrderID != second.OrderID {
		t.Fatalf("expected newest first, got %+v", listed)
	}

	placed := domain.StatusPlaced
	filtered, err := projection.ListByCustomer(ctx, "cus_1", &placed, 10)
	if err != nil {
		t.Fatalf("list filtered: %v", err)
	}
	if len(filtered) != 1 || filtered[0].OrderID != second.OrderID {
		t.Fatalf("expected only placed, got %+v", filtered)
	}

	counts, err := projection.CountByStatus(ctx, 7)
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	if counts[string(domain.StatusDraft)] != 1 || counts[string(domain.StatusPlaced)] != 1 {
		t.Fatalf("unexpected counts: %+v", counts)
	}
}

func TestSQLProjectionStatsBufferedAndFlushed(t *testing.T) {
	ctx := context.Background()
	projection := newSQLiteProjection(t)
	day := "2026-01-02"

	revenue, err := domain.ParseMoney("19.99", domain.CurrencyUSD)
	if err != nil {
		t.Fatalf("money: %v", err)
	}
	if err := projection.AddRevenue(ctx, string(domain.CurrencyUSD), revenue, day, 2); err != nil {
		t.Fatalf("add revenue: %v", err)
	}
	if err := projection.RecordSKUSales(ctx, day, "SKU-1", 5); err != nil {
		t.Fatalf("record sku: %v", err)
	}
	if err := projection.RecordStatusCounts(ctx, day, map[string]int{string(domain.StatusPlaced): 2}); err != nil {
		t.Fatalf("record status: %v", err)
	}
	if err := projection.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}

	gotRevenue, err := projection.Revenue(ctx, day, string(domain.CurrencyUSD))
	if err != nil {
		t.Fatalf("revenue: %v", err)
	}
	if !gotRevenue.Amount.Equal(revenue.Amount) {
		t.Fatalf("revenue mismatch: %s", gotRevenue)
	}
	orders, err := projection.OrderCount(ctx, day, string(domain.CurrencyUSD))
	if err != nil {
		t.Fatalf("order count: %v", err)
	}
	if orders != 2 {
		t.Fatalf("expected 2 orders, got %d", orders)
	}
	skus, err := projection.TopSKUs(ctx, day, 3)
	if err != nil {
		t.Fatalf("top skus: %v", err)
	}
	if len(skus) != 1 || skus[0].SKU != "SKU-1" || skus[0].Units != 5 {
		t.Fatalf("unexpected skus: %+v", skus)
	}
	statusCounts, err := projection.StatusCountsForDay(ctx, day)
	if err != nil {
		t.Fatalf("status counts: %v", err)
	}
	if statusCounts[string(domain.StatusPlaced)] != 2 {
		t.Fatalf("unexpected status counts: %+v", statusCounts)
	}
}

func TestSQLProjectionRevenueDefaultsToZero(t *testing.T) {
	ctx := context.Background()
	projection := newSQLiteProjection(t)
	money, err := projection.Revenue(ctx, "2026-01-02", string(domain.CurrencyUSD))
	if err != nil {
		t.Fatalf("revenue: %v", err)
	}
	if !money.Amount.IsZero() {
		t.Fatalf("expected zero revenue, got %s", money)
	}
}
