package batch

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/samuel/orderflow/internal/storage"
)

type fakeStore struct {
	bucket, key string
	body        []byte
}

func (s *fakeStore) PutObject(ctx context.Context, bucket, key string, body []byte, contentType string) error {
	s.bucket, s.key, s.body = bucket, key, body
	return nil
}

func TestRunAggregatesOneDay(t *testing.T) {
	ctx := context.Background()
	table := storage.NewFakeDynamoTable()
	items := []map[string]any{
		{
			"created_at":   "2026-01-02T10:00:00Z",
			"status":       "placed",
			"currency":     "USD",
			"total_amount": "20.00",
			"lines":        []any{map[string]any{"sku": "SKU-1", "quantity": 2}},
		},
		{
			"created_at":   "2026-01-02T11:00:00Z",
			"status":       "cancelled",
			"currency":     "EUR",
			"total_amount": "5.50",
			"lines":        []any{map[string]any{"sku": "SKU-2", "quantity": 1}},
		},
		{
			"created_at":   "2026-01-03T09:00:00Z",
			"status":       "placed",
			"currency":     "USD",
			"total_amount": "99.00",
			"lines":        []any{},
		},
	}
	for index, item := range items {
		item["pk"] = "ORDER#" + string(rune('a'+index))
		item["sk"] = "META"
	}
	if err := table.BatchPut(ctx, items); err != nil {
		t.Fatalf("seed: %v", err)
	}

	stats := storage.NewInMemoryStatsRepository()
	store := &fakeStore{}
	result, err := Run(ctx, table, stats, store, "bucket", "aggregates/", "2026-01-02")
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if result["orders"].(int) != 2 {
		t.Fatalf("expected 2 orders, got %v", result["orders"])
	}
	if store.key != "aggregates/days/2026-01-02/summary.json" {
		t.Fatalf("unexpected output key: %s", store.key)
	}

	var summary map[string]any
	if err := json.Unmarshal(store.body, &summary); err != nil {
		t.Fatalf("decode summary: %v", err)
	}
	if summary["orders"].(float64) != 2 {
		t.Fatalf("unexpected summary: %v", summary)
	}

	revenue, err := stats.Revenue(ctx, "2026-01-02", "USD")
	if err != nil {
		t.Fatalf("revenue: %v", err)
	}
	if revenue.Amount.String() != "20" {
		t.Fatalf("unexpected USD revenue: %s", revenue.Amount)
	}
	counts, err := stats.StatusCountsForDay(ctx, "2026-01-02")
	if err != nil {
		t.Fatalf("status counts: %v", err)
	}
	if counts["placed"] != 1 || counts["cancelled"] != 1 {
		t.Fatalf("unexpected status counts: %v", counts)
	}
	top, err := stats.TopSKUs(ctx, "2026-01-02", 10)
	if err != nil {
		t.Fatalf("top skus: %v", err)
	}
	if len(top) != 2 || top[0].SKU != "SKU-1" || top[0].Units != 2 {
		t.Fatalf("unexpected top skus: %v", top)
	}
}
