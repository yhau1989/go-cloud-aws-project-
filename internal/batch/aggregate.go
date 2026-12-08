// Package batch is the offline aggregation job. It scans one day of orders,
// folds them into per-day aggregates, writes a JSON summary to S3 and upserts the
// Aurora aggregate rows.
package batch

import (
	"context"
	"encoding/json"
	"log/slog"
	"sort"
	"time"

	"github.com/shopspring/decimal"

	"github.com/samuel/orderflow/internal/conv"
	"github.com/samuel/orderflow/internal/domain"
)

// OrderScanner is the paginated scan the job needs.
type OrderScanner interface {
	ScanCreatedBetween(ctx context.Context, start, end string) ([]map[string]any, error)
}

// ObjectStore is the S3 sink for the per-day summary.
type ObjectStore interface {
	PutObject(ctx context.Context, bucket, key string, body []byte, contentType string) error
}

// DayAggregate accumulates one day of orders.
type DayAggregate struct {
	Day              string
	Orders           int
	Revenue          map[string]decimal.Decimal
	OrdersByCurrency map[string]int
	SKUUnits         map[string]int
	StatusCounts     map[string]int
}

// NewDayAggregate builds an empty aggregate for day.
func NewDayAggregate(day string) *DayAggregate {
	return &DayAggregate{
		Day:              day,
		Revenue:          map[string]decimal.Decimal{},
		OrdersByCurrency: map[string]int{},
		SKUUnits:         map[string]int{},
		StatusCounts:     map[string]int{},
	}
}

// Add folds one order item into the aggregate.
func (a *DayAggregate) Add(item map[string]any) {
	a.Orders++
	a.StatusCounts[conv.String(item["status"])]++

	currency := conv.String(item["currency"])
	amount, err := conv.Decimal(item["total_amount"])
	if err != nil {
		amount = decimal.Zero
	}
	a.Revenue[currency] = a.Revenue[currency].Add(amount)
	a.OrdersByCurrency[currency]++

	lines, _ := item["lines"].([]any)
	for _, raw := range lines {
		line, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		a.SKUUnits[conv.String(line["sku"])] += conv.Int(line["quantity"])
	}
}

// ToDict renders the JSON summary payload.
func (a *DayAggregate) ToDict() map[string]any {
	revenue := make(map[string]string, len(a.Revenue))
	for currency, amount := range a.Revenue {
		revenue[currency] = amount.String()
	}

	type skuTotal struct {
		sku   string
		units int
	}
	totals := make([]skuTotal, 0, len(a.SKUUnits))
	for sku, units := range a.SKUUnits {
		totals = append(totals, skuTotal{sku: sku, units: units})
	}
	sort.Slice(totals, func(i, j int) bool {
		if totals[i].units != totals[j].units {
			return totals[i].units > totals[j].units
		}
		return totals[i].sku < totals[j].sku
	})
	limit := 20
	if len(totals) < limit {
		limit = len(totals)
	}
	top := make([][]any, 0, limit)
	for _, total := range totals[:limit] {
		top = append(top, []any{total.sku, total.units})
	}

	return map[string]any{
		"day":           a.Day,
		"orders":        a.Orders,
		"revenue":       revenue,
		"status_counts": a.StatusCounts,
		"top_skus":      top,
	}
}

// DayOf returns the ISO day prefix of an item's created_at.
func DayOf(item map[string]any) string {
	created := conv.String(item["created_at"])
	if len(created) >= 10 {
		return created[:10]
	}
	return "unknown"
}

// MapItems groups items into per-day aggregates.
func MapItems(items []map[string]any) map[string]*DayAggregate {
	aggregates := map[string]*DayAggregate{}
	for _, item := range items {
		day := DayOf(item)
		aggregate, ok := aggregates[day]
		if !ok {
			aggregate = NewDayAggregate(day)
			aggregates[day] = aggregate
		}
		aggregate.Add(item)
	}
	return aggregates
}

// Run aggregates one day and writes both the summary and the stats rows.
func Run(ctx context.Context, scanner OrderScanner, stats domain.StatsRepository, store ObjectStore, bucket, prefix, day string) (map[string]any, error) {
	targetDay := day
	if targetDay == "" {
		targetDay = time.Now().UTC().AddDate(0, 0, -1).Format("2006-01-02")
	}
	start := targetDay + "T00:00:00"
	end := targetDay + "T23:59:59.999999"

	items, err := scanner.ScanCreatedBetween(ctx, start, end)
	if err != nil {
		return nil, err
	}
	aggregates := MapItems(items)
	aggregate, ok := aggregates[targetDay]
	if !ok {
		aggregate = NewDayAggregate(targetDay)
	}

	payload := aggregate.ToDict()
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	key := prefix + "days/" + targetDay + "/summary.json"
	if err := store.PutObject(ctx, bucket, key, body, "application/json"); err != nil {
		return nil, err
	}

	for currency, amount := range aggregate.Revenue {
		money, err := domain.NewMoney(amount, domain.Currency(currency))
		if err != nil {
			return nil, err
		}
		if err := stats.AddRevenue(ctx, currency, money, targetDay, aggregate.OrdersByCurrency[currency]); err != nil {
			return nil, err
		}
	}
	if len(aggregate.Revenue) == 0 {
		if err := stats.AddRevenue(ctx, "USD", domain.ZeroMoney(domain.CurrencyUSD), targetDay, 0); err != nil {
			return nil, err
		}
	}
	for sku, units := range aggregate.SKUUnits {
		if err := stats.RecordSKUSales(ctx, targetDay, sku, units); err != nil {
			return nil, err
		}
	}
	if err := stats.RecordStatusCounts(ctx, targetDay, aggregate.StatusCounts); err != nil {
		return nil, err
	}
	if err := stats.Flush(ctx); err != nil {
		return nil, err
	}

	result := map[string]any{
		"day":    targetDay,
		"orders": aggregate.Orders,
		"output": "s3://" + bucket + "/" + key,
	}
	slog.Info("aggregate written", "result", result)
	return result, nil
}
