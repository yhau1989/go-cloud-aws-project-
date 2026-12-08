package storage

import (
	"context"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/shopspring/decimal"

	"github.com/samuel/orderflow/internal/conv"
	"github.com/samuel/orderflow/internal/domain"
)

// InMemoryOrderRepository stores detached snapshots, mirroring how a real DB
// serialises rows. Without the copy, callers would mutate the "persisted"
// aggregate in place and optimistic locking could never detect a conflict.
type InMemoryOrderRepository struct {
	mu     sync.RWMutex
	orders map[string]map[string]any
}

// NewInMemoryOrderRepository builds an empty repository.
func NewInMemoryOrderRepository() *InMemoryOrderRepository {
	return &InMemoryOrderRepository{orders: map[string]map[string]any{}}
}

// Save persists the order honouring expectedVersion (nil means create-only).
func (r *InMemoryOrderRepository) Save(ctx context.Context, order *domain.Order, expectedVersion *int) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	key := order.OrderID.String()
	current, exists := r.orders[key]
	if expectedVersion == nil {
		if exists {
			return domain.NewConflict("order already exists", domain.Field("order_id", key))
		}
	} else if !exists || conv.Int(current["version"]) != *expectedVersion {
		return domain.NewConflict("order was modified concurrently", domain.Field("order_id", key))
	}
	r.orders[key] = order.ToRecord()
	return nil
}

// Get returns a detached copy.
func (r *InMemoryOrderRepository) Get(ctx context.Context, orderID domain.OrderID) (*domain.Order, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	record, ok := r.orders[orderID.String()]
	if !ok {
		return nil, domain.NewNotFound("order not found", domain.Field("order_id", orderID.String()))
	}
	return domain.OrderFromRecord(record)
}

// Exists reports whether the order id is present.
func (r *InMemoryOrderRepository) Exists(ctx context.Context, orderID domain.OrderID) (bool, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	_, ok := r.orders[orderID.String()]
	return ok, nil
}

// CountByStatus counts orders created in the last sinceDays days.
func (r *InMemoryOrderRepository) CountByStatus(ctx context.Context, sinceDays int) (map[string]int, error) {
	cutoff := time.Now().UTC().AddDate(0, 0, -sinceDays).Format(time.RFC3339Nano)
	r.mu.RLock()
	defer r.mu.RUnlock()
	counts := map[string]int{}
	for _, record := range r.orders {
		if conv.String(record["created_at"]) >= cutoff {
			counts[conv.String(record["status"])]++
		}
	}
	return counts, nil
}

// ListByCustomer returns a customer's orders, newest first.
func (r *InMemoryOrderRepository) ListByCustomer(ctx context.Context, customerID string, status *domain.OrderStatus, limit int) ([]*domain.Order, error) {
	r.mu.RLock()
	records := make([]map[string]any, 0, len(r.orders))
	for _, record := range r.orders {
		if conv.String(record["customer_id"]) != customerID {
			continue
		}
		if status != nil && conv.String(record["status"]) != string(*status) {
			continue
		}
		records = append(records, record)
	}
	r.mu.RUnlock()

	orders := make([]*domain.Order, 0, len(records))
	for _, record := range records {
		order, err := domain.OrderFromRecord(record)
		if err != nil {
			return nil, err
		}
		orders = append(orders, order)
	}
	sort.Slice(orders, func(i, j int) bool { return orders[i].UpdatedAt.After(orders[j].UpdatedAt) })
	if limit < 1 {
		limit = 1
	}
	if limit > 200 {
		limit = 200
	}
	if len(orders) > limit {
		orders = orders[:limit]
	}
	return orders, nil
}

// InMemoryCache is an expiring key/value cache with counters.
type InMemoryCache struct {
	mu       sync.Mutex
	data     map[string]cacheEntry
	counters map[string]int
	clock    func() time.Time
}

type cacheEntry struct {
	value     string
	expiresAt time.Time
}

// NewInMemoryCache builds an empty cache.
func NewInMemoryCache() *InMemoryCache {
	return &InMemoryCache{data: map[string]cacheEntry{}, counters: map[string]int{}, clock: time.Now}
}

// Get returns the value when it has not expired.
func (c *InMemoryCache) Get(ctx context.Context, key string) (string, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.data[key]
	if !ok {
		return "", false, nil
	}
	if !entry.expiresAt.IsZero() && c.clock().After(entry.expiresAt) {
		delete(c.data, key)
		return "", false, nil
	}
	return entry.value, true, nil
}

// Set stores a value with a TTL.
func (c *InMemoryCache) Set(ctx context.Context, key, value string, ttl time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.data[key] = cacheEntry{value: value, expiresAt: c.clock().Add(ttl)}
	return nil
}

// Delete removes keys and reports how many were present.
func (c *InMemoryCache) Delete(ctx context.Context, keys ...string) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	removed := 0
	for _, key := range keys {
		if _, ok := c.data[key]; ok {
			delete(c.data, key)
			removed++
		}
	}
	return removed, nil
}

// Incr bumps a counter and writes its new value under key.
func (c *InMemoryCache) Incr(ctx context.Context, key string, ttl time.Duration) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.counters[key]++
	value := c.counters[key]
	c.data[key] = cacheEntry{value: strconv.Itoa(value), expiresAt: time.Time{}}
	return value, nil
}

// Degraded always reports false: an in-process cache cannot lose Redis.
func (c *InMemoryCache) Degraded() bool { return false }

// InMemoryStatsRepository is the local stats store used by tests and --env local.
type InMemoryStatsRepository struct {
	mu           sync.Mutex
	revenue      map[string]decimal.Decimal
	orders       map[string]int
	skuCounts    map[string]map[string]int
	statusCounts map[string]int
}

// NewInMemoryStatsRepository builds an empty stats store.
func NewInMemoryStatsRepository() *InMemoryStatsRepository {
	return &InMemoryStatsRepository{
		revenue:      map[string]decimal.Decimal{},
		orders:       map[string]int{},
		skuCounts:    map[string]map[string]int{},
		statusCounts: map[string]int{},
	}
}

func statsMapKey(day, currency string) string { return day + "\x00" + currency }

// AddRevenue accumulates revenue for a day and currency.
func (s *InMemoryStatsRepository) AddRevenue(ctx context.Context, currency string, amount domain.Money, day string, orders int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := statsMapKey(day, currency)
	s.revenue[key] = s.revenue[key].Add(amount.Amount)
	s.orders[key] += orders
	return nil
}

// RecordSKUSales accumulates units sold for a day/SKU.
func (s *InMemoryStatsRepository) RecordSKUSales(ctx context.Context, day, sku string, quantity int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.skuCounts[day] == nil {
		s.skuCounts[day] = map[string]int{}
	}
	s.skuCounts[day][sku] += quantity
	return nil
}

// TopSKUs returns the day's best sellers.
func (s *InMemoryStatsRepository) TopSKUs(ctx context.Context, day string, limit int) ([]domain.SKUCount, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if limit < 1 {
		limit = 10
	}
	rows := make([]domain.SKUCount, 0, len(s.skuCounts[day]))
	for sku, units := range s.skuCounts[day] {
		rows = append(rows, domain.SKUCount{SKU: sku, Units: units})
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].Units != rows[j].Units {
			return rows[i].Units > rows[j].Units
		}
		return rows[i].SKU < rows[j].SKU
	})
	if len(rows) > limit {
		rows = rows[:limit]
	}
	return rows, nil
}

// Revenue returns accumulated revenue.
func (s *InMemoryStatsRepository) Revenue(ctx context.Context, day, currency string) (domain.Money, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	amount := s.revenue[statsMapKey(day, currency)]
	return domain.NewMoney(amount, domain.Currency(currency))
}

// OrderCount returns the accumulated order count.
func (s *InMemoryStatsRepository) OrderCount(ctx context.Context, day, currency string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.orders[statsMapKey(day, currency)], nil
}

// RecordStatusCounts accumulates status counts for a day.
func (s *InMemoryStatsRepository) RecordStatusCounts(ctx context.Context, day string, counts map[string]int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for status, count := range counts {
		s.statusCounts[statsMapKey(day, status)] += count
	}
	return nil
}

// StatusCountsForDay returns the accumulated status counts.
func (s *InMemoryStatsRepository) StatusCountsForDay(ctx context.Context, day string) (map[string]int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[string]int{}
	for key, count := range s.statusCounts {
		dayPart, status, ok := strings.Cut(key, "\x00")
		if ok && dayPart == day {
			out[status] = count
		}
	}
	return out, nil
}

// Flush is a no-op; the in-memory store applies writes immediately.
func (s *InMemoryStatsRepository) Flush(ctx context.Context) error { return nil }

// Reset clears all aggregates.
func (s *InMemoryStatsRepository) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.revenue = map[string]decimal.Decimal{}
	s.orders = map[string]int{}
	s.skuCounts = map[string]map[string]int{}
	s.statusCounts = map[string]int{}
}
