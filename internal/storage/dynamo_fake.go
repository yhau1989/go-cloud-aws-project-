package storage

import (
	"context"
	"sort"
	"sync"

	"github.com/samuel/orderflow/internal/conv"
	"github.com/samuel/orderflow/internal/domain"
)

// FakeDynamoTable is a small in-memory implementation of DynamoTable used by the
// unit tests, mirroring what the production adapter promises.
type FakeDynamoTable struct {
	mu       sync.Mutex
	Items    map[string]map[string]any
	PutCalls int
	FailWith error
}

// NewFakeDynamoTable builds an empty fake table.
func NewFakeDynamoTable() *FakeDynamoTable {
	return &FakeDynamoTable{Items: map[string]map[string]any{}}
}

func itemKey(pk, sk string) string { return pk + "\x00" + sk }

func copyItem(item map[string]any) map[string]any {
	if item == nil {
		return nil
	}
	out := make(map[string]any, len(item))
	for key, value := range item {
		out[key] = value
	}
	return out
}

// PutItem stores an item, honouring the requested condition.
func (f *FakeDynamoTable) PutItem(ctx context.Context, item map[string]any, opts PutOptions) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.FailWith != nil {
		return f.FailWith
	}
	key := itemKey(conv.String(item["pk"]), conv.String(item["sk"]))
	existing, exists := f.Items[key]
	if opts.IfAbsent && exists {
		return ErrConditionalFailure
	}
	if opts.ExpectedVersion != nil {
		if !exists || conv.Int(existing["version"]) != *opts.ExpectedVersion {
			return ErrConditionalFailure
		}
	}
	f.Items[key] = copyItem(item)
	f.PutCalls++
	return nil
}

// GetItem loads an item, optionally projecting only pk.
func (f *FakeDynamoTable) GetItem(ctx context.Context, pk, sk, projection string) (map[string]any, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.FailWith != nil {
		return nil, f.FailWith
	}
	item, ok := f.Items[itemKey(pk, sk)]
	if !ok {
		return nil, nil
	}
	if projection == "pk" {
		return map[string]any{"pk": item["pk"]}, nil
	}
	return copyItem(item), nil
}

// QueryByCustomer filters on the GSI-1 key and sorts by gsi1sk descending.
func (f *FakeDynamoTable) QueryByCustomer(ctx context.Context, customerID string, status *domain.OrderStatus, limit int) ([]map[string]any, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.FailWith != nil {
		return nil, f.FailWith
	}
	target := "CUSTOMER#" + customerID
	var rows []map[string]any
	for _, item := range f.Items {
		if conv.String(item["gsi1pk"]) != target {
			continue
		}
		if status != nil && conv.String(item["status"]) != string(*status) {
			continue
		}
		rows = append(rows, copyItem(item))
	}
	sort.Slice(rows, func(i, j int) bool {
		return conv.String(rows[i]["gsi1sk"]) > conv.String(rows[j]["gsi1sk"])
	})
	if limit > 0 && len(rows) > limit {
		rows = rows[:limit]
	}
	return rows, nil
}

// UpdateStatus applies the status change only when the previous status matches.
func (f *FakeDynamoTable) UpdateStatus(ctx context.Context, pk, sk, newStatus, oldStatus, updatedAt string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.FailWith != nil {
		return f.FailWith
	}
	item, ok := f.Items[itemKey(pk, sk)]
	if !ok || conv.String(item["status"]) != oldStatus {
		return ErrConditionalFailure
	}
	item["status"] = newStatus
	item["version"] = conv.Int(item["version"]) + 1
	item["updated_at"] = updatedAt
	item["gsi1sk"] = updatedAt
	return nil
}

// ScanCreatedBetween returns items whose created_at falls in [start, end].
func (f *FakeDynamoTable) ScanCreatedBetween(ctx context.Context, start, end string) ([]map[string]any, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.FailWith != nil {
		return nil, f.FailWith
	}
	var rows []map[string]any
	for _, item := range f.Items {
		created := conv.String(item["created_at"])
		if created != "" && created >= start && created <= end {
			rows = append(rows, copyItem(item))
		}
	}
	return rows, nil
}

// BatchPut writes every item, overwriting duplicates by key.
func (f *FakeDynamoTable) BatchPut(ctx context.Context, items []map[string]any) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.FailWith != nil {
		return f.FailWith
	}
	for _, item := range items {
		f.Items[itemKey(conv.String(item["pk"]), conv.String(item["sk"]))] = copyItem(item)
	}
	return nil
}
