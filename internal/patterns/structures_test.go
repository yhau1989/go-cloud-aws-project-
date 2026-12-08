package patterns

import "testing"

func TestLRUEvictsLeastRecentlyUsed(t *testing.T) {
	cache := NewLRUCache[string, int](2)
	cache.Put("a", 1)
	cache.Put("b", 2)
	cache.Get("a")

	cache.Put("c", 3)

	if _, ok := cache.Get("b"); ok {
		t.Fatal("b was the least recently used entry and should be gone")
	}
	if value, ok := cache.Get("a"); !ok || value != 1 {
		t.Fatalf("a = %v, %v", value, ok)
	}
	if value, ok := cache.Get("c"); !ok || value != 3 {
		t.Fatalf("c = %v, %v", value, ok)
	}
}

func TestLRUPutRefreshesExistingKey(t *testing.T) {
	cache := NewLRUCache[string, int](2)
	cache.Put("a", 1)
	cache.Put("b", 2)
	cache.Put("a", 10)
	cache.Put("c", 3)

	if value, ok := cache.Get("a"); !ok || value != 10 {
		t.Fatalf("a = %v, %v", value, ok)
	}
	if cache.Len() != 2 {
		t.Fatalf("len = %d", cache.Len())
	}
}

func TestLRUDeleteFreesCapacity(t *testing.T) {
	cache := NewLRUCache[string, int](1)
	cache.Put("a", 1)
	cache.Delete("a")

	if cache.Len() != 0 {
		t.Fatalf("len = %d", cache.Len())
	}
	if _, ok := cache.Get("a"); ok {
		t.Fatal("deleted key must miss")
	}
}

func TestLRUCapacityFloorsAtOne(t *testing.T) {
	cache := NewLRUCache[string, int](0)
	cache.Put("a", 1)
	cache.Put("b", 2)

	if cache.Len() != 1 {
		t.Fatalf("len = %d, want 1", cache.Len())
	}
	if _, ok := cache.Get("b"); !ok {
		t.Fatal("the newest entry should be retained")
	}
}

func TestLRUHitRatio(t *testing.T) {
	cache := NewLRUCache[string, int](2)
	if cache.HitRatio() != 0 {
		t.Fatal("an untouched cache reports 0")
	}
	cache.Put("a", 1)
	cache.Get("a")
	cache.Get("missing")

	if got := cache.HitRatio(); got != 0.5 {
		t.Fatalf("hit ratio = %v, want 0.5", got)
	}
}
