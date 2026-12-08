package patterns

import (
	"container/list"
	"sync"
)

// LRUCache is a bounded, thread-safe cache with hit-ratio instrumentation.
type LRUCache[K comparable, V any] struct {
	capacity int

	mu      sync.Mutex
	order   *list.List
	entries map[K]*list.Element
	hits    int
	misses  int
}

type lruEntry[K comparable, V any] struct {
	key   K
	value V
}

// NewLRUCache builds a cache holding at most capacity entries.
func NewLRUCache[K comparable, V any](capacity int) *LRUCache[K, V] {
	if capacity < 1 {
		capacity = 1
	}
	return &LRUCache[K, V]{
		capacity: capacity,
		order:    list.New(),
		entries:  map[K]*list.Element{},
	}
}

// Get returns the value and whether it was present.
func (c *LRUCache[K, V]) Get(key K) (V, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	element, ok := c.entries[key]
	if !ok {
		c.misses++
		var zero V
		return zero, false
	}
	c.hits++
	c.order.MoveToFront(element)
	return element.Value.(*lruEntry[K, V]).value, true
}

// Put inserts or refreshes a key, evicting the least recently used entry.
func (c *LRUCache[K, V]) Put(key K, value V) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if element, ok := c.entries[key]; ok {
		element.Value.(*lruEntry[K, V]).value = value
		c.order.MoveToFront(element)
		return
	}
	element := c.order.PushFront(&lruEntry[K, V]{key: key, value: value})
	c.entries[key] = element
	if c.order.Len() > c.capacity {
		oldest := c.order.Back()
		if oldest != nil {
			c.order.Remove(oldest)
			delete(c.entries, oldest.Value.(*lruEntry[K, V]).key)
		}
	}
}

// Delete removes a key.
func (c *LRUCache[K, V]) Delete(key K) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if element, ok := c.entries[key]; ok {
		c.order.Remove(element)
		delete(c.entries, key)
	}
}

// Len returns the current size.
func (c *LRUCache[K, V]) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries)
}

// HitRatio returns hits / (hits + misses), or 0 when untouched.
func (c *LRUCache[K, V]) HitRatio() float64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	total := c.hits + c.misses
	if total == 0 {
		return 0
	}
	return float64(c.hits) / float64(total)
}
